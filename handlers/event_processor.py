"""
event_processor.py
------------------
AWS Lambda handler for EventBridge transformation events.

Subscribes to the 'transformation-events' EventBridge bus and processes
'TransformationRequested' events from the API handler.

Responsibilities:
  1. Validate incoming event schema (required fields, type constraints)
  2. Enrich event with processing metadata
  3. Start the Step Functions Express Workflow
  4. On validation failure, route to SQS Dead Letter Queue
  5. Update DynamoDB record status throughout

Features:
  - AWS X-Ray tracing
  - Structured JSON logging
  - Schema validation with jsonschema
  - Idempotent Step Functions execution (uses transformation_id as execution name)
"""

import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any

import boto3
import jsonschema
from aws_xray_sdk.core import patch_all, xray_recorder
from botocore.exceptions import ClientError

# ── X-Ray ─────────────────────────────────────────────────────────────────────
patch_all()

# ── Logger ────────────────────────────────────────────────────────────────────
logger = logging.getLogger(__name__)
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

# ── Environment ───────────────────────────────────────────────────────────────
TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "TransformationStore")
STATE_MACHINE_ARN = os.environ.get("STATE_MACHINE_ARN", "")
DLQ_URL = os.environ.get("DLQ_URL", "")
AWS_REGION = os.environ.get("AWS_REGION", "eu-west-2")
SERVICE_NAME = os.environ.get("POWERTOOLS_SERVICE_NAME", "event-processor")

# ── AWS clients ───────────────────────────────────────────────────────────────
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sfn_client = boto3.client("stepfunctions", region_name=AWS_REGION)
sqs_client = boto3.client("sqs", region_name=AWS_REGION)
table = dynamodb.Table(TABLE_NAME)

# ── Event schema ──────────────────────────────────────────────────────────────
TRANSFORMATION_EVENT_SCHEMA = {
    "type": "object",
    "required": ["transformation_id", "source_system", "transformation_type", "payload", "request_id", "timestamp"],
    "properties": {
        "transformation_id": {
            "type": "string",
            "minLength": 1,
            "maxLength": 128,
            "pattern": r"^[a-zA-Z0-9\-_]+$",
        },
        "source_system": {
            "type": "string",
            "minLength": 1,
            "maxLength": 64,
        },
        "transformation_type": {
            "type": "string",
            "enum": ["ETL", "MIGRATION", "ENRICHMENT", "AGGREGATION", "SYNC"],
        },
        "payload": {
            "type": "object",
        },
        "request_id": {
            "type": "string",
            "minLength": 1,
        },
        "timestamp": {
            "type": "string",
            # ISO 8601 pattern
            "pattern": r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",
        },
    },
    "additionalProperties": True,
}


# ── Helpers ───────────────────────────────────────────────────────────────────

def _log(level: str, message: str, **kwargs: Any) -> None:
    entry = {"service": SERVICE_NAME, "level": level, "message": message, **kwargs}
    getattr(logger, level.lower(), logger.info)(json.dumps(entry))


def _sanitize_execution_name(raw: str) -> str:
    """Step Functions execution names must match [a-zA-Z0-9+!@.(){}[\\]\\-_=]+ max 80 chars."""
    sanitized = re.sub(r"[^a-zA-Z0-9\-_]", "-", raw)
    return sanitized[:80]


def _update_dynamo_status(transformation_id: str, status: str, extra: dict = None) -> None:
    """Update the status field of a transformation record."""
    update_expr = "SET #s = :s, updated_at = :u"
    expr_names = {"#s": "status"}
    expr_values = {
        ":s": status,
        ":u": datetime.now(timezone.utc).isoformat(),
    }
    if extra:
        for k, v in extra.items():
            safe_key = k.replace("-", "_")
            update_expr += f", {safe_key} = :{safe_key}"
            expr_values[f":{safe_key}"] = v

    try:
        table.update_item(
            Key={
                "PK": f"TRANSFORMATION#{transformation_id}",
                "SK": "METADATA",
            },
            UpdateExpression=update_expr,
            ExpressionAttributeNames=expr_names,
            ExpressionAttributeValues=expr_values,
        )
    except ClientError as exc:
        _log("warning", "Failed to update DynamoDB status", error=str(exc), id=transformation_id)


@xray_recorder.capture("validate_event_schema")
def _validate_event(detail: dict) -> list[str]:
    """Validate the event detail against the schema. Returns list of errors."""
    errors = []
    try:
        jsonschema.validate(instance=detail, schema=TRANSFORMATION_EVENT_SCHEMA)
    except jsonschema.ValidationError as exc:
        errors.append(exc.message)
    except jsonschema.SchemaError as exc:
        errors.append(f"Schema configuration error: {exc.message}")
    return errors


@xray_recorder.capture("send_to_dlq")
def _send_to_dlq(event: dict, reason: str, errors: list[str]) -> None:
    """Route a failed event to the SQS Dead Letter Queue."""
    if not DLQ_URL:
        _log("warning", "DLQ_URL not configured — dropping failed event", reason=reason)
        return

    message = {
        "original_event": event,
        "failure_reason": reason,
        "validation_errors": errors,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "processor": SERVICE_NAME,
    }

    try:
        sqs_client.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(message),
            MessageGroupId="failed-events",
            MessageDeduplicationId=str(uuid.uuid4()),
        )
        _log("info", "Event routed to DLQ", reason=reason)
    except ClientError as exc:
        _log("error", "Failed to send to DLQ", error=str(exc))


@xray_recorder.capture("start_step_functions")
def _start_workflow(detail: dict, transformation_id: str) -> str:
    """Start the Step Functions Express Workflow. Returns the execution ARN."""
    if not STATE_MACHINE_ARN:
        raise ValueError("STATE_MACHINE_ARN environment variable is not set")

    execution_name = _sanitize_execution_name(f"tf-{transformation_id}")
    enriched_input = {
        **detail,
        "processor_version": "1.0",
        "processing_started_at": datetime.now(timezone.utc).isoformat(),
        "region": AWS_REGION,
    }

    response = sfn_client.start_execution(
        stateMachineArn=STATE_MACHINE_ARN,
        name=execution_name,
        input=json.dumps(enriched_input),
    )
    return response["executionArn"]


# ── Main event processing ─────────────────────────────────────────────────────

@xray_recorder.capture("process_transformation_event")
def _process_event(eb_event: dict) -> dict:
    """Process a single EventBridge event record."""
    detail_type = eb_event.get("detail-type", "")
    source = eb_event.get("source", "")
    detail = eb_event.get("detail", {})

    _log(
        "info",
        "Processing EventBridge event",
        detail_type=detail_type,
        source=source,
    )

    # Only handle TransformationRequested events
    if detail_type != "TransformationRequested":
        _log("warning", "Unhandled event type — skipping", detail_type=detail_type)
        return {"status": "SKIPPED", "reason": f"Unhandled detail-type: {detail_type}"}

    transformation_id = detail.get("transformation_id", "unknown")

    # Step 1: Validate schema
    errors = _validate_event(detail)
    if errors:
        _log(
            "warning",
            "Event validation failed",
            id=transformation_id,
            errors=errors,
        )
        _update_dynamo_status(transformation_id, "VALIDATION_FAILED", {"validation_errors": str(errors)})
        _send_to_dlq(eb_event, "SCHEMA_VALIDATION_FAILED", errors)
        return {"status": "FAILED", "reason": "validation", "errors": errors}

    _log("info", "Event validated", id=transformation_id)
    _update_dynamo_status(transformation_id, "PROCESSING")

    # Step 2: Start Step Functions workflow
    try:
        execution_arn = _start_workflow(detail, transformation_id)
        _log(
            "info",
            "Step Functions workflow started",
            id=transformation_id,
            execution_arn=execution_arn,
        )
        _update_dynamo_status(
            transformation_id,
            "WORKFLOW_STARTED",
            {"execution_arn": execution_arn},
        )
        return {
            "status": "SUCCESS",
            "transformation_id": transformation_id,
            "execution_arn": execution_arn,
        }

    except sfn_client.exceptions.ExecutionAlreadyExists:
        # Idempotent — execution already running for this ID
        _log("info", "Execution already exists — idempotent skip", id=transformation_id)
        return {"status": "DUPLICATE", "transformation_id": transformation_id}

    except (ClientError, ValueError) as exc:
        _log("error", "Failed to start workflow", id=transformation_id, error=str(exc))
        _update_dynamo_status(transformation_id, "WORKFLOW_START_FAILED", {"error": str(exc)})
        _send_to_dlq(eb_event, "WORKFLOW_START_FAILED", [str(exc)])
        return {"status": "FAILED", "reason": "workflow_start", "error": str(exc)}


# ── Lambda entry point ────────────────────────────────────────────────────────

def handler(event: dict, context: Any) -> dict:
    """
    Lambda entry point for EventBridge events.

    EventBridge delivers a single event per invocation when used with
    Lambda as a direct target.
    """
    invocation_id = (context.aws_request_id if context else "") or str(uuid.uuid4())

    _log(
        "info",
        "Event processor invoked",
        invocation_id=invocation_id,
        event_keys=list(event.keys()),
    )

    # EventBridge sends a single event dict (not a list)
    result = _process_event(event)

    _log("info", "Processing complete", invocation_id=invocation_id, result=result)
    return result
