"""
api_handler.py
--------------
AWS Lambda handler for the Transformation Platform REST API.

Handles HTTP requests routed via API Gateway (proxy integration):
  GET    /transformations         — list all records (paginated)
  GET    /transformations/{id}    — fetch single record
  POST   /transformations         — create new transformation request
  DELETE /transformations/{id}    — soft-delete a record

Features:
  - AWS X-Ray tracing (sub-segments per operation)
  - Structured JSON logging (CloudWatch Insights compatible)
  - DynamoDB single-table operations
  - EventBridge publishing on POST
  - Input validation with schema checks
  - Idempotency key support on POST
"""

import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import boto3
from aws_xray_sdk.core import patch_all, xray_recorder
from botocore.exceptions import ClientError

# ── X-Ray auto-patching for boto3 clients ─────────────────────────────────────
patch_all()

# ── Structured logger ─────────────────────────────────────────────────────────
logger = logging.getLogger(__name__)
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

# ── Environment variables ─────────────────────────────────────────────────────
TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "TransformationStore")
EVENT_BUS_NAME = os.environ.get("EVENT_BUS_NAME", "transformation-events")
AWS_REGION = os.environ.get("AWS_REGION", "eu-west-2")
SERVICE_NAME = os.environ.get("POWERTOOLS_SERVICE_NAME", "transformation-api")

# ── AWS clients ───────────────────────────────────────────────────────────────
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
events_client = boto3.client("events", region_name=AWS_REGION)
table = dynamodb.Table(TABLE_NAME)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _log(level: str, message: str, **kwargs: Any) -> None:
    """Emit a structured JSON log entry."""
    entry = {
        "service": SERVICE_NAME,
        "level": level,
        "message": message,
        **kwargs,
    }
    getattr(logger, level.lower(), logger.info)(json.dumps(entry))


def _response(status_code: int, body: Any, request_id: str = "") -> dict:
    """Build a standard API Gateway proxy response."""
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "X-Request-Id": request_id,
            "X-Service": SERVICE_NAME,
        },
        "body": json.dumps(body),
    }


def _validate_post_body(body: dict) -> list[str]:
    """Validate POST request body. Returns list of validation errors."""
    errors = []
    required_fields = ["source_system", "transformation_type", "payload"]
    for field in required_fields:
        if field not in body:
            errors.append(f"Missing required field: {field}")

    valid_types = {"ETL", "MIGRATION", "ENRICHMENT", "AGGREGATION", "SYNC"}
    if "transformation_type" in body and body["transformation_type"] not in valid_types:
        errors.append(
            f"Invalid transformation_type. Must be one of: {sorted(valid_types)}"
        )

    if "payload" in body and not isinstance(body["payload"], dict):
        errors.append("payload must be a JSON object")

    return errors


# ── Route handlers ────────────────────────────────────────────────────────────

@xray_recorder.capture("list_transformations")
def _handle_list(request_id: str, query_params: dict) -> dict:
    """GET /transformations — list records with optional status filter."""
    _log("info", "Listing transformations", request_id=request_id)

    status_filter = query_params.get("status") if query_params else None
    limit = min(int((query_params or {}).get("limit", 20)), 100)

    try:
        if status_filter:
            response = table.query(
                IndexName="StatusCreatedAtIndex",
                KeyConditionExpression="begins_with(#st, :status)",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":status": status_filter},
                Limit=limit,
            )
        else:
            response = table.scan(Limit=limit)

        items = response.get("Items", [])
        _log("info", "List successful", request_id=request_id, count=len(items))
        return _response(200, {"items": items, "count": len(items)}, request_id)

    except ClientError as exc:
        error_code = exc.response["Error"]["Code"]
        _log("error", "DynamoDB error on list", request_id=request_id, error=error_code)
        return _response(500, {"error": "Internal server error", "code": error_code}, request_id)


@xray_recorder.capture("get_transformation")
def _handle_get(request_id: str, transformation_id: str) -> dict:
    """GET /transformations/{id} — fetch a single record."""
    _log("info", "Fetching transformation", request_id=request_id, id=transformation_id)

    try:
        response = table.get_item(
            Key={
                "PK": f"TRANSFORMATION#{transformation_id}",
                "SK": "METADATA",
            }
        )
    except ClientError as exc:
        error_code = exc.response["Error"]["Code"]
        _log("error", "DynamoDB get failed", request_id=request_id, error=error_code)
        return _response(500, {"error": "Internal server error"}, request_id)

    item = response.get("Item")
    if not item:
        _log("info", "Transformation not found", request_id=request_id, id=transformation_id)
        return _response(404, {"error": f"Transformation {transformation_id} not found"}, request_id)

    if item.get("deleted", False):
        return _response(410, {"error": "Transformation has been deleted"}, request_id)

    _log("info", "Fetch successful", request_id=request_id, id=transformation_id)
    return _response(200, item, request_id)


@xray_recorder.capture("create_transformation")
def _handle_post(request_id: str, body: dict) -> dict:
    """POST /transformations — create a new transformation request."""
    _log("info", "Creating transformation", request_id=request_id)

    errors = _validate_post_body(body)
    if errors:
        _log("warning", "Validation failed", request_id=request_id, errors=errors)
        return _response(400, {"error": "Validation failed", "details": errors}, request_id)

    transformation_id = body.get("idempotency_key") or str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()

    item = {
        "PK": f"TRANSFORMATION#{transformation_id}",
        "SK": "METADATA",
        "id": transformation_id,
        "source_system": body["source_system"],
        "transformation_type": body["transformation_type"],
        "payload": body["payload"],
        "status": "PENDING",
        "created_at": now,
        "updated_at": now,
        "deleted": False,
        "request_id": request_id,
    }

    try:
        table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(PK)",
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            _log("info", "Idempotent duplicate", request_id=request_id, id=transformation_id)
            return _response(200, {"id": transformation_id, "status": "DUPLICATE"}, request_id)
        _log("error", "DynamoDB put failed", request_id=request_id, error=str(exc))
        return _response(500, {"error": "Failed to persist transformation"}, request_id)

    # Publish to EventBridge
    try:
        events_client.put_events(
            Entries=[
                {
                    "Source": "transformation.api",
                    "DetailType": "TransformationRequested",
                    "Detail": json.dumps(
                        {
                            "transformation_id": transformation_id,
                            "source_system": body["source_system"],
                            "transformation_type": body["transformation_type"],
                            "payload": body["payload"],
                            "request_id": request_id,
                            "timestamp": now,
                        }
                    ),
                    "EventBusName": EVENT_BUS_NAME,
                }
            ]
        )
        _log("info", "Event published", request_id=request_id, id=transformation_id)
    except ClientError as exc:
        _log(
            "warning",
            "EventBridge publish failed — record saved but event not published",
            request_id=request_id,
            error=str(exc),
        )
        # Update status to reflect partial failure
        table.update_item(
            Key={"PK": f"TRANSFORMATION#{transformation_id}", "SK": "METADATA"},
            UpdateExpression="SET #s = :s, updated_at = :u",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":s": "EVENT_PUBLISH_FAILED", ":u": datetime.now(timezone.utc).isoformat()},
        )
        return _response(
            202,
            {
                "id": transformation_id,
                "status": "EVENT_PUBLISH_FAILED",
                "warning": "Record created but event dispatch failed. Manual retry required.",
            },
            request_id,
        )

    return _response(
        202,
        {"id": transformation_id, "status": "PENDING", "message": "Transformation accepted"},
        request_id,
    )


@xray_recorder.capture("delete_transformation")
def _handle_delete(request_id: str, transformation_id: str) -> dict:
    """DELETE /transformations/{id} — soft-delete a record."""
    _log("info", "Soft-deleting transformation", request_id=request_id, id=transformation_id)

    try:
        table.update_item(
            Key={
                "PK": f"TRANSFORMATION#{transformation_id}",
                "SK": "METADATA",
            },
            UpdateExpression="SET deleted = :d, deleted_at = :da, #s = :s, updated_at = :u",
            ConditionExpression="attribute_exists(PK) AND deleted = :false",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":d": True,
                ":da": datetime.now(timezone.utc).isoformat(),
                ":s": "DELETED",
                ":u": datetime.now(timezone.utc).isoformat(),
                ":false": False,
            },
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return _response(404, {"error": f"Transformation {transformation_id} not found or already deleted"}, request_id)
        _log("error", "Delete failed", request_id=request_id, error=str(exc))
        return _response(500, {"error": "Failed to delete transformation"}, request_id)

    _log("info", "Soft-delete successful", request_id=request_id, id=transformation_id)
    return _response(200, {"id": transformation_id, "status": "DELETED"}, request_id)


# ── Main handler ──────────────────────────────────────────────────────────────

def handler(event: dict, context: Any) -> dict:
    """Lambda entry point — routes API Gateway proxy events."""
    request_id = (context.aws_request_id if context else "") or str(uuid.uuid4())
    http_method = event.get("httpMethod", "UNKNOWN")
    path = event.get("path", "/")
    path_params = event.get("pathParameters") or {}
    query_params = event.get("queryStringParameters") or {}

    _log(
        "info",
        "Request received",
        request_id=request_id,
        method=http_method,
        path=path,
    )

    # Parse body for POST
    raw_body = event.get("body", "{}")
    try:
        body = json.loads(raw_body or "{}")
    except json.JSONDecodeError:
        return _response(400, {"error": "Invalid JSON body"}, request_id)

    transformation_id = path_params.get("id")

    # Route
    if http_method == "GET" and not transformation_id:
        return _handle_list(request_id, query_params)
    elif http_method == "GET" and transformation_id:
        return _handle_get(request_id, transformation_id)
    elif http_method == "POST":
        return _handle_post(request_id, body)
    elif http_method == "DELETE" and transformation_id:
        return _handle_delete(request_id, transformation_id)
    else:
        return _response(
            405,
            {"error": f"Method {http_method} not supported for path {path}"},
            request_id,
        )
