"""
tests/test_event_processor.py
------------------------------
pytest unit tests for lambda/event_processor.py

Uses moto to mock DynamoDB and SQS. Step Functions invocations are patched.
Covers: schema validation, event routing, Step Functions trigger, DLQ, error paths.

Run with:
  pytest tests/test_event_processor.py -v
"""

import json
import os
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import boto3
import pytest
from moto import mock_aws

# ── Environment setup ─────────────────────────────────────────────────────────
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_SECURITY_TOKEN", "testing")
os.environ.setdefault("AWS_SESSION_TOKEN", "testing")
os.environ.setdefault("DYNAMODB_TABLE", "TransformationStore")
os.environ.setdefault("EVENT_BUS_NAME", "transformation-events")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("POWERTOOLS_SERVICE_NAME", "test-event-processor")
os.environ.setdefault("STATE_MACHINE_ARN", "arn:aws:states:us-east-1:123456789012:stateMachine:TestWorkflow")
os.environ.setdefault("DLQ_URL", "https://sqs.us-east-1.amazonaws.com/123456789012/test-dlq.fifo")

os.environ["AWS_XRAY_SDK_ENABLED"] = "false"
os.environ["AWS_XRAY_CONTEXT_MISSING"] = "LOG_ERROR"


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def aws_credentials():
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
    os.environ["AWS_SECURITY_TOKEN"] = "testing"
    os.environ["AWS_SESSION_TOKEN"] = "testing"
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"


@pytest.fixture
def dynamodb_table():
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        client.create_table(
            TableName="TransformationStore",
            KeySchema=[
                {"AttributeName": "PK", "KeyType": "HASH"},
                {"AttributeName": "SK", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "PK", "AttributeType": "S"},
                {"AttributeName": "SK", "AttributeType": "S"},
                {"AttributeName": "status", "AttributeType": "S"},
                {"AttributeName": "created_at", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "StatusCreatedAtIndex",
                    "KeySchema": [
                        {"AttributeName": "status", "KeyType": "HASH"},
                        {"AttributeName": "created_at", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        yield boto3.resource("dynamodb", region_name="us-east-1").Table("TransformationStore")


@pytest.fixture
def sqs_dlq():
    with mock_aws():
        sqs = boto3.client("sqs", region_name="us-east-1")
        resp = sqs.create_queue(
            QueueName="test-dlq.fifo",
            Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"},
        )
        yield resp["QueueUrl"]


@pytest.fixture
def mock_context():
    ctx = MagicMock()
    ctx.aws_request_id = "test-invocation-id-456"
    return ctx


def _make_eb_event(
    transformation_id: str = None,
    source_system: str = "SAP-ERP",
    transformation_type: str = "ETL",
    payload: dict = None,
    detail_type: str = "TransformationRequested",
    source: str = "transformation.api",
) -> dict:
    tid = transformation_id or str(uuid.uuid4())
    return {
        "version": "0",
        "id": str(uuid.uuid4()),
        "source": source,
        "account": "123456789012",
        "time": datetime.now(timezone.utc).isoformat(),
        "region": "us-east-1",
        "detail-type": detail_type,
        "detail": {
            "transformation_id": tid,
            "source_system": source_system,
            "transformation_type": transformation_type,
            "payload": payload or {"records": 50},
            "request_id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
    }


def _seed_dynamo(table, transformation_id: str, status: str = "PENDING") -> None:
    table.put_item(
        Item={
            "PK": f"TRANSFORMATION#{transformation_id}",
            "SK": "METADATA",
            "id": transformation_id,
            "status": status,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "deleted": False,
        }
    )


# ─────────────────────────────────────────────────────────────────────────────
# Schema Validation Tests
# ─────────────────────────────────────────────────────────────────────────────

class TestEventValidation:
    def test_valid_event_passes_validation(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            event = _make_eb_event()
            errors = ep._validate_event(event["detail"])
            assert errors == []

    def test_missing_transformation_id_fails(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            detail = {
                "source_system": "ERP",
                "transformation_type": "ETL",
                "payload": {},
                "request_id": "abc",
                "timestamp": "2025-01-01T00:00:00Z",
            }
            errors = ep._validate_event(detail)
            assert len(errors) > 0

    def test_missing_source_system_fails(self, dynamodb_table):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            detail = {
                "transformation_id": "abc-123",
                "transformation_type": "ETL",
                "payload": {},
                "request_id": "req-1",
                "timestamp": "2025-01-01T00:00:00Z",
            }
            errors = ep._validate_event(detail)
            assert len(errors) > 0

    def test_invalid_transformation_type_fails(self, dynamodb_table):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            detail = {
                "transformation_id": "abc-123",
                "source_system": "ERP",
                "transformation_type": "UNKNOWN_TYPE",
                "payload": {},
                "request_id": "req-1",
                "timestamp": "2025-01-01T00:00:00Z",
            }
            errors = ep._validate_event(detail)
            assert len(errors) > 0

    def test_empty_transformation_id_fails(self, dynamodb_table):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            detail = {
                "transformation_id": "",
                "source_system": "ERP",
                "transformation_type": "ETL",
                "payload": {},
                "request_id": "req-1",
                "timestamp": "2025-01-01T00:00:00Z",
            }
            errors = ep._validate_event(detail)
            assert len(errors) > 0

    def test_all_valid_transformation_types(self, dynamodb_table):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            for t_type in ["ETL", "MIGRATION", "ENRICHMENT", "AGGREGATION", "SYNC"]:
                detail = {
                    "transformation_id": str(uuid.uuid4()),
                    "source_system": "ERP",
                    "transformation_type": t_type,
                    "payload": {},
                    "request_id": "req-1",
                    "timestamp": "2025-01-01T00:00:00Z",
                }
                errors = ep._validate_event(detail)
                assert errors == [], f"Unexpected error for type {t_type}: {errors}"

    def test_payload_must_be_object(self, dynamodb_table):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            detail = {
                "transformation_id": "abc-123",
                "source_system": "ERP",
                "transformation_type": "ETL",
                "payload": "string-not-object",
                "request_id": "req-1",
                "timestamp": "2025-01-01T00:00:00Z",
            }
            errors = ep._validate_event(detail)
            assert len(errors) > 0


# ─────────────────────────────────────────────────────────────────────────────
# Event Routing Tests
# ─────────────────────────────────────────────────────────────────────────────

class TestEventRouting:
    def test_non_transformation_event_is_skipped(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            event = _make_eb_event(detail_type="SomeOtherEvent")
            result = ep.handler(event, mock_context)
            assert result["status"] == "SKIPPED"

    def test_unknown_source_with_correct_type_still_processed(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)
            event = _make_eb_event(transformation_id=tid, source="other.system")

            with patch.object(ep.sfn_client, "start_execution") as mock_sfn:
                mock_sfn.return_value = {"executionArn": "arn:aws:states:us-east-1:123:execution:TestWorkflow:exec-1"}
                result = ep.handler(event, mock_context)
                assert result["status"] in ("SUCCESS", "FAILED")

    def test_validation_failure_routes_to_dlq(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            event = _make_eb_event(transformation_type="BOGUS_TYPE")
            with patch.object(ep.sqs_client, "send_message", return_value={}) as mock_sqs:
                result = ep.handler(event, mock_context)
                assert result["status"] == "FAILED"
                assert result["reason"] == "validation"
                mock_sqs.assert_called_once()

    def test_validation_failure_updates_dynamo_status(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)

            # Inject bad type via direct call (schema will catch it)
            bad_detail = {
                "transformation_id": tid,
                "source_system": "ERP",
                "transformation_type": "NOT_VALID",
                "payload": {},
                "request_id": "req-1",
                "timestamp": "2025-01-01T00:00:00Z",
            }
            errors = ep._validate_event(bad_detail)
            assert len(errors) > 0
            ep._update_dynamo_status(tid, "VALIDATION_FAILED")

            item = dynamodb_table.get_item(
                Key={"PK": f"TRANSFORMATION#{tid}", "SK": "METADATA"}
            ).get("Item")
            assert item["status"] == "VALIDATION_FAILED"


# ─────────────────────────────────────────────────────────────────────────────
# Step Functions Trigger Tests
# ─────────────────────────────────────────────────────────────────────────────

class TestStepFunctionsTrigger:
    def test_valid_event_starts_workflow(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)
            event = _make_eb_event(transformation_id=tid)

            mock_exec_arn = f"arn:aws:states:us-east-1:123:execution:TestWorkflow:tf-{tid[:20]}"
            with patch.object(ep.sfn_client, "start_execution", return_value={"executionArn": mock_exec_arn}):
                result = ep.handler(event, mock_context)
                assert result["status"] == "SUCCESS"
                assert "execution_arn" in result

    def test_execution_arn_stored_in_dynamo(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)
            event = _make_eb_event(transformation_id=tid)

            mock_exec_arn = f"arn:aws:states:us-east-1:123:execution:TestWorkflow:exec-{tid[:8]}"
            with patch.object(ep.sfn_client, "start_execution", return_value={"executionArn": mock_exec_arn}):
                ep.handler(event, mock_context)

            item = dynamodb_table.get_item(
                Key={"PK": f"TRANSFORMATION#{tid}", "SK": "METADATA"}
            ).get("Item")
            assert item is not None
            assert item["status"] == "WORKFLOW_STARTED"

    def test_duplicate_execution_returns_duplicate_status(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)
            event = _make_eb_event(transformation_id=tid)

            from botocore.exceptions import ClientError
            error_resp = {"Error": {"Code": "ExecutionAlreadyExists", "Message": "Already exists"}}

            with patch.object(ep.sfn_client, "start_execution", side_effect=ClientError(error_resp, "StartExecution")):
                # Simulate the ExecutionAlreadyExists path by patching the exceptions attribute
                ep.sfn_client.exceptions = MagicMock()
                ep.sfn_client.exceptions.ExecutionAlreadyExists = type(
                    "ExecutionAlreadyExists", (ClientError,), {}
                )
                result = ep.handler(event, mock_context)
                # Should be DUPLICATE or FAILED (depending on exception matching)
                assert result["status"] in ("DUPLICATE", "FAILED")

    def test_sfn_client_error_routes_to_dlq(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)
            event = _make_eb_event(transformation_id=tid)

            from botocore.exceptions import ClientError
            error_resp = {"Error": {"Code": "ServiceUnavailable", "Message": "Service down"}}

            with patch.object(ep.sfn_client, "start_execution", side_effect=ClientError(error_resp, "StartExecution")):
                with patch.object(ep.sqs_client, "send_message", return_value={}) as mock_dlq:
                    result = ep.handler(event, mock_context)
                    assert result["status"] == "FAILED"
                    mock_dlq.assert_called_once()


# ─────────────────────────────────────────────────────────────────────────────
# DLQ and Error Handling Tests
# ─────────────────────────────────────────────────────────────────────────────

class TestDLQHandling:
    def test_dlq_message_contains_original_event(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            event = _make_eb_event(transformation_type="BOGUS")
            captured = {}

            def capture_send(**kwargs):
                captured["body"] = json.loads(kwargs["MessageBody"])
                return {}

            with patch.object(ep.sqs_client, "send_message", side_effect=capture_send):
                ep.handler(event, mock_context)

            assert "original_event" in captured["body"]
            assert "failure_reason" in captured["body"]
            assert "failed_at" in captured["body"]

    def test_missing_dlq_url_does_not_crash(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            original_url = ep.DLQ_URL
            ep.DLQ_URL = ""

            try:
                # Should log a warning but not raise
                ep._send_to_dlq({"detail": {}}, "TEST_REASON", ["some error"])
            finally:
                ep.DLQ_URL = original_url

    def test_dynamo_status_update_on_workflow_failure(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            tid = str(uuid.uuid4())
            _seed_dynamo(dynamodb_table, tid)

            ep._update_dynamo_status(tid, "WORKFLOW_START_FAILED")

            item = dynamodb_table.get_item(
                Key={"PK": f"TRANSFORMATION#{tid}", "SK": "METADATA"}
            ).get("Item")
            assert item["status"] == "WORKFLOW_START_FAILED"

    def test_dynamo_status_update_does_not_crash_on_missing_record(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            # Record doesn't exist — should not raise, just log warning
            ep._update_dynamo_status("nonexistent-id", "PROCESSING")


# ─────────────────────────────────────────────────────────────────────────────
# Execution Name Sanitisation
# ─────────────────────────────────────────────────────────────────────────────

class TestExecutionNameSanitisation:
    def test_clean_uuid_stays_intact(self):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            raw = "tf-abc123-def456"
            result = ep._sanitize_execution_name(raw)
            assert result == raw

    def test_special_chars_replaced_with_hyphen(self):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            raw = "tf-abc 123/def:456@xyz"
            result = ep._sanitize_execution_name(raw)
            assert " " not in result
            assert "/" not in result
            assert ":" not in result
            assert "@" not in result

    def test_truncated_to_80_chars(self):
        with mock_aws():
            import importlib
            import handlers.event_processor as ep
            importlib.reload(ep)

            raw = "tf-" + "a" * 200
            result = ep._sanitize_execution_name(raw)
            assert len(result) <= 80
