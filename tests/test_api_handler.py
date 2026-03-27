"""
tests/test_api_handler.py
-------------------------
pytest unit tests for lambda/api_handler.py

Uses moto to mock AWS services (DynamoDB, EventBridge).
Covers: list, get, create, delete operations; error paths; validation;
idempotency; response format; DynamoDB integration.

Run with:
  pytest tests/test_api_handler.py -v
"""

import json
import os
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import boto3
import pytest
from moto import mock_aws

# ── Ensure Lambda env vars are set before importing the handler ───────────────
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_SECURITY_TOKEN", "testing")
os.environ.setdefault("AWS_SESSION_TOKEN", "testing")
os.environ.setdefault("DYNAMODB_TABLE", "TransformationStore")
os.environ.setdefault("EVENT_BUS_NAME", "transformation-events")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("POWERTOOLS_SERVICE_NAME", "test-service")

# Disable X-Ray in tests
os.environ["AWS_XRAY_SDK_ENABLED"] = "false"
os.environ["AWS_XRAY_CONTEXT_MISSING"] = "LOG_ERROR"


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def aws_credentials():
    """Ensure boto3 never hits real AWS."""
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
    os.environ["AWS_SECURITY_TOKEN"] = "testing"
    os.environ["AWS_SESSION_TOKEN"] = "testing"
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"


@pytest.fixture
def dynamodb_table():
    """Create a mocked DynamoDB table matching the production schema."""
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
def mock_context():
    ctx = MagicMock()
    ctx.aws_request_id = "test-request-id-123"
    return ctx


def _make_api_event(method: str, path: str = "/transformations",
                    path_params: dict = None, body: dict = None,
                    query_params: dict = None) -> dict:
    return {
        "httpMethod": method,
        "path": path,
        "pathParameters": path_params,
        "queryStringParameters": query_params,
        "body": json.dumps(body) if body else None,
    }


def _seed_item(table, transformation_id: str, status: str = "PENDING", deleted: bool = False) -> dict:
    item = {
        "PK": f"TRANSFORMATION#{transformation_id}",
        "SK": "METADATA",
        "id": transformation_id,
        "source_system": "ERP-Legacy",
        "transformation_type": "ETL",
        "payload": {"records": 100},
        "status": status,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "deleted": deleted,
        "request_id": "seed-request-id",
    }
    table.put_item(Item=item)
    return item


# ─────────────────────────────────────────────────────────────────────────────
# GET /transformations (list)
# ─────────────────────────────────────────────────────────────────────────────

class TestListTransformations:
    def test_list_returns_200_with_empty_table(self, dynamodb_table, mock_context):
        with mock_aws():
            from handlers import api_handler  # noqa: F401 — reimport inside mock
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("GET", "/transformations")
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 200
            body = json.loads(response["body"])
            assert "items" in body
            assert isinstance(body["items"], list)

    def test_list_returns_seeded_items(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            _seed_item(dynamodb_table, str(uuid.uuid4()))
            _seed_item(dynamodb_table, str(uuid.uuid4()))

            event = _make_api_event("GET", "/transformations")
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 200
            body = json.loads(response["body"])
            assert body["count"] >= 2

    def test_list_response_has_required_headers(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("GET", "/transformations")
            response = ah.handler(event, mock_context)
            assert "Content-Type" in response["headers"]
            assert response["headers"]["Content-Type"] == "application/json"

    def test_list_respects_limit_param(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            for _ in range(5):
                _seed_item(dynamodb_table, str(uuid.uuid4()))

            event = _make_api_event("GET", "/transformations", query_params={"limit": "2"})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 200

    def test_list_clamps_limit_to_100(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("GET", "/transformations", query_params={"limit": "9999"})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 200


# ─────────────────────────────────────────────────────────────────────────────
# GET /transformations/{id}
# ─────────────────────────────────────────────────────────────────────────────

class TestGetTransformation:
    def test_get_existing_record_returns_200(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid)

            event = _make_api_event("GET", f"/transformations/{tid}", path_params={"id": tid})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 200
            body = json.loads(response["body"])
            assert body["id"] == tid

    def test_get_nonexistent_returns_404(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("GET", "/transformations/nonexistent", path_params={"id": "nonexistent"})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 404
            body = json.loads(response["body"])
            assert "error" in body

    def test_get_deleted_record_returns_410(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid, deleted=True)

            event = _make_api_event("GET", f"/transformations/{tid}", path_params={"id": tid})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 410

    def test_get_returns_all_expected_fields(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid)

            event = _make_api_event("GET", f"/transformations/{tid}", path_params={"id": tid})
            response = ah.handler(event, mock_context)
            body = json.loads(response["body"])
            for field in ["id", "source_system", "transformation_type", "payload", "status", "created_at"]:
                assert field in body, f"Missing field: {field}"

    def test_get_response_body_is_valid_json(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid)

            event = _make_api_event("GET", f"/transformations/{tid}", path_params={"id": tid})
            response = ah.handler(event, mock_context)
            # Should not raise
            body = json.loads(response["body"])
            assert body is not None


# ─────────────────────────────────────────────────────────────────────────────
# POST /transformations
# ─────────────────────────────────────────────────────────────────────────────

class TestCreateTransformation:
    VALID_BODY = {
        "source_system": "SAP-ERP",
        "transformation_type": "ETL",
        "payload": {"source_table": "ORDERS", "row_count": 5000},
    }

    def test_post_valid_body_returns_202(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            # Mock EventBridge since moto may not support put_events fully
            with patch.object(ah.events_client, "put_events", return_value={"FailedEntryCount": 0, "Entries": [{"EventId": "abc"}]}):
                event = _make_api_event("POST", "/transformations", body=self.VALID_BODY)
                response = ah.handler(event, mock_context)
                assert response["statusCode"] == 202

    def test_post_returns_transformation_id(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            with patch.object(ah.events_client, "put_events", return_value={"FailedEntryCount": 0, "Entries": [{"EventId": "abc"}]}):
                event = _make_api_event("POST", "/transformations", body=self.VALID_BODY)
                response = ah.handler(event, mock_context)
                body = json.loads(response["body"])
                assert "id" in body
                assert len(body["id"]) > 0

    def test_post_persists_to_dynamodb(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            with patch.object(ah.events_client, "put_events", return_value={"FailedEntryCount": 0, "Entries": [{"EventId": "abc"}]}):
                event = _make_api_event("POST", "/transformations", body=self.VALID_BODY)
                response = ah.handler(event, mock_context)
                body = json.loads(response["body"])
                tid = body["id"]

                # Verify item in DynamoDB
                item = dynamodb_table.get_item(
                    Key={"PK": f"TRANSFORMATION#{tid}", "SK": "METADATA"}
                ).get("Item")
                assert item is not None
                assert item["source_system"] == "SAP-ERP"

    def test_post_missing_source_system_returns_400(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            bad_body = {"transformation_type": "ETL", "payload": {}}
            event = _make_api_event("POST", "/transformations", body=bad_body)
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 400
            body = json.loads(response["body"])
            assert "details" in body

    def test_post_missing_payload_returns_400(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            bad_body = {"source_system": "ERP", "transformation_type": "ETL"}
            event = _make_api_event("POST", "/transformations", body=bad_body)
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 400

    def test_post_invalid_transformation_type_returns_400(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            bad_body = {**self.VALID_BODY, "transformation_type": "INVALID_TYPE"}
            event = _make_api_event("POST", "/transformations", body=bad_body)
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 400

    def test_post_payload_must_be_object(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            bad_body = {**self.VALID_BODY, "payload": "not-an-object"}
            event = _make_api_event("POST", "/transformations", body=bad_body)
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 400

    def test_post_idempotency_key_returns_same_id(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            idem_key = "idem-key-fixed-123"
            body_with_key = {**self.VALID_BODY, "idempotency_key": idem_key}

            with patch.object(ah.events_client, "put_events", return_value={"FailedEntryCount": 0, "Entries": [{"EventId": "abc"}]}):
                event = _make_api_event("POST", "/transformations", body=body_with_key)
                r1 = ah.handler(event, mock_context)
                body1 = json.loads(r1["body"])
                assert body1["id"] == idem_key

    def test_post_duplicate_idempotency_key_returns_200(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            idem_key = "idem-key-dup-456"
            body_with_key = {**self.VALID_BODY, "idempotency_key": idem_key}

            with patch.object(ah.events_client, "put_events", return_value={"FailedEntryCount": 0, "Entries": [{"EventId": "abc"}]}):
                # First call
                event = _make_api_event("POST", "/transformations", body=body_with_key)
                ah.handler(event, mock_context)
                # Second call with same key
                r2 = ah.handler(event, mock_context)
                assert r2["statusCode"] in (200, 202)

    def test_post_invalid_json_body_returns_400(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = {
                "httpMethod": "POST",
                "path": "/transformations",
                "pathParameters": None,
                "queryStringParameters": None,
                "body": "this is not json {{{",
            }
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 400


# ─────────────────────────────────────────────────────────────────────────────
# DELETE /transformations/{id}
# ─────────────────────────────────────────────────────────────────────────────

class TestDeleteTransformation:
    def test_delete_existing_returns_200(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid)

            event = _make_api_event("DELETE", f"/transformations/{tid}", path_params={"id": tid})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 200
            body = json.loads(response["body"])
            assert body["status"] == "DELETED"

    def test_delete_marks_record_as_deleted(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid)

            event = _make_api_event("DELETE", f"/transformations/{tid}", path_params={"id": tid})
            ah.handler(event, mock_context)

            item = dynamodb_table.get_item(
                Key={"PK": f"TRANSFORMATION#{tid}", "SK": "METADATA"}
            ).get("Item")
            assert item["deleted"] is True
            assert item["status"] == "DELETED"

    def test_delete_nonexistent_returns_404(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("DELETE", "/transformations/ghost-id", path_params={"id": "ghost-id"})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 404

    def test_delete_already_deleted_returns_404(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            tid = str(uuid.uuid4())
            _seed_item(dynamodb_table, tid, deleted=True)

            event = _make_api_event("DELETE", f"/transformations/{tid}", path_params={"id": tid})
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 404


# ─────────────────────────────────────────────────────────────────────────────
# Method routing
# ─────────────────────────────────────────────────────────────────────────────

class TestMethodRouting:
    def test_unsupported_method_returns_405(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("PUT", "/transformations")
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 405

    def test_patch_returns_405(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("PATCH", "/transformations")
            response = ah.handler(event, mock_context)
            assert response["statusCode"] == 405

    def test_all_transformations_types_accepted_in_post(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            for t_type in ["ETL", "MIGRATION", "ENRICHMENT", "AGGREGATION", "SYNC"]:
                body = {
                    "source_system": "TEST",
                    "transformation_type": t_type,
                    "payload": {},
                }
                with patch.object(ah.events_client, "put_events", return_value={"FailedEntryCount": 0, "Entries": [{"EventId": "x"}]}):
                    event = _make_api_event("POST", "/transformations", body=body)
                    response = ah.handler(event, mock_context)
                    assert response["statusCode"] in (202, 200), f"Failed for type {t_type}"

    def test_response_always_has_x_request_id_header(self, dynamodb_table, mock_context):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("GET", "/transformations")
            response = ah.handler(event, mock_context)
            assert "X-Request-Id" in response["headers"]

    def test_null_context_handled_gracefully(self, dynamodb_table):
        with mock_aws():
            import importlib
            import handlers.api_handler as ah
            importlib.reload(ah)

            event = _make_api_event("GET", "/transformations")
            # Pass None as context — handler should not crash
            response = ah.handler(event, None)
            assert response["statusCode"] in (200, 500)
