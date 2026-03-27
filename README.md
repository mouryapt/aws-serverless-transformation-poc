# AWS Serverless Digital Transformation Platform — POC

**Author:** Mourya Padmanabhuni
**Role Target:** Cloud Software Engineer — Anson McCade
**GitHub:** [mouryapt](https://github.com/mouryapt)

---

## Overview

This proof-of-concept demonstrates a production-grade, event-driven digital transformation platform built entirely on AWS serverless and cloud-native services. The platform ingests transformation events from upstream enterprise systems, routes them through a fully managed workflow engine, persists results to a scalable NoSQL store, and exposes a REST API for downstream consumers — all without managing a single server.

The architecture reflects real-world patterns used in enterprise digital transformation programmes: strangler-fig API decomposition, async event-driven decoupling, workflow orchestration with compensating transactions, and infrastructure-as-code with environment parity from day one.

---

## Architecture

```
                        ┌─────────────────────────────────────────────────────┐
                        │                  AWS Cloud (eu-west-2)               │
                        │                                                       │
  External Client ──▶   │  API Gateway (REST)                                  │
                        │       │                                               │
                        │       ▼                                               │
                        │  Lambda: api_handler                                  │
                        │       │                  ┌──────────────────────┐     │
                        │       ├─── Read/Write ──▶│  DynamoDB Table      │     │
                        │       │                  │  TransformationStore │     │
                        │       └─── Publish ──▶   └──────────────────────┘     │
                        │                │                                       │
                        │        EventBridge Bus                                 │
                        │                │                                       │
                        │                ▼                                       │
                        │  Lambda: event_processor                               │
                        │                │                                       │
                        │                ├── Valid Event ──▶  Step Functions     │
                        │                │                    Workflow           │
                        │                │                         │             │
                        │                └── Invalid ──▶  DLQ (SQS)             │
                        │                                         │             │
                        │                              ┌──────────▼──────────┐  │
                        │                              │  Lambda: validate   │  │
                        │                              │  Lambda: transform  │  │
                        │                              │  Lambda: persist    │  │
                        │                              │  Lambda: notify     │  │
                        │                              └─────────────────────┘  │
                        │                                                       │
                        │  X-Ray Tracing │ CloudWatch Logs │ SNS Alerts         │
                        └─────────────────────────────────────────────────────┘
```

---

## Tech Stack

| Layer | Service / Tool | Purpose |
|---|---|---|
| API | AWS API Gateway (REST) | Managed ingress, throttling, auth |
| Compute | AWS Lambda (Python 3.12) | Stateless function execution |
| Orchestration | AWS Step Functions (Express) | Long-running transformation workflows |
| Messaging | AWS EventBridge | Decoupled event routing |
| Dead-letter | AWS SQS | Failed event capture and replay |
| Storage | AWS DynamoDB | High-throughput NoSQL persistence |
| IaC | AWS CDK (Python) | Type-safe cloud infrastructure |
| Observability | AWS X-Ray + CloudWatch | Distributed tracing and metrics |
| CI/CD | GitHub Actions + OIDC | Keyless, role-based deployments |
| Testing | pytest + moto | Unit tests with full AWS mock |

---

## Project Structure

```
aws-serverless-transformation-poc/
├── README.md
├── .github/
│   └── workflows/
│       └── serverless-ci.yml        # Full CI/CD pipeline
├── lambda/
│   ├── api_handler.py               # API Gateway Lambda handler
│   └── event_processor.py           # EventBridge event processor
├── statemachine/
│   └── transformation_workflow.json # Step Functions ASL definition
├── cdk/
│   └── app.py                       # CDK infrastructure stack
├── tests/
│   ├── test_api_handler.py          # 30+ unit tests (moto)
│   └── test_event_processor.py      # 20+ unit tests (moto)
└── requirements-dev.txt             # Dev/test dependencies
```

---

## Components

### 1. API Gateway + `api_handler` Lambda

The `api_handler` Lambda is the synchronous entry point. It accepts REST requests from API Gateway and supports:

- `GET /transformations` — list all transformation records (paginated)
- `GET /transformations/{id}` — fetch a single record
- `POST /transformations` — submit a new transformation request, publishes to EventBridge
- `DELETE /transformations/{id}` — soft-delete a record

Every request is traced end-to-end with AWS X-Ray. Structured JSON logs include `request_id`, `operation`, `duration_ms`, and `status_code` for easy querying in CloudWatch Insights.

### 2. EventBridge Bus + `event_processor` Lambda

The `event_processor` Lambda subscribes to the custom EventBridge bus (`transformation-events`). On receipt of a `TransformationRequested` event, it:

1. Validates the event schema against a JSON Schema definition
2. Enriches the event payload with metadata
3. Triggers the Step Functions Express Workflow
4. On validation failure, routes to the SQS Dead Letter Queue for human review

This decouples the API write path from the (potentially slow) transformation workflow — the API returns immediately with `202 Accepted`.

### 3. Step Functions — `TransformationWorkflow`

The Express Workflow orchestrates the multi-step transformation pipeline:

- **ValidateInput** — schema and business rule validation
- **TransformData** — core data transformation logic
- **PersistResult** — write final result to DynamoDB
- **NotifyDownstream** — publish completion event to EventBridge
- **HandleFailure** — compensating transaction on error

The state machine uses `Retry` with exponential backoff on transient failures and `Catch` to route unrecoverable errors to the failure handler.

### 4. DynamoDB — `TransformationStore`

Single-table design with a composite key:
- Partition key: `PK` = `TRANSFORMATION#{id}`
- Sort key: `SK` = `METADATA` or `RESULT#{timestamp}`
- GSI on `status` + `created_at` for status-based queries

On-demand billing mode scales automatically with burst traffic.

### 5. CDK Stack — `TransformationPlatformStack`

The entire platform is defined in `cdk/app.py` using AWS CDK Python constructs. A single `cdk deploy` command provisions all resources with correct IAM roles (least privilege), environment-specific configuration, and tagging.

---

## Deployment

### Prerequisites

```bash
pip install aws-cdk-lib constructs boto3
npm install -g aws-cdk
aws configure --profile transformation-poc
```

### Bootstrap CDK (first time only)

```bash
cdk bootstrap aws://ACCOUNT_ID/eu-west-2 --profile transformation-poc
```

### Deploy to Staging

```bash
cdk deploy TransformationPlatformStack \
  --context env=staging \
  --profile transformation-poc
```

### Deploy to Production

```bash
cdk deploy TransformationPlatformStack \
  --context env=production \
  --profile transformation-poc \
  --require-approval broadening
```

### Destroy (teardown)

```bash
cdk destroy TransformationPlatformStack --profile transformation-poc
```

---

## CI/CD Pipeline

The GitHub Actions workflow (`serverless-ci.yml`) implements a full GitOps pipeline:

| Trigger | Jobs Run | Outcome |
|---|---|---|
| Pull Request | lint, unit-tests, cdk-synth, cdk-diff | PR check gates |
| Push to `main` | all above + deploy-staging | Auto-deploy to staging |
| Release tag `v*` | all above + deploy-production | Production deployment |

**Key security feature:** AWS authentication uses OIDC federation — no long-lived IAM access keys are stored as GitHub secrets. GitHub Actions assumes an IAM role directly via the OIDC provider, with a trust policy scoped to the specific repository and branch.

---

## Running Tests Locally

```bash
pip install pytest moto boto3 pytest-cov

# Run all tests with coverage
pytest tests/ -v --cov=lambda --cov-report=term-missing

# Run only API handler tests
pytest tests/test_api_handler.py -v

# Run only event processor tests
pytest tests/test_event_processor.py -v
```

Expected output: **50+ tests, ~95% coverage**.

---

## Enterprise Patterns Demonstrated

| Pattern | Where | Why It Matters |
|---|---|---|
| Event-Driven Architecture | EventBridge + Lambda | Decouples producers from consumers; enables independent scaling |
| Strangler Fig via API Gateway | api_handler | Allows incremental migration of legacy endpoints |
| Saga / Compensating Transactions | Step Functions Catch | Maintains consistency without distributed locks |
| Dead Letter Queue | SQS DLQ | Zero message loss on processing failures |
| Single-Table DynamoDB Design | TransformationStore | Predictable performance at any scale |
| Infrastructure as Code | CDK Python | Reproducible, version-controlled infrastructure |
| Least-Privilege IAM | CDK IAM constructs | Each Lambda has only the permissions it needs |
| OIDC Keyless CI/CD | GitHub Actions | Eliminates long-lived credential risk |
| Structured Logging | JSON CloudWatch | Machine-parseable logs for Insights queries |
| Distributed Tracing | X-Ray | End-to-end latency visibility across services |

---

## Author Notes

This POC was built to demonstrate depth in AWS serverless architecture, event-driven design, and infrastructure-as-code — skills directly relevant to the Cloud Software Engineer role at the digital transformation consultancy. The architecture mirrors patterns I have applied in production environments delivering cloud-native transformation programmes for enterprise clients.
