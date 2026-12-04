# ServerlessVision — Event-Driven Media Processing Pipeline on AWS

ServerlessVision is a production-structured, security-hardened AWS serverless media-processing pipeline built with **AWS SAM**, **Python 3.12**, **Amazon Cognito**, **API Gateway (HTTP API)**, **Amazon S3**, **Amazon SQS (+ Dead-Letter Queue)**, **AWS Lambda (Pillow)**, **Amazon DynamoDB**, **Amazon SNS**, **CloudWatch**, and **GitHub Actions (OIDC)**.

Authenticated users request short-lived presigned S3 upload URLs through API Gateway, upload images directly to a private S3 bucket, trigger asynchronous thumbnailing and metadata extraction via S3 Event Notifications and SQS, track job states in DynamoDB, and receive structured SNS alerts on job completion or permanent failure.

---

## Table of Contents

- [Architecture Diagram](#architecture-diagram)
- [End-to-End Event Flow](#end-to-end-event-flow)
- [AWS Service Responsibilities](#aws-service-responsibilities)
- [Repository Structure](#repository-structure)
- [Local Development & Testing](#local-development--testing)
- [Prerequisites & AWS Setup](#prerequisites--aws-setup)
- [SAM Build, Validation & Deployment](#sam-build-validation--deployment)
- [Cognito Authentication & JWT Usage](#cognito-authentication--jwt-usage)
- [Presigned Upload & Job-Status API Examples](#presigned-upload--job-status-api-examples)
- [Retry Policies & Dead-Letter Queue Recovery](#retry-policies--dead-letter-queue-recovery)
- [Monitoring & Troubleshooting](#monitoring--troubleshooting)
- [Security Controls](#security-controls)
- [AWS Cost Considerations & Cleanup](#aws-cost-considerations--cleanup)
- [Known Limitations & Future Enhancements](#known-limitations--future-enhancements)

---

## Architecture Diagram

```mermaid
flowchart LR
    Client["Client Application / CLI"] -->|"1. Auth (JWT)"| Cognito["Amazon Cognito<br/>UserPool + Client"]
    Client -->|"2. POST /uploads<br/>GET /jobs, GET /jobs/{job_id}"| APIGW["API Gateway HTTP API<br/>CognitoJwtAuthorizer"]
    APIGW -->|"JWT claims.sub + requestId"| APILambda["ApiFunction<br/>(Python 3.12 Lambda)"]
    APILambda -->|"PutItem / GetItem / Query"| DynamoDB["Amazon DynamoDB<br/>JobsTable + UserJobsIndex"]
    APILambda -->|"Sign PutObject / GetObject"| S3Src["SourceMediaBucket<br/>(Private, AES256, TLS-only)"]
    Client -->|"3. Direct HTTPS PUT"| S3Src
    S3Src -->|"4. s3:ObjectCreated:*<br/>(prefix: uploads/)"| SQS["ProcessingQueue (SQS)<br/>VisibilityTimeout: 360s"]
    SQS -->|"Exhausted maxReceiveCount=3"| DLQ["ProcessingDLQ (SQS)<br/>14-day Retention"]
    SQS -->|"5. BatchSize=5<br/>ReportBatchItemFailures"| ProcLambda["ProcessorFunction<br/>(Lambda + Pillow 1024MB)"]
    ProcLambda -->|"Read & Validate Bytes"| S3Src
    ProcLambda -->|"6. PutObject thumbnails<br/>(thumb_256, medium_800)"| S3Dst["ProcessedMediaBucket<br/>(Private, AES256, No Events)"]
    ProcLambda -->|"7. Conditional State Updates"| DynamoDB
    ProcLambda -->|"8. At-most-once Alert"| SNS["NotificationsTopic (SNS)<br/>JOB_COMPLETED / JOB_FAILED"]
    APILambda -->|"Structured JSON Logs"| CW["CloudWatch Logs & Alarms"]
    ProcLambda -->|"Structured JSON Logs"| CW
    CW -->|"Alarm Actions"| SNS
```

---

## End-to-End Event Flow

ServerlessVision standardizes on one non-redundant workflow (`POST /uploads`, `GET /jobs`, `GET /jobs/{job_id}`) so S3 upload completion drives asynchronous processing automatically without a duplicate `POST /jobs` enqueue endpoint:

1. **Authenticate**: Client signs in with Amazon Cognito (`UserPoolClient`) and obtains a JWT `IdToken`.
2. **Request Upload Slot (`POST /uploads`)**:
   - `MediaHttpApi` verifies the JWT signature, issuer (`UserPool`), and audience (`UserPoolClient`).
   - `ApiFunction` extracts `user_id` strictly from `requestContext.authorizer.jwt.claims.sub`, validates `filename`, `content_type`, `file_size`, and `options.thumbnail_sizes`, creates a `PENDING_UPLOAD` job in `JobsTable`, and returns a 300-second presigned `PUT` URL restricted to `uploads/<user_id>/<job_id>/<filename>`.
3. **Direct Client Upload**: Client uploads the raw image via HTTPS `PUT` directly to `SourceMediaBucket` with the required `Content-Type` header.
4. **Queue Trigger**: `SourceMediaBucket` emits an `s3:ObjectCreated:*` notification (filtered strictly to `uploads/`) to `ProcessingQueue`.
5. **Idempotent Processing**:
   - `ProcessorFunction` receives up to 5 SQS messages (`ReportBatchItemFailures` enabled).
   - It acquires an atomic conditional `PROCESSING` lease (`120s`) in `JobsTable` (`PENDING_UPLOAD` / `PENDING_RETRY` / expired lease / `TRANSIENT_EXHAUSTED`), skipping `COMPLETED` or `PERMANENT` failed duplicates.
   - It runs bounded `HeadObject` + `GetObject` (`MAX_FILE_SIZE_BYTES = 10 MiB`), validates magic bytes and pixel limits (`MAX_IMAGE_PIXELS = 25 MP`) with Pillow, extracts safe metadata (excluding GPS EXIF), and writes `thumb_256` and `medium_800` thumbnails (EXIF-stripped) to `ProcessedMediaBucket` under `processed/<user_id>/<job_id>/`.
6. **Persist & Notify**: `ProcessorFunction` atomically transitions the job to `COMPLETED` and publishes a single `JOB_COMPLETED` event to `NotificationsTopic` (guarded by `notification_sent` conditional update).
7. **Retrieve Results (`GET /jobs/{job_id}`)**: Owner retrieves metadata and fresh 900-second presigned `GET` download URLs for each processed thumbnail.

---

## AWS Service Responsibilities

| Service | Resource ID in `template.yaml` | Responsibility |
| :--- | :--- | :--- |
| **Amazon Cognito** | `UserPool`, `UserPoolClient` | User directory, password policy (12+ chars), JWT issuance |
| **Amazon API Gateway** | `MediaHttpApi` | HTTPS API routes, Cognito JWT enforcement, throttling, narrow CORS, access logs |
| **AWS Lambda** | `ApiFunction`, `ProcessorFunction` | Presigned URL & job API (`256 MB`, `15s`); Pillow async processing (`1024 MB`, `60s`) |
| **Amazon S3** | `SourceMediaBucket`, `ProcessedMediaBucket` | Separate encrypted private buckets preventing recursive S3 triggers |
| **Amazon SQS** | `ProcessingQueue`, `ProcessingDLQ` | Buffered async dispatch (`VisibilityTimeout: 360s`), partial batch failures, 3-retry DLQ isolation |
| **Amazon DynamoDB** | `JobsTable` (`UserJobsIndex` GSI) | Job state machine, conditional leases, metadata storage, paginated user job queries |
| **Amazon SNS** | `NotificationsTopic` | `JOB_COMPLETED`, `JOB_FAILED`, and CloudWatch alarm alert delivery |
| **Amazon CloudWatch** | Log Groups, `ProcessingFailureMetricFilter`, 7 Alarms | Structured JSON logging, latency/failure tracking, error/throttle/queue/DLQ alerting |

---

## Repository Structure

```text
ServerlessVision/
├── .github/workflows/
│   ├── ci.yml                     # Ruff, Bandit, pip-audit, pytest, cfn-lint, sam validate & build
│   └── deploy.yml                 # OIDC deployment workflow with dev/staging/prod environments
├── docs/
│   ├── architecture.md            # Sequence diagram, state machine, DynamoDB & SQS math
│   ├── deployment.md              # Local SAM deploy, OIDC setup, Cognito & integration testing
│   ├── security.md                # Threat model, IAM table, Pillow & S3 controls
│   └── troubleshooting.md         # CloudWatch Logs Insights queries, alarms & DLQ redrive
├── src/
│   ├── requirements.txt           # Lambda runtime dependency (Pillow)
│   ├── common/
│   │   ├── config.py              # Environment configuration (AppConfig) & allowed presets
│   │   ├── dynamodb_repo.py       # Conditional transitions, lease acquisition, GSI pagination
│   │   ├── exceptions.py          # Typed API & permanent/retryable processing errors
│   │   ├── logging_utils.py       # Single-line JSON logger with automatic secret redaction
│   │   ├── s3_service.py          # Scoped presigned URLs & bounded object I/O
│   │   ├── sns_service.py         # Non-sensitive SNS event publisher
│   │   └── validation.py          # Traversal blocking, MIME/extension checks, cursor validation
│   ├── services/
│   │   └── image_processor.py     # Pillow validation, bomb defense, EXIF stripping, resizing
│   └── handlers/
│       ├── api.py                 # API Gateway HTTP API handler (POST /uploads, GET /jobs*)
│       └── processor.py           # SQS batch handler with partial failures & idempotency
├── tests/
│   ├── conftest.py                # Moto AWS fixtures, image builders, API/SQS event helpers
│   ├── unit/                      # Unit tests covering all modules & failure modes
│   └── integration/
│       └── test_aws_pipeline.py   # Opt-in live AWS end-to-end test (RUN_AWS_INTEGRATION_TESTS=true)
├── .env.example                   # Placeholder configuration variables only
├── .gitignore
├── Makefile                       # Developer shortcuts (lint, test, validate, build, deploy)
├── pyproject.toml                 # pytest, coverage, ruff, and bandit settings
├── requirements-dev.txt           # Local dev, moto, pytest, ruff, bandit, cfn-lint, pip-audit
├── samconfig.toml                 # Non-secret dev/staging/prod SAM deployment profiles
└── template.yaml                  # Complete AWS SAM Infrastructure-as-Code definition
```

---

## Local Development & Testing

### Linux / macOS

```bash
python3.12 -m venv .venv
source .venv/bin/activate
make install
make lint
make security
make test-cov
```

### Windows PowerShell

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
ruff check src tests
bandit -r src -c pyproject.toml
pytest -m unit --cov=src --cov-report=term-missing
cfn-lint template.yaml
```

Unit tests run entirely offline using `moto` to mock S3, DynamoDB, SQS, and SNS. Live AWS integration tests in `tests/integration/test_aws_pipeline.py` are skipped by default unless `RUN_AWS_INTEGRATION_TESTS=true` is explicitly configured against a deployed environment.

---

## Prerequisites & AWS Setup

- AWS Account with IAM permissions to deploy SAM/CloudFormation stacks
- [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)
- [AWS SAM CLI](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/install-sam-cli.html)
- [Docker](https://docs.docker.com/get-docker/) (for `sam build --use-container` to build Linux `x86_64` Pillow wheels cleanly from Windows/macOS)
- For CI/CD deployment, see [docs/deployment.md](docs/deployment.md) for configuring the **GitHub Actions AWS OIDC IAM Role** (`AWS_DEPLOY_ROLE_ARN`) and `dev` / `staging` / `prod` environment approvals.

---

## SAM Build, Validation & Deployment

```bash
# 1. Lint & validate SAM template
cfn-lint template.yaml
sam validate --template-file template.yaml --lint

# 2. Build Lambda deployment packages using Amazon Linux Python 3.12 container
sam build --template-file template.yaml --use-container

# 3. Deploy to dev using samconfig.toml
sam deploy --config-file samconfig.toml --config-env default

# Optional: override AllowedOrigin and subscribe an email for SNS alerts
sam deploy \
  --config-file samconfig.toml \
  --config-env default \
  --parameter-overrides \
    Environment=dev \
    AllowedOrigin=https://app.serverlessvision.example.com \
    NotificationEmail=you@example.com
```

### Key Stack Environment Variables

Configured automatically on both Lambda functions via `Globals.Function.Environment.Variables` in `template.yaml` (see `.env.example` for reference):

- `ENVIRONMENT`, `JOBS_TABLE_NAME`, `SOURCE_BUCKET_NAME`, `PROCESSED_BUCKET_NAME`, `NOTIFICATIONS_TOPIC_ARN`
- `ALLOWED_ORIGIN` (narrow CORS origin)
- `PRESIGNED_UPLOAD_EXPIRY_SECONDS` (`300`), `PRESIGNED_DOWNLOAD_EXPIRY_SECONDS` (`900`)
- `MAX_FILE_SIZE_BYTES` (`10485760` / 10 MiB), `MAX_IMAGE_PIXELS` (`25000000` / 25 MP)
- `MAX_RECEIVE_COUNT` (`3`), `PROCESSING_LEASE_SECONDS` (`120`), `LOG_LEVEL` (`INFO`)

---

## Cognito Authentication & JWT Usage

```bash
# Sign up, confirm, and acquire an ID token from Cognito
aws cognito-idp sign-up \
  --client-id "$USER_POOL_CLIENT_ID" \
  --username "user@example.com" \
  --password "StrongPass#2026!"

aws cognito-idp admin-confirm-sign-up \
  --user-pool-id "$USER_POOL_ID" \
  --username "user@example.com"

ID_TOKEN=$(aws cognito-idp initiate-auth \
  --client-id "$USER_POOL_CLIENT_ID" \
  --auth-flow USER_PASSWORD_AUTH \
  --auth-parameters USERNAME="user@example.com",PASSWORD="StrongPass#2026!" \
  --query "AuthenticationResult.IdToken" \
  --output text)
```

Pass the token on every API call as `Authorization: Bearer $ID_TOKEN`.

---

## Presigned Upload & Job-Status API Examples

### 1. Request Presigned Upload URL (`POST /uploads`)

```bash
CREATE_RESP=$(curl -sS -X POST "${API_ENDPOINT}/uploads" \
  -H "Authorization: Bearer ${ID_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-trace-001" \
  -d '{
    "filename": "mountain_sunset.jpg",
    "content_type": "image/jpeg",
    "file_size": 245760,
    "options": {
      "thumbnail_sizes": ["thumb_256", "medium_800"]
    }
  }')
echo "$CREATE_RESP"
```

Response (`201 Created`):

```json
{
  "job_id": "c7a6b9e2-4f10-4c9a-9f12-8a4e3d210001",
  "correlation_id": "demo-trace-001",
  "status": "PENDING_UPLOAD",
  "upload": {
    "url": "https://<stack>-source-...s3.amazonaws.com/uploads/...?X-Amz-Expires=300&...",
    "method": "PUT",
    "expires_in": 300,
    "headers": {
      "Content-Type": "image/jpeg"
    },
    "s3_key": "uploads/<cognito-sub>/c7a6b9e2-4f10-4c9a-9f12-8a4e3d210001/mountain_sunset.jpg"
  }
}
```

### 2. Upload Image Directly to S3

```bash
curl -sS -X PUT "${UPLOAD_URL}" \
  -H "Content-Type: image/jpeg" \
  --upload-file ./mountain_sunset.jpg
```

### 3. Poll Job Status & Download URLs (`GET /jobs/{job_id}`)

```bash
curl -sS "${API_ENDPOINT}/jobs/${JOB_ID}" \
  -H "Authorization: Bearer ${ID_TOKEN}"
```

Completed response (`200 OK`):

```json
{
  "job_id": "c7a6b9e2-4f10-4c9a-9f12-8a4e3d210001",
  "correlation_id": "demo-trace-001",
  "status": "COMPLETED",
  "filename": "mountain_sunset.jpg",
  "content_type": "image/jpeg",
  "expected_size_bytes": 245760,
  "metadata": {
    "width": 1920,
    "height": 1080,
    "format": "JPEG",
    "file_size_bytes": 245760,
    "sha256": "9f86d081884c7d659a2feaa0c55ad015...",
    "has_exif": true,
    "exif_summary": {"Make": "Canon", "Model": "EOS R6"}
  },
  "outputs": [
    {
      "preset": "thumb_256",
      "key": "processed/<sub>/c7a6b9e2-4f10-4c9a-9f12-8a4e3d210001/thumb_256.jpg",
      "width": 256,
      "height": 144,
      "size_bytes": 8412,
      "download_url": "https://<stack>-processed-...s3.amazonaws.com/...?X-Amz-Expires=900&...",
      "download_expires_in": 900
    }
  ]
}
```

### 4. List Authenticated User's Jobs (`GET /jobs`)

```bash
curl -sS "${API_ENDPOINT}/jobs?limit=20&status=COMPLETED" \
  -H "Authorization: Bearer ${ID_TOKEN}"
```

---

## Retry Policies & Dead-Letter Queue Recovery

- **Visibility vs Lambda Timeout**: `ProcessingQueue.VisibilityTimeout` (`360s`) equals `6 × ProcessorFunction.Timeout` (`60s`), preventing duplicate deliveries during normal processing.
- **Partial Batch Retries**: `MediaUploadQueueEvent` configures `ReportBatchItemFailures` with `BatchSize: 5` and `MaximumConcurrency: 10`.
- **Error Classification**:
  - **Permanent content errors** (`CORRUPTED_IMAGE`, `CONTENT_TYPE_MISMATCH`, `DECOMPRESSION_BOMB`, `FILE_SIZE_EXCEEDED`) immediately mark the job `FAILED` (`error_category = "PERMANENT"`), emit one SNS alert, and acknowledge the SQS message so invalid files do not poison-loop into the DLQ.
  - **Transient infrastructure errors** mark the job `PENDING_RETRY` on attempts `1` and `2` and return `itemIdentifier` in `batchItemFailures`. On attempt `3` (`maxReceiveCount = 3`), the job transitions to `FAILED` (`error_category = "TRANSIENT_EXHAUSTED"`), triggers one SNS failure notification, and routes the SQS message to `ProcessingDLQ`.
- **Safe Redrive**: After fixing the underlying issue, inspect `ProcessingDLQ` and run `aws sqs start-message-move-task` (see [docs/troubleshooting.md](docs/troubleshooting.md)). `ProcessorFunction` permits re-acquiring `TRANSIENT_EXHAUSTED` jobs while rejecting duplicate deliveries for `COMPLETED` jobs.

---

## Monitoring & Troubleshooting

- **Structured JSON Logs**: Every log line includes `request_id`, `correlation_id`, `job_id`, `s3_object_key`, `processing_stage`, `status`, `error_category`, and `processing_duration_ms`, with automatic redaction of tokens and presigned URL signatures.
- **CloudWatch Alarms** (all routed to `NotificationsTopic`):
  - `<stack>-api-errors` and `<stack>-api-throttles`
  - `<stack>-processor-errors` and `<stack>-processor-throttles`
  - `<stack>-queue-depth` (`>= 50` visible messages for 10m)
  - `<stack>-dlq-messages` (`>= 1` message in `ProcessingDLQ`)
  - `<stack>-job-failures` (metric filter on `{ $.status = "FAILED" }`)

Full Logs Insights queries and runbooks are documented in [docs/troubleshooting.md](docs/troubleshooting.md).

---

## Security Controls

- All S3 buckets are private (`BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets`), encrypted with AES-256 (`BucketKeyEnabled`), and enforce TLS (`aws:SecureTransport: false` denied).
- DynamoDB `JobsTable` enables encryption at rest and Point-in-Time Recovery (PITR).
- Cognito JWT authorization enforced at API Gateway; DynamoDB ownership verified (`403 Forbidden`) and pagination cursor bound to caller `sub`.
- Magic-byte / Pillow content validation, decompression-bomb protection (`MAX_IMAGE_PIXELS`), filename traversal sanitization, and EXIF GPS stripping.
- Narrow CORS (`AllowedOrigin`, never `*`), prefix-scoped least-privilege IAM roles, automatic log redaction, and GitHub Actions OIDC without long-lived IAM keys.

See [docs/security.md](docs/security.md) for the complete threat-control matrix.

---

## AWS Cost Considerations & Cleanup

- **Pay-per-request / serverless idle footprint**: DynamoDB (`PAY_PER_REQUEST`), HTTP API, Lambda, SQS, and SNS incur near-zero cost when idle. S3 storage costs scale with stored media and are bounded by configurable lifecycle expiration (`SourceMediaRetentionDays: 90`, `ProcessedMediaRetentionDays: 365`, and `STANDARD_IA` transition at 30 days on processed media). CloudWatch log retention defaults to `30` days.
- **Safe Cleanup**: `SourceMediaBucket`, `ProcessedMediaBucket`, and `JobsTable` declare `DeletionPolicy: Retain` to prevent accidental media loss. Empty buckets manually before running `sam delete --stack-name serverlessvision-dev` if full teardown is desired (see [docs/deployment.md](docs/deployment.md#7-stack-cleanup)).

---

## Known Limitations & Future Enhancements

- **Supported Image Formats**: Currently supports `JPEG`, `PNG`, and `WEBP` up to 10 MiB / 25 MP; animated GIFs, RAW camera formats, and video transcoding are intentionally excluded.
- **Upload Size Verification**: Presigned `PUT` URLs validate declared `file_size` before issuance and enforce actual byte size in `ProcessorFunction` (`HeadObject` + bounded stream read); migrating to S3 Presigned `POST` policies would enforce `content-length-range` at the S3 edge before upload bytes finish.
- **Future Enhancements**:
  - Amazon Rekognition moderation/label tagging step or AWS Step Functions orchestration for multi-stage video/OCR pipelines.
  - WebSocket API or EventBridge push updates to notify frontend clients without polling `GET /jobs/{job_id}`.
  - CloudFront distribution with Origin Access Control (OAC) in front of `ProcessedMediaBucket` for cached edge thumbnail delivery.
