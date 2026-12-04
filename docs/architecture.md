# ServerlessVision Architecture

## 1. Design Principles & API Workflow Choice

ServerlessVision implements a single, non-redundant, event-driven media processing workflow:

1. **`POST /uploads`** — Authenticated client declares file metadata (`filename`, `content_type`, `file_size`, optional `options.thumbnail_sizes`). `ApiFunction` creates a job item in DynamoDB (`PENDING_UPLOAD`) and returns a short-lived (`300s`) S3 presigned `PUT` URL scoped to `uploads/<user_id>/<job_id>/<filename>`.
2. **Direct S3 Upload** — Client uploads binary image data directly to `SourceMediaBucket` over HTTPS (`PUT`) without routing binary payloads through API Gateway or Lambda.
3. **Event-Driven Processing** — S3 `ObjectCreated:*` notifications filtered strictly to `uploads/` enqueue messages onto `ProcessingQueue` (SQS). `ProcessorFunction` consumes batches of up to `5` messages with `ReportBatchItemFailures` enabled.
4. **`GET /jobs` and `GET /jobs/{job_id}`** — Authenticated users list their jobs with cursor pagination or retrieve individual job status, extracted metadata, and fresh short-lived (`900s`) presigned `GET` download URLs for processed thumbnails.

> **Why no separate `POST /jobs` endpoint?**  
> Because S3 ObjectCreated events trigger asynchronous processing automatically once the presigned upload completes, adding a manual `POST /jobs` enqueue route would introduce dual state machines and redundant failure modes. Keeping `POST /uploads` as the single job-initiation entrypoint keeps DynamoDB state, correlation IDs, and S3 keys strictly aligned.

---

## 2. System Flow & Sequence

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Cognito as Amazon Cognito
    participant APIGW as API Gateway (HTTP API)
    participant API as ApiFunction (Lambda)
    participant DDB as DynamoDB (JobsTable)
    participant S3Src as SourceMediaBucket
    participant SQS as ProcessingQueue (SQS)
    participant DLQ as ProcessingDLQ (SQS)
    participant Proc as ProcessorFunction (Lambda)
    participant S3Dst as ProcessedMediaBucket
    participant SNS as NotificationsTopic (SNS)

    Client->>Cognito: Authenticate (SRP / Password)
    Cognito-->>Client: JWT (ID / Access Token)

    Client->>APIGW: POST /uploads + Bearer JWT
    APIGW->>APIGW: Validate JWT (CognitoJwtAuthorizer)
    APIGW->>API: Invoke with claims.sub + requestId
    API->>DDB: PutItem (status=PENDING_UPLOAD)
    API->>S3Src: Sign short-lived PutObject URL (300s)
    API-->>Client: 201 Created (job_id, upload.url)

    Client->>S3Src: HTTP PUT binary image
    S3Src-->>SQS: s3:ObjectCreated:* (prefix: uploads/)

    SQS->>Proc: Deliver SQS batch (max 5, MaxConcurrency 10)
    Proc->>DDB: Conditional Update -> PROCESSING (120s lease)
    Proc->>S3Src: HeadObject + bounded GetObject
    Proc->>Proc: Validate magic bytes, pixel ceiling, extract metadata, resize (Pillow)
    Proc->>S3Dst: PutObject (thumb_256, medium_800, AES256)
    Proc->>DDB: Conditional Update -> COMPLETED + metadata + outputs
    Proc->>SNS: Publish JOB_COMPLETED (at-most-once via notification_sent flag)

    alt Transient Failure (attempts < 3)
        Proc->>DDB: Update -> PENDING_RETRY
        Proc-->>SQS: Return itemIdentifier in batchItemFailures
        SQS->>Proc: Retry after VisibilityTimeout (360s)
    else Exhausted Transient Retries (attempt == 3)
        Proc->>DDB: Update -> FAILED (TRANSIENT_EXHAUSTED)
        Proc->>SNS: Publish JOB_FAILED
        Proc-->>SQS: Return itemIdentifier -> SQS moves message to ProcessingDLQ
    else Permanent Validation Error (corrupt/spoofed/bomb)
        Proc->>DDB: Update -> FAILED (PERMANENT)
        Proc->>SNS: Publish JOB_FAILED
        Proc-->>SQS: Ack message (avoid DLQ poison loop)
    end

    Client->>APIGW: GET /jobs/{job_id} + Bearer JWT
    APIGW->>API: Invoke
    API->>DDB: GetItem + enforce item.user_id == claims.sub
    API->>S3Dst: Sign short-lived GetObject URLs (900s)
    API-->>Client: 200 OK (status, metadata, outputs)
```

---

## 3. Non-Recursive S3 Event Design

Infinite processing loops are impossible by construction:

- `SourceMediaBucket` ONLY triggers S3 notifications on prefix `uploads/`.
- `ProcessedMediaBucket` has **zero** event notifications configured.
- `ProcessorFunction` IAM permissions grant `s3:GetObject` ONLY on `SourceMediaBucket/uploads/*` and `s3:PutObject` ONLY on `ProcessedMediaBucket/processed/*`.

---

## 4. DynamoDB Data Model (`JobsTable`)

| Key / Index | Attribute | Type | Purpose |
| :--- | :--- | :--- | :--- |
| Primary Partition Key | `job_id` | `S` (UUIDv4) | O(1) lookup by `GET /jobs/{job_id}` and async processor |
| GSI `UserJobsIndex` PK | `user_id` | `S` (Cognito `sub`) | User-scoped job listing |
| GSI `UserJobsIndex` SK | `created_at` | `S` (ISO-8601 UTC) | Reverse-chronological sorting (`ScanIndexForward: false`) |

### State Machine & Lease-Based Idempotency

```mermaid
stateDiagram-v2
    [*] --> PENDING_UPLOAD: POST /uploads
    PENDING_UPLOAD --> PROCESSING: Conditional lease acquired
    PROCESSING --> COMPLETED: Processing succeeded
    PROCESSING --> PENDING_RETRY: Transient error (attempt < 3)
    PENDING_RETRY --> PROCESSING: SQS retry acquires lease
    PROCESSING --> FAILED: Permanent error OR attempt == 3 exhausted
    FAILED --> PROCESSING: DLQ Redrive (ONLY when error_category = TRANSIENT_EXHAUSTED)
    COMPLETED --> [*]
```

- **Duplicate S3 / SQS deliveries**: If `status == COMPLETED` (or `FAILED` with `PERMANENT`), `ProcessorFunction` skips processing and emits no duplicate output writes or SNS notifications.
- **At-most-once SNS notifications**: `claim_notification_dispatch` atomically flips `notification_sent` from `false` to `true` before publishing to SNS, and rolls back only if the SNS `Publish` call itself throws a transient error.
- **Deterministic output keys**: Thumbnails always write to `processed/<user_id>/<job_id>/<preset>.<ext>`, preventing orphan duplicate objects.

---

## 5. SQS & Lambda Timeout Alignment

| Setting | Value | Rationale |
| :--- | :--- | :--- |
| `ProcessorFunction.Timeout` | `60s` | Bounds single-invocation runtime |
| `ProcessorFunction.MemorySize` | `1024 MB` | Allocates additional vCPU for Pillow JPEG/PNG/WEBP resampling |
| `ProcessingQueue.VisibilityTimeout` | `360s` | `6 × Lambda Timeout` per AWS SQS best practices |
| `ProcessingQueue.RedrivePolicy.maxReceiveCount` | `3` | Allows 3 delivery attempts before moving message to `ProcessingDLQ` |
| `ProcessingDLQ.MessageRetentionPeriod` | `14 days` | Maximum SQS retention for post-mortem & redrive |
| `EventSourceMapping.BatchSize` | `5` | Balances throughput with per-message memory isolation |
| `EventSourceMapping.FunctionResponseTypes` | `ReportBatchItemFailures` | Retries only failing messages in a batch |
| `EventSourceMapping.ScalingConfig.MaximumConcurrency` | `10` | Shields DynamoDB & account concurrency from burst spikes |
