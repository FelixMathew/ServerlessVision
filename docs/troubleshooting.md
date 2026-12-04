# Monitoring, Troubleshooting & DLQ Recovery

## 1. Structured CloudWatch Logging

Both `ApiFunction` and `ProcessorFunction` emit single-line JSON logs to CloudWatch Logs with consistent correlation fields:

| Field | Description |
| :--- | :--- |
| `request_id` | API Gateway `requestId` or Lambda `aws_request_id` |
| `correlation_id` | Propagated `X-Correlation-Id` (or API `request_id`) carried into DynamoDB & SNS |
| `job_id` | Stable UUIDv4 identifying the media job |
| `s3_object_key` | Source object key (`uploads/<user_id>/<job_id>/<filename>`) |
| `processing_stage` | Lifecycle stage (`CREATE_UPLOAD`, `DOWNLOAD_SOURCE`, `PROCESS_IMAGE`, `UPLOAD_OUTPUTS`, `COMPLETED`, `RETRY_BACKOFF`, `FAILED`, `DLQ_EXHAUSTED`) |
| `status` | Job or operation status (`PENDING_UPLOAD`, `PROCESSING`, `PENDING_RETRY`, `COMPLETED`, `FAILED`) |
| `error_category` | `CLIENT_VALIDATION`, `AUTH`, `AUTHZ`, `PERMANENT`, `TRANSIENT`, `TRANSIENT_EXHAUSTED`, or `INTERNAL` |
| `processing_duration_ms` | End-to-end execution duration in milliseconds |

### Useful CloudWatch Logs Insights Queries

**Trace a single job end-to-end across API and Processor log groups:**
```sql
fields @timestamp, service, level, processing_stage, status, error_category, processing_duration_ms, message
| filter job_id = "<JOB_ID>" or correlation_id = "<CORRELATION_ID>"
| sort @timestamp asc
```

**Find all failed jobs in the last 24 hours:**
```sql
fields @timestamp, job_id, correlation_id, s3_object_key, error_category, details.error_code, details.reason
| filter status = "FAILED"
| sort @timestamp desc
| limit 50
```

**Compute processing latency percentiles:**
```sql
filter service = "processor" and status = "COMPLETED"
| stats avg(processing_duration_ms) as avg_ms,
        pct(processing_duration_ms, 95) as p95_ms,
        max(processing_duration_ms) as max_ms
```

---

## 2. CloudWatch Alarms Runbook

All alarms publish notifications to `NotificationsTopic`.

| Alarm Name Pattern | Trigger Condition | Investigation Steps |
| :--- | :--- | :--- |
| `*-api-errors` | `ApiFunction` `Errors >= 1` (5m) | Inspect `/aws/lambda/<stack>-api` for unhandled exceptions or DynamoDB IAM/throttling errors. |
| `*-api-throttles` | `ApiFunction` `Throttles >= 1` (5m) | Check account Lambda concurrency limits and API Gateway traffic bursts. |
| `*-processor-errors` | `ProcessorFunction` `Errors >= 1` (5m) | Inspect `/aws/lambda/<stack>-processor` for unhandled runtime crashes or OOM/timeouts. |
| `*-processor-throttles` | `ProcessorFunction` `Throttles >= 1` (5m) | Verify account concurrency quota vs `MaximumConcurrency: 10` on the SQS event source mapping. |
| `*-queue-depth` | `ProcessingQueue` visible messages `>= 50` for 10m | Check whether `ProcessorFunction` latency increased or downstream S3/DynamoDB is throttling. |
| `*-dlq-messages` | `ProcessingDLQ` visible messages `>= 1` (1m) | **Immediate action:** Follow the DLQ Investigation & Redrive procedure below. |
| `*-job-failures` | Log metric filter `{ $.status = "FAILED" } >= 1` | Query Logs Insights by `error_category`: `PERMANENT` indicates bad user uploads; `TRANSIENT_EXHAUSTED` indicates infrastructure outages. |

---

## 3. Investigating & Safely Reprocessing Dead-Letter Queue (DLQ) Messages

Messages enter `ProcessingDLQ` **only** when transient/unexpected infrastructure errors exhaust `maxReceiveCount = 3` attempts. Permanent user-content failures (corrupted files, MIME spoofing, oversized uploads) are marked `FAILED` (`PERMANENT`) and acknowledged immediately so they do not clog the DLQ.

### Step 1: Peek at DLQ Messages Without Deleting Them

```bash
DLQ_URL=$(aws cloudformation describe-stacks --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs[?OutputKey=='ProcessingDLQUrl'].OutputValue" --output text)

aws sqs receive-message \
  --queue-url "$DLQ_URL" \
  --max-number-of-messages 5 \
  --visibility-timeout 30 \
  --attribute-names All
```

Extract the S3 `object.key` (`uploads/<user_id>/<job_id>/<filename>`) from the message body.

### Step 2: Inspect Job State & Logs

```bash
TABLE_NAME=$(aws cloudformation describe-stacks --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs[?OutputKey=='JobsTableName'].OutputValue" --output text)

aws dynamodb get-item \
  --table-name "$TABLE_NAME" \
  --key '{"job_id": {"S": "<JOB_ID>"}}'
```

Verify:
- `status == "FAILED"` and `error_category == "TRANSIENT_EXHAUSTED"` (or `PENDING_RETRY`).
- `source_key` still exists in `SourceMediaBucket` (`aws s3api head-object ...`).
- The root cause visible in CloudWatch Logs for `<JOB_ID>` (e.g., temporary outage, misconfigured env var, memory limit) has been resolved.

### Step 3: Safely Redrive Messages Back to `ProcessingQueue`

Because `acquire_processing_lease` permits transitioning `FAILED` (`TRANSIENT_EXHAUSTED`) back into `PROCESSING`, while strictly blocking `COMPLETED` or `PERMANENT` failures, AWS SQS DLQ Redrive is completely idempotent and safe:

```bash
DLQ_ARN=$(aws sqs get-queue-attributes --queue-url "$DLQ_URL" \
  --attribute-names QueueArn --query "Attributes.QueueArn" --output text)
MAIN_QUEUE_URL=$(aws cloudformation describe-stacks --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs[?OutputKey=='ProcessingQueueUrl'].OutputValue" --output text)
MAIN_QUEUE_ARN=$(aws sqs get-queue-attributes --queue-url "$MAIN_QUEUE_URL" \
  --attribute-names QueueArn --query "Attributes.QueueArn" --output text)

aws sqs start-message-move-task \
  --source-arn "$DLQ_ARN" \
  --destination-arn "$MAIN_QUEUE_ARN" \
  --max-number-of-messages-per-second 5
```

Monitor progress with `aws sqs list-message-move-tasks --source-arn "$DLQ_ARN"` and confirm the job reaches `COMPLETED` in DynamoDB and emits its completion SNS alert.
