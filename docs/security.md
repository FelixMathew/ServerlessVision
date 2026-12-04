# Security Architecture & Controls

ServerlessVision applies defense-in-depth across identity, network transport, storage, IAM permissions, image parsing, and observability.

---

## 1. Authentication & Authorization

| Control | Implementation | Verification |
| :--- | :--- | :--- |
| **Cognito User Pool** | Minimum 12-char password policy (upper, lower, number, symbol), verified email recovery, `PreventUserExistenceErrors: ENABLED` | `template.yaml` (`UserPool`, `UserPoolClient`) |
| **API Gateway JWT Enforcement** | `CognitoJwtAuthorizer` validates `$request.header.Authorization` against Cognito issuer & client `aud` before Lambda invocation | `template.yaml` (`MediaHttpApi.Auth`) |
| **Strict Caller Identity** | `ApiFunction` extracts `user_id` exclusively from `requestContext.authorizer.jwt.claims.sub`; missing claims return `401 Unauthorized` | `src/handlers/api.py`, `test_api_handler.py` |
| **Per-Record Ownership** | `GET /jobs/{job_id}` verifies `item["user_id"] == caller_sub` and returns `403 Forbidden` otherwise | `src/common/dynamodb_repo.py`, `test_api_handler.py` |
| **Pagination Cursor Binding** | `next_token` cursor validates exact key schema and verifies `cursor.user_id == caller_sub` to block partition probing | `src/common/validation.py`, `test_validation.py` |

---

## 2. S3 & Presigned URL Security

- **Private Buckets Only**: Both `SourceMediaBucket` and `ProcessedMediaBucket` set all four `PublicAccessBlockConfiguration` flags (`BlockPublicAcls`, `BlockPublicPolicy`, `IgnorePublicAcls`, `RestrictPublicBuckets`) to `true`.
- **TLS Enforcement**: Explicit `AWS::S3::BucketPolicy` on both buckets denies all `s3:*` actions when `aws:SecureTransport` is `false`.
- **Encryption at Rest**: AES-256 SSE-S3 with S3 Bucket Keys enabled on both buckets; `upload_processed_object` also specifies `ServerSideEncryption="AES256"`.
- **Short-Lived Scoped Presigned URLs**:
  - Upload PUT URLs expire in `300s` (5 minutes), locked to `uploads/<user_id>/<job_id>/<sanitized_filename>` and declared `Content-Type`.
  - Download GET URLs expire in `900s` (15 minutes) and are generated on demand during `GET /jobs/{job_id}` (never persisted in DynamoDB or SNS payloads).
- **Narrow CORS**: API Gateway and `SourceMediaBucket` CORS policies allow ONLY the configured `AllowedOrigin` parameter (no wildcard `*`).

---

## 3. Input Validation & Pillow Media Hardening

Client-supplied headers and extensions are never trusted:

1. **Filename Sanitization (`sanitize_filename`)**: Rejects `/`, `\`, `..`, `%2e`, `%2f`, `%5c`, null bytes, hidden dotfiles, whitespace, and non-whitelisted characters.
2. **MIME & Extension Consistency**: Restricts uploads to `image/jpeg` (`.jpg`/`.jpeg`), `image/png` (`.png`), and `image/webp` (`.webp`).
3. **Bounded Reads (`read_source_object`)**: Inspects `HeadObject.ContentLength` before reading at most `MAX_FILE_SIZE_BYTES + 1` bytes (`10 MiB` default), rejecting 0-byte or oversized objects before Pillow touches them.
4. **Decompression Bomb Protection (`process_image_bytes`)**: Enforces `Image.MAX_IMAGE_PIXELS` (`25,000,000` pixels default) and promotes `Image.DecompressionBombWarning` to a hard error (`DecompressionBombError`).
5. **Two-Pass Content Verification**:
   - Pass 1 checks actual image format magic headers (`JPEG`, `PNG`, `WEBP`), ensures the actual format matches the job's declared `content_type`, and runs `probe.verify()`.
   - Pass 2 calls `img.load()` to decode all pixel chunks and catch truncated or corrupted files.
6. **Privacy EXIF Stripping**:
   - Output thumbnails are re-encoded cleanly with **no EXIF chunk**, stripping GPS coordinates and camera serials.
   - DynamoDB `metadata.exif_summary` stores only a small safe allowlist (`Make`, `Model`, `Software`, `DateTimeOriginal`, `Orientation`, `LensModel`), explicitly discarding `GPSInfo` and `MakerNote`.

---

## 4. Least-Privilege IAM Summary

| Role / Principal | Allowed Resources | Allowed Actions |
| :--- | :--- | :--- |
| `ApiFunction` | `JobsTable` & `UserJobsIndex` | `dynamodb:PutItem`, `dynamodb:GetItem`, `dynamodb:Query` |
| `ApiFunction` | `SourceMediaBucket/uploads/*` | `s3:PutObject` (for presigning only) |
| `ApiFunction` | `ProcessedMediaBucket/processed/*` | `s3:GetObject` (for presigning only) |
| `ProcessorFunction` | `SourceMediaBucket/uploads/*` | `s3:GetObject` (+ conditional `s3:ListBucket` on `uploads/*`) |
| `ProcessorFunction` | `ProcessedMediaBucket/processed/*` | `s3:PutObject` |
| `ProcessorFunction` | `JobsTable` | `dynamodb:GetItem`, `dynamodb:UpdateItem` |
| `ProcessorFunction` | `ProcessingQueue` | `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes`, `sqs:ChangeMessageVisibility` |
| `ProcessorFunction` | `NotificationsTopic` | `sns:Publish` |
| `s3.amazonaws.com` | `ProcessingQueue` | `sqs:SendMessage` conditioned on `aws:SourceAccount` and `aws:SourceArn` |

---

## 5. Logging & Secret Hygiene

- `JsonLogFormatter` and `redact_value` in `src/common/logging_utils.py` automatically redact keys containing `token`, `secret`, `password`, `authorization`, `presigned`, `upload_url`, `download_url`, `signature`, `jwt`, `claims`, and `email`, as well as regex-mask `X-Amz-Signature=...` and `Bearer ...` substrings in log messages.
- No secrets, AWS account IDs, or credentials are stored in code or `samconfig.toml`; CI/CD uses GitHub Actions OIDC (`id-token: write`) instead of IAM user keys.
- Static SAST (`bandit`), linter security rules (`ruff` `S` rules), and CVE checks (`pip-audit`) run on every pull request.
