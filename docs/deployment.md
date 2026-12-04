# Deployment Guide

This guide covers local build/validation, manual AWS SAM deployments, Cognito user onboarding, and automated GitHub Actions OIDC CI/CD.

---

## 1. Prerequisites

- **AWS Account** with permissions to deploy CloudFormation/SAM stacks, IAM roles, Cognito, S3, SQS, DynamoDB, Lambda, API Gateway, SNS, and CloudWatch.
- **AWS CLI v2** (`aws --version`) configured locally for manual deploys.
- **AWS SAM CLI** (`sam --version`) for `sam validate`, `sam build`, and `sam deploy`.
- **Docker** (recommended for `sam build --use-container` so Pillow native C wheels match Amazon Linux `x86_64` Python 3.12).
- **Python 3.12** (or Python 3.11+ locally for running unit tests).

---

## 2. Local Build & Validation

```bash
# Install dev/test dependencies
python -m pip install -r requirements-dev.txt

# Run linter, static security scan, and unit tests
ruff check src tests
bandit -r src -c pyproject.toml
pytest -m unit --cov=src --cov-report=term-missing

# Validate CloudFormation & SAM template
cfn-lint template.yaml
sam validate --template-file template.yaml --lint

# Build Lambda deployment package (uses Docker container for Linux Pillow binaries)
sam build --template-file template.yaml --use-container
```

---

## 3. Manual SAM Deployment (`dev` / `staging` / `prod`)

`samconfig.toml` defines non-secret deployment profiles for `default` (`dev`), `staging`, and `prod`.

```bash
# Deploy to dev (interactive changeset confirmation)
sam deploy --config-file samconfig.toml --config-env default

# Deploy with custom allowed CORS origin and SNS alert email
sam deploy \
  --config-file samconfig.toml \
  --config-env default \
  --parameter-overrides \
    Environment=dev \
    AllowedOrigin=https://your-frontend.example.com \
    NotificationEmail=alerts@example.com
```

> **Note on Email Alerts:** If you pass `NotificationEmail`, AWS SNS sends a confirmation email. Click **Confirm subscription** to begin receiving completion, failure, and CloudWatch alarm notifications.

After deployment, capture stack outputs:

```bash
aws cloudformation describe-stacks \
  --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs" \
  --output table
```

---

## 4. Creating a Cognito Test User & Obtaining a JWT

```bash
USER_POOL_ID=$(aws cloudformation describe-stacks --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs[?OutputKey=='UserPoolId'].OutputValue" --output text)
CLIENT_ID=$(aws cloudformation describe-stacks --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs[?OutputKey=='UserPoolClientId'].OutputValue" --output text)
API_URL=$(aws cloudformation describe-stacks --stack-name serverlessvision-dev \
  --query "Stacks[0].Outputs[?OutputKey=='ApiEndpoint'].OutputValue" --output text)

# 1. Register user
aws cognito-idp sign-up \
  --client-id "$CLIENT_ID" \
  --username "demo@example.com" \
  --password "StrongPass#2026!"

# 2. Confirm user (admin command for test/dev setup)
aws cognito-idp admin-confirm-sign-up \
  --user-pool-id "$USER_POOL_ID" \
  --username "demo@example.com"

# 3. Authenticate and extract ID token (contains 'sub' and 'aud')
ID_TOKEN=$(aws cognito-idp initiate-auth \
  --client-id "$CLIENT_ID" \
  --auth-flow USER_PASSWORD_AUTH \
  --auth-parameters USERNAME="demo@example.com",PASSWORD="StrongPass#2026!" \
  --query "AuthenticationResult.IdToken" \
  --output text)
```

---

## 5. GitHub Actions CI/CD via AWS OIDC (No Long-Lived Access Keys)

The repository includes two workflows:
- `.github/workflows/ci.yml` — runs on every push/PR to `main`: `ruff`, `pytest`, `bandit`, `pip-audit`, `cfn-lint`, `sam validate --lint`, and `sam build`.
- `.github/workflows/deploy.yml` — manual `workflow_dispatch` selecting `dev`, `staging`, or `prod`, running all pre-deploy checks before assuming an AWS IAM role via OIDC.

### Step A: Create the GitHub OIDC Provider in AWS IAM (once per AWS account)

```bash
aws iam create-open-id-connect-provider \
  --url https://token.actions.githubusercontent.com \
  --client-id-list sts.amazonaws.com
```

### Step B: Create the Least-Privilege IAM Role for GitHub Actions

Trust policy (`trust-policy.json`) restricted strictly to `FelixMathew/ServerlessVision`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::<ACCOUNT_ID>:oidc-provider/token.actions.githubusercontent.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "token.actions.githubusercontent.com:aud": "sts.amazonaws.com"
        },
        "StringLike": {
          "token.actions.githubusercontent.com:sub": "repo:FelixMathew/ServerlessVision:*"
        }
      }
    }
  ]
}
```

For production hardening, scope the `prod` deploy role's `sub` condition even more narrowly to `repo:FelixMathew/ServerlessVision:environment:prod`.

Attach permissions needed by SAM/CloudFormation to deploy the resources defined in `template.yaml` (CloudFormation, SAM artifact S3 bucket, IAM role creation scoped to `serverlessvision-*`, Lambda, API Gateway v2, Cognito, S3, SQS, DynamoDB, SNS, CloudWatch Logs/Alarms).

### Step C: Configure GitHub Environments & Variables

In **GitHub Repository Settings → Environments**:
1. Create three environments: `dev`, `staging`, and `prod`.
2. On **`prod`** (and optionally `staging`), enable **Required reviewers** so deployments pause for explicit human approval before touching AWS.
3. Add environment/repository variables (non-secret values under **Variables**, not Secrets):
   - `AWS_DEPLOY_ROLE_ARN` — ARN of the OIDC IAM role for that environment
   - `AWS_REGION` — e.g., `us-east-1`
   - `ALLOWED_ORIGIN` — exact client origin URL (e.g., `https://app.serverlessvision.example.com`)
   - `NOTIFICATION_EMAIL` — optional alert email address

---

## 6. Running Opt-In Live AWS Integration Tests

Integration tests in `tests/integration/test_aws_pipeline.py` are skipped during unit runs and CI. To verify a live deployed dev stack:

```bash
export RUN_AWS_INTEGRATION_TESTS=true
export AWS_REGION=us-east-1
export API_BASE_URL="$API_URL"
export COGNITO_CLIENT_ID="$CLIENT_ID"
export COGNITO_TEST_USERNAME="demo@example.com"
export COGNITO_TEST_PASSWORD="StrongPass#2026!"

pytest -m integration
```

---

## 7. Stack Cleanup

Both S3 buckets and `JobsTable` use `DeletionPolicy: Retain` to protect against accidental data loss. To tear down a dev stack completely:

1. Empty the buckets manually if you want them deleted:
   ```bash
   aws s3 rm "s3://${SOURCE_BUCKET}" --recursive
   aws s3 rm "s3://${PROCESSED_BUCKET}" --recursive
   ```
2. Delete the CloudFormation stack:
   ```bash
   sam delete --stack-name serverlessvision-dev --region us-east-1
   ```
3. Manually delete the retained S3 buckets and DynamoDB table in the AWS Console/CLI if no longer needed.
