#!/usr/bin/env bash
# ── Full deployment script ────────────────────────────────────────────────────
# Usage: ./scripts/deploy.sh <environment> <aws_region> <alert_email>
# Example: ./scripts/deploy.sh prod us-east-1 analyst@company.com
set -euo pipefail

ENVIRONMENT=${1:-prod}
AWS_REGION=${2:-us-east-1}
ALERT_EMAIL=${3:-}

if [[ -z "$ALERT_EMAIL" ]]; then
  echo "ERROR: alert email is required as the third argument."
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

# ── Step 1: Package the Flink application ────────────────────────────────────
log "Packaging Flink application …"
cd "$PROJECT_ROOT/flink_app"
pip install -r requirements.txt --target ./package --quiet
mkdir -p dist
cd package && zip -r ../dist/fraud_detection_app.zip . --quiet && cd ..
zip -r dist/fraud_detection_app.zip ./*.py --quiet
log "Flink app packaged → flink_app/dist/fraud_detection_app.zip"

# ── Step 2: Package the Lambda function ──────────────────────────────────────
log "Packaging Lambda function …"
cd "$PROJECT_ROOT/lambda_function"
pip install -r requirements.txt --target ./package --quiet
mkdir -p dist
cd package && zip -r ../dist/fraud_response.zip . --quiet && cd ..
zip dist/fraud_response.zip fraud_response.py --quiet
log "Lambda packaged → lambda_function/dist/fraud_response.zip"

# ── Step 3: Apply Terraform ───────────────────────────────────────────────────
log "Initializing Terraform …"
cd "$PROJECT_ROOT/infrastructure/terraform"
terraform init -upgrade

log "Planning Terraform changes …"
terraform plan \
  -var="environment=$ENVIRONMENT" \
  -var="aws_region=$AWS_REGION" \
  -var="alert_email=$ALERT_EMAIL" \
  -out=tfplan

log "Applying Terraform …"
terraform apply tfplan

# ── Step 4: Bootstrap DynamoDB with sample profiles ───────────────────────────
CUSTOMER_TABLE=$(terraform output -raw customer_profiles_table_name)
log "Loading customer profiles into $CUSTOMER_TABLE …"
cd "$PROJECT_ROOT/customer_profile_loader"
python load_profiles.py \
  --table "$CUSTOMER_TABLE" \
  --count 10000 \
  --region "$AWS_REGION"

# ── Step 5: Start the Flink application ───────────────────────────────────────
FLINK_APP=$(terraform -chdir="$PROJECT_ROOT/infrastructure/terraform" output -raw flink_app_name)
log "Starting Flink application $FLINK_APP …"
aws kinesisanalyticsv2 start-application \
  --application-name "$FLINK_APP" \
  --region "$AWS_REGION" \
  --run-configuration '{"ApplicationRestoreConfiguration":{"ApplicationRestoreType":"SKIP_RESTORE_FROM_SNAPSHOT"}}'

log "Deployment complete."
log "Run a smoke test with:"
log "  cd transaction_generator && python generator.py --tps 10 --duration 30"
