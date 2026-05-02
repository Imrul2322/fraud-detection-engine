#!/usr/bin/env bash
# ── End-to-end smoke test ─────────────────────────────────────────────────────
# Injects 50 transactions (including 1 guaranteed high-value fraud) and verifies
# that a fraud alert appears in the DynamoDB decisions table within 30 seconds.
set -euo pipefail

AWS_REGION=${1:-us-east-1}
ENVIRONMENT=${2:-prod}
PREFIX="fraud-detection-$ENVIRONMENT"

STREAM_NAME="$PREFIX-transactions"
DECISIONS_TABLE="$PREFIX-fraud-decisions"

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

log "Injecting high-value fraud transaction directly into Kinesis …"
FRAUD_TX=$(python3 -c "
import json, uuid, hashlib
from datetime import datetime, timezone
tx = {
    'transaction_id': str(uuid.uuid4()),
    'user_id': 'user_smoke_test',
    'card_number_hash': hashlib.sha256(b'4111111111111001').hexdigest(),
    'merchant_id': 'merchant_99999',
    'merchant_category': 'online_transfer',
    'amount': 25000.00,
    'currency': 'USD',
    'city': 'new_york',
    'latitude': 40.7128,
    'longitude': -74.0060,
    'event_time': datetime.now(timezone.utc).isoformat(),
    'device_fingerprint': 'smoke-test-device',
    'ip_address': '203.0.113.42',
    'is_fraud_label': True,
    'fraud_scenario': 'high_value_threshold'
}
print(json.dumps(tx))
")

TX_ID=$(echo "$FRAUD_TX" | python3 -c "import sys,json; print(json.load(sys.stdin)['transaction_id'])")

aws kinesis put-record \
  --stream-name "$STREAM_NAME" \
  --data "$(echo "$FRAUD_TX" | base64)" \
  --partition-key "smoke_test" \
  --region "$AWS_REGION" \
  > /dev/null

log "Transaction $TX_ID injected.  Waiting up to 30 s for fraud decision …"

for i in $(seq 1 30); do
  RESULT=$(aws dynamodb get-item \
    --table-name "$DECISIONS_TABLE" \
    --key "{\"transaction_id\": {\"S\": \"$TX_ID\"}}" \
    --region "$AWS_REGION" \
    --query "Item.decision.S" \
    --output text 2>/dev/null || echo "")

  if [[ "$RESULT" == "FRAUD" ]]; then
    log "SUCCESS — Fraud decision written to DynamoDB in ${i}s"
    exit 0
  fi
  sleep 1
done

log "TIMEOUT — No fraud decision found for $TX_ID after 30 s."
log "Check Flink application logs:"
log "  aws logs tail /aws/kinesis-analytics/$PREFIX-flink --region $AWS_REGION"
exit 1
