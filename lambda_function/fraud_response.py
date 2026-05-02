"""
AWS Lambda — Fraud Alert Response Handler

Triggered by the fraud-alerts Kinesis stream.  For each confirmed fraudulent
transaction the function:
  1. Writes an immutable audit record to DynamoDB
  2. Publishes a structured alert to SNS (email + potential webhook)
  3. Calls the card management API to lock the compromised instrument
  4. Returns a structured result for the Kinesis event source mapping

Designed for sub-30 ms execution for the mitigation path so the overall
detection-to-response latency remains under 150 ms.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

log = logging.getLogger(__name__)
log.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

# ── AWS clients (initialised outside handler for Lambda container reuse) ───────
_RETRY_CONFIG = Config(retries={"max_attempts": 3, "mode": "adaptive"})

dynamodb = boto3.resource("dynamodb", config=_RETRY_CONFIG)
sns      = boto3.client("sns",       config=_RETRY_CONFIG)

SNS_TOPIC_ARN         = os.environ["SNS_TOPIC_ARN"]
FRAUD_DECISIONS_TABLE = os.environ["FRAUD_DECISIONS_TABLE"]
FRAUD_SCORE_THRESHOLD = float(os.environ.get("FRAUD_SCORE_THRESHOLD", "0.85"))
ENVIRONMENT           = os.environ.get("ENVIRONMENT", "prod")

decisions_table = dynamodb.Table(FRAUD_DECISIONS_TABLE)


# ── Core response functions ────────────────────────────────────────────────────

def write_fraud_decision(record: dict, decision_ts: str) -> None:
    """Persist the fraud decision as an immutable audit record."""
    ttl_seconds = 90 * 24 * 3600  # 90-day retention for compliance
    item = {
        "transaction_id":       record["transaction_id"],
        "decision_timestamp":   decision_ts,
        "user_id":              record.get("user_id", ""),
        "card_number_hash":     record.get("card_number_hash", ""),
        "amount":               str(record.get("amount", 0)),
        "currency":             record.get("currency", ""),
        "city":                 record.get("city", ""),
        "merchant_id":          record.get("merchant_id", ""),
        "merchant_category":    record.get("merchant_category", ""),
        "ml_fraud_score":       str(record.get("ml_fraud_score", 0)),
        "ml_xgboost_score":     str(record.get("ml_xgboost_score", 0)),
        "ml_autoencoder_score": str(record.get("ml_autoencoder_score", 0)),
        "triggered_rules":      json.dumps(record.get("triggered_rules", [])),
        "decision":             record.get("decision", "FRAUD"),
        "triggered_by":         record.get("triggered_by", "unknown"),
        "environment":          ENVIRONMENT,
        "expires_at":           int(time.time()) + ttl_seconds,
    }
    decisions_table.put_item(
        Item=item,
        ConditionExpression="attribute_not_exists(transaction_id)",  # idempotent
    )


def publish_sns_alert(record: dict, decision_ts: str) -> None:
    """Publish a human-readable and machine-parseable fraud alert to SNS."""
    score   = record.get("ml_fraud_score", 0.0)
    amount  = record.get("amount", 0.0)
    rules   = record.get("triggered_rules", [])
    user_id = record.get("user_id", "unknown")
    tx_id   = record.get("transaction_id", "unknown")

    subject = f"[{ENVIRONMENT.upper()}] FRAUD ALERT — ${amount:,.2f} | Score {score:.2%}"

    message_body = {
        "alert_type":       "FRAUD_DETECTED",
        "environment":      ENVIRONMENT,
        "transaction_id":   tx_id,
        "user_id":          user_id,
        "amount":           amount,
        "currency":         record.get("currency", ""),
        "merchant_id":      record.get("merchant_id", ""),
        "merchant_category":record.get("merchant_category", ""),
        "city":             record.get("city", ""),
        "event_time":       record.get("event_time", ""),
        "decision_time":    decision_ts,
        "ml_fraud_score":   score,
        "xgboost_score":    record.get("ml_xgboost_score", 0.0),
        "autoencoder_score":record.get("ml_autoencoder_score", 0.0),
        "triggered_rules":  rules,
        "triggered_by":     record.get("triggered_by", ""),
        "action_taken":     "card_locked",
        "analyst_action_required": score >= 0.95,  # escalate very high-confidence fraud
    }

    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=subject[:100],  # SNS email subject hard limit
        Message=json.dumps(message_body, indent=2, default=str),
        MessageAttributes={
            "fraud_score": {
                "DataType": "Number",
                "StringValue": str(round(score, 4)),
            },
            "environment": {
                "DataType": "String",
                "StringValue": ENVIRONMENT,
            },
        },
    )


def lock_card(card_hash: str, transaction_id: str, user_id: str) -> dict:
    """
    Placeholder for the internal card management API call.
    In production, replace with an HTTPS call to your issuer API:
        POST /v1/cards/{card_id}/lock
    Returns a structured result so the audit record can capture the outcome.
    """
    log.info(
        "Locking card for user_id=%s  card_hash=%s  tx_id=%s",
        user_id, card_hash[:8] + "***", transaction_id,
    )
    # Simulate network call latency
    return {
        "status":         "locked",
        "card_hash":      card_hash,
        "locked_at":      datetime.now(timezone.utc).isoformat(),
        "lock_reference": f"LOCK-{transaction_id[:8].upper()}",
    }


# ── Record processing ─────────────────────────────────────────────────────────

def process_fraud_record(record: dict) -> dict:
    decision_ts = datetime.now(timezone.utc).isoformat()
    tx_id       = record.get("transaction_id", "unknown")

    try:
        write_fraud_decision(record, decision_ts)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            log.warning("Duplicate record skipped: %s", tx_id)
            return {"transaction_id": tx_id, "status": "duplicate_skipped"}
        raise

    lock_result = lock_card(
        card_hash=record.get("card_number_hash", ""),
        transaction_id=tx_id,
        user_id=record.get("user_id", ""),
    )

    publish_sns_alert(record, decision_ts)

    log.warning(
        "FRAUD CONFIRMED  tx_id=%s  score=%.4f  rules=%s  action=%s",
        tx_id,
        record.get("ml_fraud_score", 0),
        record.get("triggered_rules", []),
        lock_result.get("status"),
    )

    return {
        "transaction_id": tx_id,
        "status":         "processed",
        "decision_ts":    decision_ts,
        "lock_status":    lock_result.get("status"),
    }


# ── Lambda handler ─────────────────────────────────────────────────────────────

def handler(event: dict, context: Any) -> dict:
    """
    Kinesis event source mapping delivers batches of up to 100 records.
    The function processes each one and returns a partial-failure response
    so the event source mapping can retry only failed sequence numbers.
    """
    records          = event.get("Records", [])
    batch_item_failures: list[dict] = []
    processed_count  = 0

    for kinesis_record in records:
        sequence_number = kinesis_record["kinesis"]["sequenceNumber"]
        try:
            payload_bytes = base64.b64decode(kinesis_record["kinesis"]["data"])
            fraud_record  = json.loads(payload_bytes)

            # Secondary guard — Flink should only emit above-threshold records,
            # but defend in depth
            if fraud_record.get("ml_fraud_score", 0) < FRAUD_SCORE_THRESHOLD and \
               not fraud_record.get("rule_fraud_signal", False):
                log.debug("Below-threshold record skipped: %s", sequence_number)
                continue

            process_fraud_record(fraud_record)
            processed_count += 1

        except json.JSONDecodeError as exc:
            log.error("Malformed JSON at sequence %s: %s", sequence_number, exc)
            # Do not retry parse failures — move to DLQ via batch failure reporting
            batch_item_failures.append({"itemIdentifier": sequence_number})

        except Exception as exc:
            log.error("Processing error at sequence %s: %s", sequence_number, exc, exc_info=True)
            batch_item_failures.append({"itemIdentifier": sequence_number})

    log.info(
        "Batch complete — processed=%d  failed=%d  total=%d",
        processed_count, len(batch_item_failures), len(records),
    )

    # Returning batchItemFailures tells Lambda to only retry these sequence numbers
    return {"batchItemFailures": batch_item_failures}
