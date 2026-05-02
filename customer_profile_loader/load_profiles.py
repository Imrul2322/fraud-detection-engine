"""
Bootstraps DynamoDB with synthetic customer profiles for local development
and integration testing.  In production, the ETL pipeline writes live
profiles from the data warehouse.

Usage:
    python load_profiles.py \
        --table fraud-detection-prod-customer-profiles \
        --count 10000 \
        --region us-east-1
"""

from __future__ import annotations

import argparse
import logging
import random
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

COUNTRIES = ["US", "GB", "CA", "AU", "DE", "FR", "SG", "JP", "BR", "ZA"]


def generate_profile(user_id: str) -> dict:
    avg_amount = round(random.lognormvariate(4.0, 1.0), 2)
    return {
        "user_id":                  user_id,
        "email":                    f"{user_id}@example.com",
        "home_country":             random.choices(COUNTRIES, weights=[40,15,10,8,6,5,4,4,4,4])[0],
        "account_age_days":         random.randint(30, 3650),
        "avg_transaction_amount":   Decimal(str(avg_amount)),
        "std_transaction_amount":   Decimal(str(round(avg_amount * random.uniform(0.2, 1.5), 2))),
        "risk_score_baseline":      Decimal(str(round(random.betavariate(1.5, 10), 4))),
        "transaction_count_30d":    random.randint(1, 150),
        "unique_merchants_30d":     random.randint(1, 50),
        "international_tx_ratio":   Decimal(str(round(random.betavariate(1, 5), 4))),
        "is_high_value_customer":   random.random() < 0.05,
        "preferred_currency":       random.choice(["USD", "EUR", "GBP", "CAD"]),
        "enrolled_fraud_alerts":    random.random() < 0.80,
    }


def batch_write(table, items: list[dict]) -> int:
    """Write items using DynamoDB batch_writer; returns count of items written."""
    written = 0
    with table.batch_writer() as batch:
        for item in items:
            batch.put_item(Item=item)
            written += 1
    return written


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--table",   required=True,         help="DynamoDB table name")
    parser.add_argument("--count",   type=int, default=500, help="Number of profiles to generate")
    parser.add_argument("--region",  default="us-east-1")
    parser.add_argument("--batch-size", type=int, default=25)
    args = parser.parse_args()

    dynamodb = boto3.resource("dynamodb", region_name=args.region)
    table    = dynamodb.Table(args.table)

    log.info("Generating %d customer profiles → %s", args.count, args.table)
    total_written = 0
    batch: list[dict] = []

    for i in range(1, args.count + 1):
        user_id = f"user_{i:06d}"
        batch.append(generate_profile(user_id))

        if len(batch) >= args.batch_size:
            written = batch_write(table, batch)
            total_written += written
            batch = []
            log.info("Written %d / %d profiles …", total_written, args.count)
            time.sleep(0.05)  # avoid DynamoDB write throttling during bootstrap

    if batch:
        total_written += batch_write(table, batch)

    log.info("Done. Total profiles written: %d", total_written)


if __name__ == "__main__":
    main()
