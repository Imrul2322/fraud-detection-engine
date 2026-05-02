"""
Generates a labelled training dataset by running the transaction generator
in memory (no Kinesis required) and saving the result as Parquet.

Usage:
    python scripts/generate_training_data.py \
        --rows 500000 \
        --fraud-rate 0.02 \
        --output ./data/transactions.parquet
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).parent.parent / "transaction_generator"))
from generator import TransactionFactory
from feature_engineering import build_feature_vector  # noqa: E402 — path insertion above

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows",       type=int,   default=200_000)
    parser.add_argument("--fraud-rate", type=float, default=0.02)
    parser.add_argument("--output",     default="./data/transactions.parquet")
    parser.add_argument("--batch-size", type=int,   default=1_000)
    args = parser.parse_args()

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    factory = TransactionFactory(fraud_rate=args.fraud_rate)
    records = []
    generated = 0

    log.info("Generating %d transactions (fraud rate=%.1f%%) …", args.rows, args.fraud_rate * 100)

    while generated < args.rows:
        batch_size = min(args.batch_size, args.rows - generated)
        batch = factory.generate_batch(batch_size)

        for tx in batch:
            row = tx.__dict__.copy()
            # Simulate enrichment fields that would come from DynamoDB
            row["avg_transaction_amount"]  = 150.0
            row["std_transaction_amount"]  = 80.0
            row["risk_score_baseline"]     = 0.05
            row["transaction_count_30d"]   = 45
            row["unique_merchants_30d"]    = 20
            row["international_tx_ratio"]  = 0.10
            row["tx_count_1h"]             = 2
            row["tx_count_24h"]            = 8
            row["amount_sum_1h"]           = row["amount"] * 2
            row["amount_sum_24h"]          = row["amount"] * 8
            row["unique_cities_7d"]        = 1
            # Rule signals (set to False for base training set; fraud scenarios override)
            row["rule_high_amount"]        = row["amount"] > 10_000
            row["rule_velocity"]           = False
            row["rule_location_anomaly"]   = False
            row["rule_duplicate"]          = False
            row["triggered_rule_count"]    = int(row["rule_high_amount"])
            row["velocity_window_count"]   = 1
            row["max_location_delta_km"]   = 0.0
            row["duplicate_count"]         = 1
            records.append(row)

        generated += len(batch)
        if generated % 50_000 == 0:
            log.info("  %d / %d generated …", generated, args.rows)

    df = pd.DataFrame(records)
    fraud_count = df["is_fraud_label"].sum()
    log.info("Dataset shape: %s  Fraud records: %d (%.2f%%)",
             df.shape, fraud_count, fraud_count / len(df) * 100)

    df.to_parquet(output_path, index=False, compression="snappy")
    log.info("Saved to %s", output_path)


if __name__ == "__main__":
    main()
