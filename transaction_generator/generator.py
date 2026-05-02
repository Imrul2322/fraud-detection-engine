"""
High-throughput transaction generator that publishes synthetic payment events
to Amazon Kinesis Data Streams.  Simulates both legitimate and adversarial
traffic patterns so the downstream Flink pipeline can be exercised end-to-end.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Optional

import boto3
from botocore.config import Config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
)
log = logging.getLogger(__name__)

# ── Constants ──────────────────────────────────────────────────────────────────

STREAM_NAME = os.environ.get("KINESIS_STREAM_NAME", "fraud-detection-prod-transactions")
AWS_REGION   = os.environ.get("AWS_REGION", "us-east-1")
TARGET_TPS   = int(os.environ.get("TARGET_TPS", "500"))    # transactions per second
THREAD_COUNT = int(os.environ.get("THREAD_COUNT", "8"))
FRAUD_RATE   = float(os.environ.get("FRAUD_RATE", "0.02")) # 2 % fraudulent

CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD", "JPY", "CHF"]
MERCHANT_CATEGORIES = [
    "grocery", "electronics", "travel", "dining", "fuel",
    "subscription", "healthcare", "retail", "atm", "online_transfer",
]

# Approximate [lat, lon] for major cities used in location anomaly simulation
CITY_COORDS = {
    "new_york":     (40.7128, -74.0060),
    "london":       (51.5074, -0.1278),
    "tokyo":        (35.6762, 139.6503),
    "sydney":      (-33.8688, 151.2093),
    "dubai":        (25.2048, 55.2708),
    "singapore":    (1.3521, 103.8198),
    "paris":        (48.8566, 2.3522),
    "toronto":      (43.6532, -79.3832),
    "sao_paulo":   (-23.5505, -46.6333),
    "johannesburg":(-26.2041, 28.0473),
}
CITIES = list(CITY_COORDS.keys())


@dataclass
class Transaction:
    transaction_id:   str
    user_id:          str
    card_number_hash: str          # SHA-256 of PAN — never store raw PAN
    merchant_id:      str
    merchant_category: str
    amount:           float
    currency:         str
    city:             str
    latitude:         float
    longitude:        float
    event_time:       str          # ISO-8601 UTC
    device_fingerprint: str
    ip_address:       str
    is_fraud_label:   bool         # Ground-truth label for training/evaluation
    fraud_scenario:   Optional[str] = None
    metadata:         dict = field(default_factory=dict)

    def to_kinesis_record(self) -> dict:
        payload = json.dumps(asdict(self), default=str).encode("utf-8")
        return {
            "Data": payload,
            # Partition by hashed user_id to co-locate a user's events on one shard
            "PartitionKey": self.card_number_hash[:8],
        }


class TransactionFactory:
    """Generates realistic transactions with controllable fraud injection."""

    def __init__(self, fraud_rate: float = FRAUD_RATE):
        self.fraud_rate = fraud_rate
        self._user_pool = [f"user_{i:06d}" for i in range(1, 10_001)]
        self._merchant_pool = [f"merchant_{i:05d}" for i in range(1, 2_001)]
        # Track last city per user for location anomaly generation
        self._last_city: dict[str, str] = {}

    def _hash_card(self, card_suffix: str) -> str:
        return hashlib.sha256(f"4111111111111{card_suffix}".encode()).hexdigest()

    def _random_ip(self) -> str:
        return ".".join(str(random.randint(1, 254)) for _ in range(4))

    def _haversine_km(self, city_a: str, city_b: str) -> float:
        lat1, lon1 = CITY_COORDS[city_a]
        lat2, lon2 = CITY_COORDS[city_b]
        R = 6371.0
        dlat = math.radians(lat2 - lat1)
        dlon = math.radians(lon2 - lon1)
        a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2) ** 2
        return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    def _normal_transaction(self, user_id: str) -> Transaction:
        city = self._last_city.get(user_id) or random.choice(CITIES)
        self._last_city[user_id] = city
        lat, lon = CITY_COORDS[city]
        lat += random.gauss(0, 0.05)
        lon += random.gauss(0, 0.05)

        return Transaction(
            transaction_id=str(uuid.uuid4()),
            user_id=user_id,
            card_number_hash=self._hash_card(user_id[-4:]),
            merchant_id=random.choice(self._merchant_pool),
            merchant_category=random.choice(MERCHANT_CATEGORIES),
            amount=round(random.lognormvariate(3.5, 1.2), 2),  # realistic spend distribution
            currency=random.choices(CURRENCIES, weights=[60, 15, 10, 5, 4, 4, 2])[0],
            city=city,
            latitude=round(lat, 6),
            longitude=round(lon, 6),
            event_time=datetime.now(timezone.utc).isoformat(),
            device_fingerprint=hashlib.md5(f"{user_id}-device".encode()).hexdigest(),
            ip_address=self._random_ip(),
            is_fraud_label=False,
        )

    def _velocity_fraud(self, user_id: str) -> list[Transaction]:
        """Simulate card-testing: rapid-fire small transactions."""
        base = self._normal_transaction(user_id)
        transactions = []
        for i in range(random.randint(4, 8)):
            t = Transaction(
                **{**asdict(base),
                   "transaction_id": str(uuid.uuid4()),
                   "amount": round(random.uniform(0.01, 1.99), 2),
                   "event_time": datetime.now(timezone.utc).isoformat(),
                   "is_fraud_label": True,
                   "fraud_scenario": "velocity_card_testing",
                })
            transactions.append(t)
            time.sleep(0.05)  # 50 ms apart — sub-5-minute window
        return transactions

    def _location_anomaly_fraud(self, user_id: str) -> Transaction:
        """Simulate geographically impossible transaction."""
        last = self._last_city.get(user_id, "new_york")
        # Pick a city > 500 km away
        candidates = [c for c in CITIES
                      if c != last and self._haversine_km(last, c) > 500]
        remote_city = random.choice(candidates or CITIES)
        lat, lon = CITY_COORDS[remote_city]
        base = self._normal_transaction(user_id)
        self._last_city[user_id] = remote_city

        return Transaction(
            **{**asdict(base),
               "transaction_id": str(uuid.uuid4()),
               "city": remote_city,
               "latitude": round(lat, 6),
               "longitude": round(lon, 6),
               "is_fraud_label": True,
               "fraud_scenario": "location_anomaly",
            })

    def _high_value_fraud(self, user_id: str) -> Transaction:
        base = self._normal_transaction(user_id)
        return Transaction(
            **{**asdict(base),
               "transaction_id": str(uuid.uuid4()),
               "amount": round(random.uniform(10_001, 50_000), 2),
               "merchant_category": "online_transfer",
               "is_fraud_label": True,
               "fraud_scenario": "high_value_threshold",
            })

    def _duplicate_fraud(self, user_id: str) -> list[Transaction]:
        base = self._normal_transaction(user_id)
        # Same merchant + exact amount within seconds
        dup = Transaction(
            **{**asdict(base),
               "transaction_id": str(uuid.uuid4()),
               "event_time": datetime.now(timezone.utc).isoformat(),
               "is_fraud_label": True,
               "fraud_scenario": "duplicate_transaction",
            })
        return [base, dup]

    def generate_batch(self, size: int = 100) -> list[Transaction]:
        transactions: list[Transaction] = []
        while len(transactions) < size:
            user_id = random.choice(self._user_pool)
            if random.random() < self.fraud_rate:
                scenario = random.choice(["velocity", "location", "high_value", "duplicate"])
                if scenario == "velocity":
                    transactions.extend(self._velocity_fraud(user_id))
                elif scenario == "location":
                    transactions.append(self._location_anomaly_fraud(user_id))
                elif scenario == "high_value":
                    transactions.append(self._high_value_fraud(user_id))
                else:
                    transactions.extend(self._duplicate_fraud(user_id))
            else:
                transactions.append(self._normal_transaction(user_id))
        return transactions[:size]


class KinesisPublisher:
    """Batches records and publishes them to Kinesis using put_records."""

    MAX_RECORDS_PER_CALL = 500   # Kinesis API hard limit
    MAX_BYTES_PER_CALL   = 5 * 1024 * 1024  # 5 MB

    def __init__(self, stream_name: str, region: str):
        self.stream_name = stream_name
        self.client = boto3.client(
            "kinesis",
            region_name=region,
            config=Config(
                retries={"max_attempts": 5, "mode": "adaptive"},
                max_pool_connections=THREAD_COUNT * 2,
            ),
        )
        self._total_sent     = 0
        self._total_failed   = 0
        self._total_retried  = 0

    def _put_with_retry(self, records: list[dict], attempt: int = 0) -> None:
        if not records:
            return
        response = self.client.put_records(
            StreamName=self.stream_name,
            Records=records,
        )
        failed = response.get("FailedRecordCount", 0)
        if failed > 0:
            self._total_retried += failed
            retry_records = [
                records[i] for i, r in enumerate(response["Records"])
                if "ErrorCode" in r
            ]
            if attempt < 3:
                time.sleep(0.1 * (2 ** attempt))  # exponential backoff
                self._put_with_retry(retry_records, attempt + 1)
            else:
                self._total_failed += len(retry_records)
                log.error("Permanently dropped %d records after 3 retries", len(retry_records))
        self._total_sent += len(records) - failed

    def publish(self, transactions: list[Transaction]) -> None:
        records = [t.to_kinesis_record() for t in transactions]
        # Chunk into Kinesis-legal batches
        for i in range(0, len(records), self.MAX_RECORDS_PER_CALL):
            chunk = records[i: i + self.MAX_RECORDS_PER_CALL]
            self._put_with_retry(chunk)

    @property
    def stats(self) -> dict:
        return {
            "total_sent":    self._total_sent,
            "total_failed":  self._total_failed,
            "total_retried": self._total_retried,
        }


def run_generator(
    target_tps: int,
    duration_seconds: int,
    stream_name: str,
    region: str,
    fraud_rate: float,
    thread_count: int,
) -> None:
    factory   = TransactionFactory(fraud_rate=fraud_rate)
    publisher = KinesisPublisher(stream_name=stream_name, region=region)

    batch_size      = max(1, target_tps // thread_count)
    sleep_per_batch = 1.0 / (target_tps / batch_size)
    end_time        = time.monotonic() + duration_seconds

    log.info(
        "Starting generator — target=%d TPS  threads=%d  fraud_rate=%.1f%%  duration=%ds",
        target_tps, thread_count, fraud_rate * 100, duration_seconds,
    )

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = []
        while time.monotonic() < end_time:
            batch = factory.generate_batch(batch_size)
            futures.append(pool.submit(publisher.publish, batch))
            time.sleep(sleep_per_batch)

        for f in as_completed(futures):
            exc = f.exception()
            if exc:
                log.error("Publisher thread error: %s", exc)

    log.info("Generator finished.  Stats: %s", publisher.stats)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Synthetic transaction generator")
    parser.add_argument("--tps",       type=int,   default=TARGET_TPS,   help="Target transactions per second")
    parser.add_argument("--duration",  type=int,   default=300,          help="Run duration in seconds")
    parser.add_argument("--stream",    type=str,   default=STREAM_NAME,  help="Kinesis stream name")
    parser.add_argument("--region",    type=str,   default=AWS_REGION,   help="AWS region")
    parser.add_argument("--fraud-rate",type=float, default=FRAUD_RATE,   help="Fraction of fraudulent transactions (0–1)")
    parser.add_argument("--threads",   type=int,   default=THREAD_COUNT, help="Publisher thread count")
    args = parser.parse_args()

    run_generator(
        target_tps=args.tps,
        duration_seconds=args.duration,
        stream_name=args.stream,
        region=args.region,
        fraud_rate=args.fraud_rate,
        thread_count=args.threads,
    )
