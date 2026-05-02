"""
Stateful Flink window functions implementing the four fraud rule topologies.

Each function operates within a keyed window and annotates the incoming record
with a boolean signal rather than filtering it out, so downstream stages retain
full context for the ML model.
"""

from __future__ import annotations

import logging
import math
from collections import defaultdict
from datetime import datetime, timezone
from typing import Iterator

from pyflink.common import Time, Types
from pyflink.datastream.functions import (
    MapFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.window import (
    SlidingEventTimeWindows,
    SessionEventTimeWindows,
    TumblingEventTimeWindows,
)

log = logging.getLogger(__name__)


# ── Utility ───────────────────────────────────────────────────────────────────

def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def parse_event_time(ts: str) -> float:
    """Return POSIX timestamp from ISO-8601 string."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


# ── Rule 1: Stateless amount threshold ───────────────────────────────────────

class AmountThresholdFilter(MapFunction):
    """
    Marks any single transaction exceeding `threshold` USD as suspicious.
    Stateless — no windowing required; applied directly to the raw stream.
    """

    def __init__(self, threshold: float = 10_000.0):
        self.threshold = threshold

    def map(self, record: dict) -> dict:
        record["rule_high_amount"] = record.get("amount", 0.0) > self.threshold
        return record


# ── Rule 2: Velocity check — sliding window ───────────────────────────────────

class VelocityWindowFunction(ProcessWindowFunction):
    """
    5-minute sliding window keyed by user_id.
    Flags the window if more than `max_count` transactions appear.

    Window strategy (configured in the job graph):
        SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1))
    """

    def __init__(self, max_count: int = 3, window_minutes: int = 5):
        self.max_count       = max_count
        self.window_minutes  = window_minutes

    def process(
        self,
        key: str,
        context: ProcessWindowFunction.Context,
        elements: Iterator[dict],
    ) -> Iterator[dict]:
        records = list(elements)
        tx_count = len(records)
        velocity_flag = tx_count > self.max_count

        for record in records:
            record["rule_velocity"] = velocity_flag
            record["velocity_window_count"] = tx_count
            record["velocity_window_minutes"] = self.window_minutes
            yield record


# ── Rule 3: Location anomaly — hopping window ────────────────────────────────

class LocationAnomalyWindowFunction(ProcessWindowFunction):
    """
    1-hour hopping window keyed by user_id (hop = 15 minutes).
    Calculates the maximum pairwise geographic distance between consecutive
    transactions.  Flags the record if distance > max_km.

    Window strategy:
        SlidingEventTimeWindows.of(Time.hours(1), Time.minutes(15))
    """

    def __init__(self, max_km: float = 500.0, window_hours: int = 1):
        self.max_km       = max_km
        self.window_hours = window_hours

    def process(
        self,
        key: str,
        context: ProcessWindowFunction.Context,
        elements: Iterator[dict],
    ) -> Iterator[dict]:
        records = sorted(
            elements,
            key=lambda r: parse_event_time(r["event_time"]),
        )

        max_distance_km = 0.0
        anomaly_flag    = False

        for i in range(1, len(records)):
            prev = records[i - 1]
            curr = records[i]
            dist = haversine_km(
                prev["latitude"],  prev["longitude"],
                curr["latitude"],  curr["longitude"],
            )
            if dist > max_distance_km:
                max_distance_km = dist
            if dist > self.max_km:
                anomaly_flag = True

        for record in records:
            record["rule_location_anomaly"]  = anomaly_flag
            record["max_location_delta_km"]  = round(max_distance_km, 2)
            record["location_window_hours"]  = self.window_hours
            yield record


# ── Rule 4: Duplicate detection — session window ──────────────────────────────

class DuplicateDetectionWindowFunction(ProcessWindowFunction):
    """
    10-minute session window keyed by (user_id, merchant_id).
    Flags if an identical (merchant_id, amount) pair appears more than once.

    Window strategy:
        SessionEventTimeWindows.with_gap(Time.minutes(10))
    """

    def __init__(self, window_minutes: int = 10):
        self.window_minutes = window_minutes

    def process(
        self,
        key: str,
        context: ProcessWindowFunction.Context,
        elements: Iterator[dict],
    ) -> Iterator[dict]:
        records = list(elements)

        # Count (merchant_id, amount) pairs
        seen: dict[tuple, int] = defaultdict(int)
        for r in records:
            fingerprint = (r.get("merchant_id"), r.get("amount"))
            seen[fingerprint] += 1

        for record in records:
            fingerprint = (record.get("merchant_id"), record.get("amount"))
            record["rule_duplicate"] = seen[fingerprint] > 1
            record["duplicate_count"] = seen[fingerprint]
            yield record


# ── Signal merger ─────────────────────────────────────────────────────────────

class MergeRuleSignals(MapFunction):
    """
    Combines the four boolean rule signals into a single composite flag and
    a human-readable list of triggered rules — used later by the ML feature
    vector and the fraud decision router.
    """

    RULE_KEYS = [
        "rule_high_amount",
        "rule_velocity",
        "rule_location_anomaly",
        "rule_duplicate",
    ]

    def map(self, record: dict) -> dict:
        triggered = [k for k in self.RULE_KEYS if record.get(k, False)]
        record["rule_fraud_signal"]     = bool(triggered)
        record["triggered_rules"]       = triggered
        record["triggered_rule_count"]  = len(triggered)
        return record


# ── Feature vector builder (for SageMaker payload) ───────────────────────────

def build_feature_vector(record: dict) -> list[float]:
    """
    Assembles the numeric feature vector consumed by SageMaker.
    Order must match the column order used during model training.
    """
    profile = record.get("customer_profile", {})
    history = record.get("transaction_history", {})

    return [
        float(record.get("amount", 0.0)),
        float(record.get("rule_high_amount", False)),
        float(record.get("rule_velocity", False)),
        float(record.get("rule_location_anomaly", False)),
        float(record.get("rule_duplicate", False)),
        float(record.get("triggered_rule_count", 0)),
        float(record.get("velocity_window_count", 0)),
        float(record.get("max_location_delta_km", 0.0)),
        float(record.get("duplicate_count", 0)),
        # Historical profile features
        float(profile.get("avg_transaction_amount", 0.0)),
        float(profile.get("std_transaction_amount", 0.0)),
        float(profile.get("risk_score_baseline", 0.0)),
        float(profile.get("transaction_count_30d", 0)),
        float(profile.get("unique_merchants_30d", 0)),
        float(profile.get("international_tx_ratio", 0.0)),
        # Recent history aggregations
        float(history.get("tx_count_1h", 0)),
        float(history.get("tx_count_24h", 0)),
        float(history.get("amount_sum_1h", 0.0)),
        float(history.get("amount_sum_24h", 0.0)),
        float(history.get("unique_cities_7d", 0)),
    ]
