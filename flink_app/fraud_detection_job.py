"""
Amazon Managed Service for Apache Flink — Fraud Detection Pipeline

Entry point for the PyFlink DataStream application.  Orchestrates:
  1. Kinesis source ingestion
  2. Stateful windowed fraud-rule operators
  3. Asynchronous DynamoDB enrichment
  4. Asynchronous SageMaker ML inference
  5. Kinesis sink for fraud alerts and enriched events
"""

from __future__ import annotations

import json
import logging
import os
import sys

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kinesis import (
    FlinkKinesisConsumer,
    FlinkKinesisProducer,
    KinesisDeserializationSchema,
    KinesisPartitioner,
    KinesisSerializationSchema,
)
from pyflink.datastream.functions import MapFunction, ProcessFunction

from feature_engineering import (
    AmountThresholdFilter,
    VelocityWindowFunction,
    LocationAnomalyWindowFunction,
    DuplicateDetectionWindowFunction,
    MergeRuleSignals,
)
from dynamodb_enrichment import AsyncDynamoDBEnrichmentFunction
from sagemaker_inference import AsyncSageMakerInferenceFunction

log = logging.getLogger(__name__)


def get_app_property(key: str, default: str = "") -> str:
    """Read runtime property from the Managed Flink application property group."""
    # Amazon Managed Service for Apache Flink injects properties at
    # /etc/flink/application_properties.json when deployed
    props_file = "/etc/flink/application_properties.json"
    try:
        with open(props_file) as f:
            groups = json.load(f)
        for group in groups:
            if group.get("PropertyGroupId") == "FlinkApplicationProperties":
                return group.get("PropertyMap", {}).get(key, default)
    except FileNotFoundError:
        pass
    # Fallback to environment variables for local testing
    return os.environ.get(key, default)


# ── Runtime configuration ─────────────────────────────────────────────────────
INPUT_STREAM        = get_app_property("InputStreamName",         "fraud-detection-prod-transactions")
FRAUD_ALERT_STREAM  = get_app_property("FraudAlertStreamName",    "fraud-detection-prod-fraud-alerts")
ENRICHED_STREAM     = get_app_property("EnrichedStreamName",      "fraud-detection-prod-enriched-events")
CUSTOMER_TABLE      = get_app_property("CustomerProfileTable",    "fraud-detection-prod-customer-profiles")
HISTORY_TABLE       = get_app_property("TransactionHistoryTable", "fraud-detection-prod-transaction-history")
SAGEMAKER_ENDPOINT  = get_app_property("SageMakerEndpointName",   "fraud-detection-prod-fraud-model")
FRAUD_THRESHOLD     = float(get_app_property("FraudScoreThreshold", "0.85"))
AWS_REGION          = get_app_property("AWSRegion",               "us-east-1")


class TransactionDeserializer(MapFunction):
    """Deserialise raw Kinesis bytes → Python dict with basic validation."""

    def map(self, raw: str) -> dict | None:
        try:
            record = json.loads(raw)
            required = {
                "transaction_id", "user_id", "card_number_hash",
                "amount", "currency", "city", "latitude", "longitude",
                "event_time", "merchant_id", "merchant_category",
            }
            if not required.issubset(record.keys()):
                log.warning("Dropping malformed record — missing fields")
                return None
            record["amount"] = float(record["amount"])
            record["latitude"]  = float(record["latitude"])
            record["longitude"] = float(record["longitude"])
            return record
        except (json.JSONDecodeError, ValueError, KeyError) as exc:
            log.warning("Deserialization error: %s", exc)
            return None


class FraudDecisionRouter(ProcessFunction):
    """
    Emit records to the appropriate sink:
      • fraud_score >= threshold  → fraud alerts stream
      • all enriched records      → enriched events stream (audit / data lake)
    """

    def __init__(self, fraud_threshold: float):
        self.threshold = fraud_threshold

    def process_element(self, record: dict, ctx: ProcessFunction.Context):
        from pyflink.datastream.output_tag import OutputTag
        FRAUD_TAG = OutputTag("fraud-alerts", Types.MAP(Types.STRING(), Types.STRING()))

        score = record.get("ml_fraud_score", 0.0)
        rule_hit = record.get("rule_fraud_signal", False)

        if score >= self.threshold or rule_hit:
            record["decision"] = "FRAUD"
            record["triggered_by"] = "ml_model" if score >= self.threshold else "rule_engine"
            yield record, FRAUD_TAG
        else:
            record["decision"] = "LEGITIMATE"

        yield record  # always emit to enriched stream


def build_kinesis_consumer(stream_name: str, region: str) -> FlinkKinesisConsumer:
    consumer_config = {
        "aws.region": region,
        "flink.stream.initpos": "LATEST",
        "flink.stream.recordpublisher": "EFO",  # Enhanced Fan-Out — dedicated throughput
        "flink.stream.efo.registration": "EAGER",
        "flink.shard.adaptive.read": "true",
        "aws.credentials.provider": "AUTO",
    }
    return FlinkKinesisConsumer(
        stream_name,
        SimpleStringSchema(),
        consumer_config,
    )


def build_kinesis_producer(stream_name: str, region: str) -> FlinkKinesisProducer:
    producer_config = {
        "aws.region": region,
        "aws.credentials.provider": "AUTO",
        "AggregationEnabled": "false",
    }
    producer = FlinkKinesisProducer(
        SimpleStringSchema(),
        producer_config,
    )
    producer.set_default_stream(stream_name)
    producer.set_custom_partitioner(UserIdPartitioner())
    return producer


class UserIdPartitioner(KinesisPartitioner):
    def get_partition_id(self, element: str, _num_partitions: int) -> str:
        try:
            return json.loads(element).get("user_id", "default")[:8]
        except Exception:
            return "default"


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(int(os.environ.get("FLINK_PARALLELISM", "4")))
    # State backend — RocksDB for large keyed state (sliding windows)
    env.set_state_backend(
        env.get_state_backend() or "rocksdb"
    )

    # ── Source ─────────────────────────────────────────────────────────────────
    raw_stream = (
        env
        .add_source(build_kinesis_consumer(INPUT_STREAM, AWS_REGION))
        .uid("kinesis-source")
        .name("Kinesis Transaction Source")
    )

    # ── Parse & validate ───────────────────────────────────────────────────────
    parsed = (
        raw_stream
        .map(TransactionDeserializer())
        .uid("deserializer")
        .name("Transaction Deserializer")
        .filter(lambda r: r is not None)
        .uid("null-filter")
        .name("Null Record Filter")
    )

    # ── Rule 1: Stateless amount thresholding (>$10,000) ──────────────────────
    amount_flagged = (
        parsed
        .map(AmountThresholdFilter(threshold=10_000.0))
        .uid("amount-threshold")
        .name("Amount Threshold Filter")
    )

    # ── Rule 2: Velocity (>3 transactions in 5-minute sliding window) ──────────
    velocity_flagged = (
        amount_flagged
        .key_by(lambda r: r["user_id"])
        .window(...)           # configured inside VelocityWindowFunction
        .process(VelocityWindowFunction(max_count=3, window_minutes=5))
        .uid("velocity-check")
        .name("Velocity Sliding Window")
    )

    # ── Rule 3: Location anomaly (>500 km apart within 1 hour) ────────────────
    location_flagged = (
        velocity_flagged
        .key_by(lambda r: r["user_id"])
        .window(...)
        .process(LocationAnomalyWindowFunction(max_km=500, window_hours=1))
        .uid("location-anomaly")
        .name("Location Anomaly Hopping Window")
    )

    # ── Rule 4: Duplicate detection (same merchant + amount within 10 minutes) ─
    dedup_flagged = (
        location_flagged
        .key_by(lambda r: f"{r['user_id']}:{r['merchant_id']}")
        .window(...)
        .process(DuplicateDetectionWindowFunction(window_minutes=10))
        .uid("duplicate-detection")
        .name("Duplicate Session Window")
    )

    # ── Merge rule signals onto each record ────────────────────────────────────
    rules_merged = (
        dedup_flagged
        .map(MergeRuleSignals())
        .uid("merge-signals")
        .name("Rule Signal Merger")
    )

    # ── Async DynamoDB enrichment ──────────────────────────────────────────────
    enriched = (
        rules_merged
        .async_map(
            AsyncDynamoDBEnrichmentFunction(
                customer_table=CUSTOMER_TABLE,
                history_table=HISTORY_TABLE,
                region=AWS_REGION,
            ),
            timeout=5_000,   # 5 s timeout per async call
            capacity=200,    # max in-flight async requests
        )
        .uid("dynamodb-enrichment")
        .name("DynamoDB Async Enrichment")
    )

    # ── Async SageMaker ML inference ──────────────────────────────────────────
    scored = (
        enriched
        .async_map(
            AsyncSageMakerInferenceFunction(
                endpoint_name=SAGEMAKER_ENDPOINT,
                region=AWS_REGION,
            ),
            timeout=50,     # 50 ms — hard SLA for sub-100ms total pipeline
            capacity=500,
        )
        .uid("sagemaker-inference")
        .name("SageMaker ML Inference")
    )

    # ── Route: fraud alerts vs. enriched audit stream ─────────────────────────
    router = (
        scored
        .process(FraudDecisionRouter(fraud_threshold=FRAUD_THRESHOLD))
        .uid("fraud-router")
        .name("Fraud Decision Router")
    )

    fraud_side = router.get_side_output(
        router.output_tag  # type: ignore[attr-defined]
    )

    # ── Sinks ─────────────────────────────────────────────────────────────────
    (
        router
        .map(lambda r: json.dumps(r, default=str))
        .add_sink(build_kinesis_producer(ENRICHED_STREAM, AWS_REGION))
        .uid("enriched-sink")
        .name("Enriched Events Sink")
    )

    (
        fraud_side
        .map(lambda r: json.dumps(r, default=str))
        .add_sink(build_kinesis_producer(FRAUD_ALERT_STREAM, AWS_REGION))
        .uid("fraud-alert-sink")
        .name("Fraud Alert Sink")
    )

    env.execute("Fraud Detection Pipeline")


if __name__ == "__main__":
    main()
