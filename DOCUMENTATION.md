# Real-Time Financial Fraud Detection Engine
## Full Technical Documentation

**Version:** 1.0  
**Platform:** Amazon Web Services (AWS)  
**Core Technologies:** Apache Flink 1.18 · XGBoost · TensorFlow Autoencoder · Python 3.11  
**Performance Target:** Sub-100 ms end-to-end detection latency at 500+ TPS

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [System Architecture](#2-system-architecture)
3. [Technology Stack](#3-technology-stack)
4. [Data Flow & Message Schemas](#4-data-flow--message-schemas)
5. [Component Reference](#5-component-reference)
   - 5.1 [Transaction Generator](#51-transaction-generator)
   - 5.2 [Amazon Kinesis Streams](#52-amazon-kinesis-streams)
   - 5.3 [Apache Flink Pipeline](#53-apache-flink-pipeline)
   - 5.4 [DynamoDB Enrichment Layer](#54-dynamodb-enrichment-layer)
   - 5.5 [SageMaker Inference Engine](#55-sagemaker-inference-engine)
   - 5.6 [Lambda Response Function](#56-lambda-response-function)
   - 5.7 [SNS Alerting](#57-sns-alerting)
6. [Machine Learning Model](#6-machine-learning-model)
7. [Infrastructure & Terraform](#7-infrastructure--terraform)
8. [Security Model](#8-security-model)
9. [Configuration Reference](#9-configuration-reference)
10. [Deployment Guide](#10-deployment-guide)
11. [Monitoring & Observability](#11-monitoring--observability)
12. [Performance & Scaling](#12-performance--scaling)
13. [Cost Analysis](#13-cost-analysis)
14. [Troubleshooting Guide](#14-troubleshooting-guide)
15. [Extending the System](#15-extending-the-system)

---

## 1. Executive Summary

### The Problem

Financial institutions process millions of payment transactions daily. Traditional fraud detection systems operate in **batch mode** — a transaction completes, gets stored, and a review job runs hours later. By then, the damage is done: accounts are drained, chargebacks are filed, brand reputation suffers.

Rule-based systems accumulate thousands of static rules that fraudsters learn to bypass. They generate excessive false positives that block legitimate customers. They cannot adapt to new fraud patterns without manual engineering effort.

### The Solution

This project is a **real-time streaming fraud detection engine** that processes each transaction as it occurs and makes a fraud decision in under **100 milliseconds** — fast enough to intercept the transaction before it settles.

The system combines two complementary detection strategies:

| Strategy | Approach | Catches |
|---|---|---|
| **Rule Engine** | 4 stateful Flink window checks | Known fraud topologies (velocity, location, duplicates, high-value) |
| **ML Ensemble** | XGBoost + Autoencoder | Both pattern-matched fraud and novel, unseen attack tactics |

### Business Value

- **Revenue Protection** — Fraud is intercepted before clearing, not discovered after
- **False Positive Minimisation** — ML scoring reduces over-blocking of legitimate customers
- **Operational Efficiency** — Fully automated response; analysts receive high-confidence alerts only
- **Compliance Ready** — Immutable 90-day audit trail in DynamoDB with PITR and encryption
- **Elastic Scale** — Handles flash traffic spikes with zero manual capacity planning

---

## 2. System Architecture

### High-Level Pipeline

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                            INGESTION LAYER                                   │
│                                                                              │
│  Payment App / API   ──►  Kinesis: *-transactions                            │
│  Transaction Generator    [ON_DEMAND · KMS · EFO · 24h retention]           │
└─────────────────────────────────┬────────────────────────────────────────────┘
                                  │  JSON events, partitioned by card hash
                                  ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                 STATEFUL STREAM PROCESSING  (Amazon Managed Flink 1.18)      │
│                                                                              │
│  ┌─────────────────┐                                                         │
│  │  Deserialize &  │  Validates 11 required fields; casts numeric types      │
│  │  Validate       │                                                         │
│  └────────┬────────┘                                                         │
│           │                                                                  │
│  ┌────────▼────────────────────────────────────────────────────────┐         │
│  │  FRAUD RULE ENGINE  (feature_engineering.py)                    │         │
│  │                                                                 │         │
│  │  Rule 1: AmountThresholdFilter    amount > $10,000  (stateless) │         │
│  │  Rule 2: VelocityWindowFunction   >3 txns / 5 min  (sliding)   │         │
│  │  Rule 3: LocationAnomalyWindow    >500 km / 1 hour (hopping)   │         │
│  │  Rule 4: DuplicateDetection       same merchant+amt (session)   │         │
│  │                                                                 │         │
│  │  MergeRuleSignals → rule_fraud_signal + triggered_rules[]      │         │
│  └────────────────────────────┬────────────────────────────────────┘         │
│                               │  Annotated records (no drops)                │
│  ┌────────────────────────────▼────────────────────────────────────┐         │
│  │  ASYNC DYNAMODB ENRICHMENT  (dynamodb_enrichment.py)            │         │
│  │  aiobotocore · timeout=5s · capacity=200 concurrent requests    │         │
│  │                                                                 │         │
│  │  Parallel fetch:                                                │         │
│  │    ├─ customer_profiles table  → 9 profile features            │         │
│  │    └─ transaction_history GSI  → 5 velocity/amount aggregates  │         │
│  └────────────────────────────┬────────────────────────────────────┘         │
│                               │  Enriched records                            │
│  ┌────────────────────────────▼────────────────────────────────────┐         │
│  │  ASYNC SAGEMAKER INFERENCE  (sagemaker_inference.py)            │         │
│  │  aiobotocore · timeout=50ms · capacity=500 concurrent requests  │         │
│  │                                                                 │         │
│  │  20-feature vector  →  Serial Pipeline Endpoint                │         │
│  │    Container 1: XGBoost  (supervised)   → xgboost_score        │         │
│  │    Container 2: Autoencoder (anomaly)   → autoencoder_score    │         │
│  │                                                                 │         │
│  │  ml_fraud_score = 0.65×XGB + 0.35×AE                          │         │
│  └────────────────────────────┬────────────────────────────────────┘         │
│                               │                                              │
│  ┌────────────────────────────▼────────────────────────────────────┐         │
│  │  FRAUD DECISION ROUTER  (FraudDecisionRouter)                   │         │
│  │                                                                 │         │
│  │  score ≥ 0.85 OR rule_fraud_signal == true                     │         │
│  │     → decision=FRAUD  → OutputTag("fraud-alerts")              │         │
│  │  otherwise                                                      │         │
│  │     → decision=LEGITIMATE                                       │         │
│  │                                                                 │         │
│  │  ALL records → Kinesis: *-enriched-events (audit / data lake)  │         │
│  │  FRAUD only  → Kinesis: *-fraud-alerts                         │         │
│  └─────────────────────────────────────────────────────────────────┘         │
└──────────────────────────────────────────────────────────────────────────────┘
           │ fraud-alerts stream                  │ enriched-events stream
           ▼                                      ▼
┌──────────────────────────┐          ┌───────────────────────────┐
│   AWS Lambda             │          │  S3 Data Lake             │
│   fraud_response.py      │          │  (via Kinesis Firehose)   │
│                          │          │  72h retention            │
│  ① Write audit record   │          └───────────────────────────┘
│    DynamoDB (90d TTL)    │
│  ② Lock compromised card │
│    [issuer API call]     │
│  ③ Publish SNS alert    │
│    → Fraud Analyst email │
│                          │
│  batchItemFailures →     │
│    SQS DLQ (14d)         │
└──────────────────────────┘
```

### Latency Budget

```
T + 0  ms   Transaction enters Kinesis
T + 5  ms   EFO delivers record to Flink task slot
T + 10 ms   Deserialization + 4 rule checks complete
T + 25 ms   DynamoDB async enrichment complete (two parallel calls)
T + 75 ms   SageMaker serial pipeline inference complete
T + 80 ms   Fraud decision routed; record written to fraud-alerts stream
T + 90 ms   Lambda picks up alert; card locked; SNS published
────────────────────────────────────────────────────────
Total: < 100 ms
```

### Component Interaction Map

```
transaction_generator ──PutRecords──► kinesis/transactions
                                             │
                              EFO consumer   │
                                             ▼
                                    flink_app/ (Managed Flink)
                                    ├── feature_engineering.py
                                    ├── dynamodb_enrichment.py ──GetItem──► DynamoDB/customer-profiles
                                    │                          ──Query───► DynamoDB/transaction-history
                                    └── sagemaker_inference.py ──Invoke──► SageMaker/fraud-model
                                             │                              (XGBoost → Autoencoder)
                            ┌────────────────┴────────────────┐
                            ▼                                 ▼
                   kinesis/fraud-alerts            kinesis/enriched-events
                            │
                   ESM trigger
                            ▼
                   lambda_function/fraud_response.py
                            ├── DynamoDB/fraud-decisions  (PutItem)
                            ├── Issuer API                (card lock)
                            └── SNS/fraud-alerts          (Publish)
                                       │
                                       ▼
                              Fraud Analyst Inbox
```

---

## 3. Technology Stack

| Layer | Technology | Version | Purpose |
|-------|-----------|---------|---------|
| Ingestion | Amazon Kinesis Data Streams | — | High-throughput event transport |
| Stream Processing | Amazon Managed Service for Apache Flink | 1.18 | Stateful windowed computation |
| Async I/O | aiobotocore | ≥ 2.12 | Non-blocking AWS SDK calls inside Flink |
| State Backend | RocksDB (via Flink) | — | Persistent keyed state for windows |
| Enrichment DB | Amazon DynamoDB | — | Sub-millisecond customer profile lookups |
| ML Supervised | XGBoost | ≥ 2.0 | Gradient boosted fraud classifier |
| ML Unsupervised | TensorFlow / Keras Autoencoder | ≥ 2.15 | Anomaly detection via reconstruction error |
| ML Serving | Amazon SageMaker | — | Serial pipeline inference endpoint |
| Feature Scaling | scikit-learn RobustScaler | ≥ 1.4 | Handles heavy-tailed amount distribution |
| Response | AWS Lambda | Python 3.12 | Fraud mitigation automation |
| Notification | Amazon SNS | — | Analyst email alerts |
| Dead Letter | Amazon SQS | — | Failed Lambda invocation capture |
| Observability | Amazon CloudWatch | — | Logs, metrics, alarms |
| Tracing | AWS X-Ray | — | Lambda distributed tracing |
| Infrastructure | Terraform | ≥ 1.5 | Infrastructure as code |
| Encryption | AWS KMS | — | CMK per service layer |

---

## 4. Data Flow & Message Schemas

### 4.1 Raw Transaction Record (Kinesis Input)

Every payment event published to the `*-transactions` stream follows this schema.  
All fields are **required** — the Flink deserializer drops any record missing one.

```json
{
  "transaction_id":    "550e8400-e29b-41d4-a716-446655440000",
  "user_id":           "user_004217",
  "card_number_hash":  "a3f5d8...sha256...c91b",
  "merchant_id":       "merchant_00841",
  "merchant_category": "grocery",
  "amount":            142.57,
  "currency":          "USD",
  "city":              "new_york",
  "latitude":          40.7128,
  "longitude":         -74.0060,
  "event_time":        "2026-05-01T14:32:11.482000+00:00",
  "device_fingerprint":"d41d8cd98f00b204e9800998ecf8427e",
  "ip_address":        "203.0.113.42",
  "is_fraud_label":    false,
  "fraud_scenario":    null,
  "metadata":          {}
}
```

> **Security Note:** Raw card PANs are never stored or transmitted.  
> `card_number_hash` is a SHA-256 digest of the full PAN, computed client-side before publishing.

**Partition Key:** First 8 hex characters of `card_number_hash`.  
This co-locates all events for the same card on one shard, enabling per-user stateful windowing in Flink.

### 4.2 Enriched Record (after Flink processing)

After passing through all Flink operators, each record carries the full set of fields shown below before being routed to either sink.

```json
{
  "...all original fields...",

  "rule_high_amount":         false,
  "rule_velocity":            true,
  "rule_location_anomaly":    false,
  "rule_duplicate":           false,
  "rule_fraud_signal":        true,
  "triggered_rules":          ["rule_velocity"],
  "triggered_rule_count":     1,
  "velocity_window_count":    5,
  "velocity_window_minutes":  5,
  "max_location_delta_km":    2.14,
  "location_window_hours":    1,
  "duplicate_count":          1,

  "customer_profile": {
    "avg_transaction_amount":   148.32,
    "std_transaction_amount":   89.11,
    "risk_score_baseline":      0.0312,
    "transaction_count_30d":    47,
    "unique_merchants_30d":     21,
    "international_tx_ratio":   0.08,
    "home_country":             "US",
    "account_age_days":         1240,
    "is_high_value_customer":   false
  },

  "transaction_history": {
    "tx_count_1h":      4,
    "tx_count_24h":     9,
    "amount_sum_1h":    397.42,
    "amount_sum_24h":   1053.88,
    "unique_cities_7d": 1
  },

  "ml_xgboost_score":         0.912,
  "ml_autoencoder_score":     0.743,
  "ml_reconstruction_error":  0.0341,
  "ml_fraud_score":           0.853,

  "decision":     "FRAUD",
  "triggered_by": "ml_model"
}
```

### 4.3 SageMaker Request Payload

The 20-element feature vector sent to the inference endpoint:

```json
{
  "transaction_id": "550e8400-e29b-41d4-a716-446655440000",
  "features": [
    142.57,   // 0  amount
    0.0,      // 1  rule_high_amount
    1.0,      // 2  rule_velocity
    0.0,      // 3  rule_location_anomaly
    0.0,      // 4  rule_duplicate
    1.0,      // 5  triggered_rule_count
    5.0,      // 6  velocity_window_count
    2.14,     // 7  max_location_delta_km
    1.0,      // 8  duplicate_count
    148.32,   // 9  avg_transaction_amount
    89.11,    // 10 std_transaction_amount
    0.0312,   // 11 risk_score_baseline
    47.0,     // 12 transaction_count_30d
    21.0,     // 13 unique_merchants_30d
    0.08,     // 14 international_tx_ratio
    4.0,      // 15 tx_count_1h
    9.0,      // 16 tx_count_24h
    397.42,   // 17 amount_sum_1h
    1053.88,  // 18 amount_sum_24h
    1.0       // 19 unique_cities_7d
  ],
  "rule_signals": {
    "high_amount": false,
    "velocity": true,
    "location_anomaly": false,
    "duplicate": false
  }
}
```

### 4.4 SageMaker Response Payload

```json
{
  "transaction_id":       "550e8400-e29b-41d4-a716-446655440000",
  "xgboost_score":        0.912000,
  "autoencoder_score":    0.743000,
  "reconstruction_error": 0.034100
}
```

### 4.5 SNS Fraud Alert Payload

```json
{
  "alert_type":       "FRAUD_DETECTED",
  "environment":      "prod",
  "transaction_id":   "550e8400-e29b-41d4-a716-446655440000",
  "user_id":          "user_004217",
  "amount":           142.57,
  "currency":         "USD",
  "merchant_id":      "merchant_00841",
  "merchant_category":"grocery",
  "city":             "new_york",
  "event_time":       "2026-05-01T14:32:11.482000+00:00",
  "decision_time":    "2026-05-01T14:32:11.573000+00:00",
  "ml_fraud_score":   0.853,
  "xgboost_score":    0.912,
  "autoencoder_score":0.743,
  "triggered_rules":  ["rule_velocity"],
  "triggered_by":     "ml_model",
  "action_taken":     "card_locked",
  "analyst_action_required": false
}
```

> `analyst_action_required` is `true` when `ml_fraud_score ≥ 0.95`, indicating very high confidence fraud that needs immediate human review.

---

## 5. Component Reference

### 5.1 Transaction Generator

**File:** `transaction_generator/generator.py`  
**Purpose:** Produces synthetic payment events for load testing and pipeline validation. Not deployed in production — replaced by your payment gateway / API Gateway integration.

#### Key Classes

**`Transaction` (dataclass)**  
Represents one payment event. The `.to_kinesis_record()` method serialises it to JSON bytes and wraps it in the Kinesis `{"Data": ..., "PartitionKey": ...}` structure.

**`TransactionFactory`**  
Generates realistic transactions with configurable fraud injection. Pools 10,000 synthetic user IDs and 2,000 merchant IDs. Uses `lognormvariate(3.5, 1.2)` for amount distribution to mirror real-world spending (heavy-tailed, right-skewed).

Fraud injection modes (selected randomly per event at the configured fraud rate):

| Mode | Method | Behaviour |
|------|--------|-----------|
| `velocity_card_testing` | `_velocity_fraud()` | 4–8 micro-transactions ($0.01–$1.99) in rapid succession, 50 ms apart |
| `location_anomaly` | `_location_anomaly_fraud()` | Second transaction placed in a city >500 km from the user's previous city |
| `high_value_threshold` | `_high_value_fraud()` | Single transaction of $10,001–$50,000 in the `online_transfer` category |
| `duplicate_transaction` | `_duplicate_fraud()` | Two transactions with identical `merchant_id` and `amount` within seconds |

**`KinesisPublisher`**  
Thread-safe Kinesis publisher using `put_records` (max 500 records per API call).  
Implements exponential backoff retry (3 attempts, initial delay 100 ms × 2ⁿ) for throttled records. Tracks `total_sent`, `total_failed`, `total_retried` statistics.

#### CLI Arguments

```
--tps         Target transactions per second        (default: 500)
--duration    Run duration in seconds               (default: 300)
--stream      Kinesis stream name                   (default: fraud-detection-prod-transactions)
--region      AWS region                            (default: us-east-1)
--fraud-rate  Fraction of fraudulent events (0–1)   (default: 0.02)
--threads     Publisher thread pool size            (default: 8)
```

#### Environment Variable Overrides

| Variable | Default |
|----------|---------|
| `KINESIS_STREAM_NAME` | `fraud-detection-prod-transactions` |
| `AWS_REGION` | `us-east-1` |
| `TARGET_TPS` | `500` |
| `THREAD_COUNT` | `8` |
| `FRAUD_RATE` | `0.02` |

---

### 5.2 Amazon Kinesis Streams

**File:** `infrastructure/terraform/kinesis.tf`  
Three separate streams serve distinct purposes:

| Stream | Name Pattern | Retention | Consumers | Purpose |
|--------|-------------|-----------|-----------|---------|
| Input | `*-transactions` | 24 hours | Flink (EFO) | Raw payment events from publishers |
| Fraud Alerts | `*-fraud-alerts` | 48 hours | Lambda ESM | Confirmed fraud events for response |
| Enriched Events | `*-enriched-events` | 72 hours | Firehose / analytics | Full audit trail of all scored transactions |

All streams use:
- **ON_DEMAND mode** — capacity scales automatically with no shard management
- **KMS encryption** — dedicated CMK with 30-day deletion window and automatic key rotation
- **Shard-level metrics** — 7 CloudWatch metrics enabled per stream for detailed monitoring

**Enhanced Fan-Out (EFO):** The Flink consumer registers as an EFO consumer, receiving a dedicated 2 MB/s throughput per shard via push-based HTTP/2 delivery. This eliminates polling delays and shard-sharing latency that would occur with standard `GetRecords` consumers.

**CloudWatch Alarms:**
- `IteratorAgeMilliseconds > 60,000 ms` — Flink falling behind; triggers SNS notification
- `WriteProvisionedThroughputExceeded > 0` — write throttling detected (should not occur in ON_DEMAND mode)

---

### 5.3 Apache Flink Pipeline

**Files:** `flink_app/fraud_detection_job.py`, `flink_app/feature_engineering.py`

#### Runtime Configuration

The Flink application reads its configuration from `/etc/flink/application_properties.json`, which Amazon Managed Service for Apache Flink injects at startup from the `FlinkApplicationProperties` property group defined in Terraform. During local development, the same keys fall back to environment variables.

| Property Key | Default Value | Description |
|---|---|---|
| `InputStreamName` | `fraud-detection-prod-transactions` | Kinesis source stream |
| `FraudAlertStreamName` | `fraud-detection-prod-fraud-alerts` | Kinesis fraud output |
| `EnrichedStreamName` | `fraud-detection-prod-enriched-events` | Kinesis audit output |
| `CustomerProfileTable` | `fraud-detection-prod-customer-profiles` | DynamoDB profile table |
| `TransactionHistoryTable` | `fraud-detection-prod-transaction-history` | DynamoDB history table |
| `SageMakerEndpointName` | `fraud-detection-prod-fraud-model` | Inference endpoint name |
| `FraudScoreThreshold` | `0.85` | Minimum score to route to fraud stream |
| `AWSRegion` | `us-east-1` | AWS region |

#### Flink Job Settings

| Setting | Value | Rationale |
|--------|-------|-----------|
| Parallelism | 4 (auto-scaling enabled) | One per KPU; scales with Managed Flink auto-scaling |
| State Backend | RocksDB | Required for large keyed state (5-min windows at 500 TPS) |
| Checkpoint interval | 60,000 ms | Recovery point objective of 60 s |
| Min checkpoint pause | 5,000 ms | Prevents back-to-back checkpoints under load |
| Processing semantics | Exactly-once | Guaranteed via Kinesis EFO + Flink checkpointing |

#### Operator Chain

```
KinesisConsumer (EFO)
    │
    ▼  uid: kinesis-source
TransactionDeserializer (MapFunction)
    │  Validates 11 required fields; casts amount/lat/lon to float
    ▼  uid: deserializer
Null Record Filter
    │  Drops records that failed deserialization
    ▼  uid: null-filter
AmountThresholdFilter (MapFunction)
    │  Stateless; sets rule_high_amount = amount > 10,000
    ▼  uid: amount-threshold
key_by(user_id) → SlidingEventTimeWindows(5m, 1m)
    │
    ▼  uid: velocity-check
VelocityWindowFunction (ProcessWindowFunction)
    │  Sets rule_velocity = count > 3 in window
    ▼
key_by(user_id) → SlidingEventTimeWindows(1h, 15m)
    │
    ▼  uid: location-anomaly
LocationAnomalyWindowFunction (ProcessWindowFunction)
    │  Calculates pairwise Haversine distances; flags if any > 500 km
    ▼
key_by(user_id + merchant_id) → SessionEventTimeWindows(gap=10m)
    │
    ▼  uid: duplicate-detection
DuplicateDetectionWindowFunction (ProcessWindowFunction)
    │  Flags if (merchant_id, amount) tuple appears > 1 time in session
    ▼
MergeRuleSignals (MapFunction)
    │  Combines 4 bool flags → rule_fraud_signal + triggered_rules[]
    ▼  uid: merge-signals
AsyncDynamoDBEnrichmentFunction
    │  Timeout: 5,000 ms | Capacity: 200 in-flight requests
    ▼  uid: dynamodb-enrichment
AsyncSageMakerInferenceFunction
    │  Timeout: 50 ms | Capacity: 500 in-flight requests
    ▼  uid: sagemaker-inference
FraudDecisionRouter (ProcessFunction)
    ├── FRAUD  → OutputTag("fraud-alerts")  → KinesisProducer → *-fraud-alerts
    └── ALL    → main output               → KinesisProducer → *-enriched-events
```

#### Fraud Rule Details

**Rule 1 — Amount Thresholding** (`AmountThresholdFilter`)

Stateless `MapFunction` applied to every record independently. No memory, no window, no state. Sets `rule_high_amount = True` when `amount > 10,000.0`.

**Rule 2 — Velocity Check** (`VelocityWindowFunction`)

Window type: `SlidingEventTimeWindows(size=5 minutes, slide=1 minute)`  
Key: `user_id`

Counts all transactions within the 5-minute sliding window. If the count exceeds `max_count` (default: 3), every record in that window is annotated with `rule_velocity = True`. The window slides every minute, so a burst at T=2:30 will be caught by windows covering T=0→5, T=1→6, T=2→7.

Output fields added:
- `rule_velocity` — bool
- `velocity_window_count` — int (total transactions in window)
- `velocity_window_minutes` — int (always 5)

**Rule 3 — Location Anomaly** (`LocationAnomalyWindowFunction`)

Window type: `SlidingEventTimeWindows(size=1 hour, slide=15 minutes)`  
Key: `user_id`

Sorts all transactions in the window chronologically, then computes the Haversine great-circle distance between each consecutive pair of (latitude, longitude) coordinates. If any adjacent pair is more than `max_km` (default: 500) km apart, the entire window is flagged. The Haversine formula accounts for Earth's curvature, giving accurate distances across the globe.

Output fields added:
- `rule_location_anomaly` — bool
- `max_location_delta_km` — float (largest consecutive distance found)
- `location_window_hours` — int (always 1)

**Rule 4 — Duplicate Detection** (`DuplicateDetectionWindowFunction`)

Window type: `SessionEventTimeWindows(gap=10 minutes)`  
Key: `f"{user_id}:{merchant_id}"`

A session window accumulates all events with no more than a 10-minute gap between consecutive events. Within each session, a fingerprint of `(merchant_id, amount)` is computed for each record. If any fingerprint appears more than once, all records with that fingerprint are flagged.

Output fields added:
- `rule_duplicate` — bool
- `duplicate_count` — int (how many times the fingerprint appeared)

**Signal Merger** (`MergeRuleSignals`)

Iterates over the four rule keys and produces:
- `rule_fraud_signal` — `True` if any of the four rules fired
- `triggered_rules` — list of rule keys that fired (e.g. `["rule_velocity", "rule_duplicate"]`)
- `triggered_rule_count` — integer count

---

### 5.4 DynamoDB Enrichment Layer

**File:** `flink_app/dynamodb_enrichment.py`

#### Tables

**`*-customer-profiles`**

| Attribute | Type | Description |
|-----------|------|-------------|
| `user_id` (PK) | String | Unique user identifier |
| `avg_transaction_amount` | Number | 30-day rolling average spend |
| `std_transaction_amount` | Number | Standard deviation of spend |
| `risk_score_baseline` | Number | Pre-computed baseline risk (0–1) |
| `transaction_count_30d` | Number | Total transactions in last 30 days |
| `unique_merchants_30d` | Number | Distinct merchants used in 30 days |
| `international_tx_ratio` | Number | Fraction of transactions abroad |
| `home_country` | String | User's declared home country |
| `account_age_days` | Number | Days since account opening |
| `is_high_value_customer` | Boolean | Premium customer flag |

GSI `email-index` — supports lookup by email with projected subset of attributes.

**`*-transaction-history`**

| Attribute | Type | Description |
|-----------|------|-------------|
| `user_id` (PK) | String | User identifier |
| `transaction_id` (SK) | String | Unique transaction ID |
| `event_time` | String | ISO-8601 timestamp |
| `amount` | Number | Transaction amount |
| `city` | String | Transaction city |
| `expires_at` | Number | Unix timestamp for TTL-based expiry |

GSI `user-time-index` — hash `user_id`, range `event_time`. Used to query a user's recent transactions sorted by time with a cutoff filter. The Flink enrichment function queries this index with `ScanIndexForward=False` and `Limit=100`.

**`*-fraud-decisions`**

Append-only audit log written exclusively by Lambda. 90-day TTL. See Section 5.6.

#### Async Enrichment Pattern

`AsyncDynamoDBEnrichmentFunction` implements Flink's `AsyncFunction` interface using `aiobotocore` for true non-blocking I/O. For each transaction, two coroutines are launched concurrently via `asyncio.gather`:

1. `_fetch_customer_profile()` — Single `GetItem` call with `ProjectionExpression` to retrieve only 9 required attributes. Uses eventual consistency (`ConsistentRead=False`) for lower latency.

2. `_fetch_transaction_history()` — `Query` on the `user-time-index` GSI with a time-range filter (`event_time >= now - 24h`). Computes derived aggregates in-memory from the returned items:
   - Transactions and amount sums for last 1 hour
   - Transactions and amount sums for last 24 hours
   - Unique cities seen in the window

**Fault tolerance:** If either DynamoDB call fails, the function catches the exception, logs a warning, and emits the un-enriched record (with empty `customer_profile` and `transaction_history` dicts) rather than dropping it. The ML model handles missing features gracefully via zero-fill in `build_feature_vector()`.

**Capacity:** `capacity=200` means up to 200 async enrichment calls can be in-flight simultaneously per Flink task slot. The Flink operator orders results to preserve event-time ordering.

---

### 5.5 SageMaker Inference Engine

**Files:** `ml_model/inference.py`, `infrastructure/terraform/sagemaker.tf`

#### Serial Pipeline Endpoint

The SageMaker endpoint deploys two containers in **Serial** mode. Each request passes through Container 1 (XGBoost) first, then Container 2 (Autoencoder). The output of each container passes as the input to the next.

```
Flink → HTTP POST → Container 1 (XGBoost)
                        │  xgboost_score
                        ▼
                    Container 2 (Autoencoder)
                        │  autoencoder_score + reconstruction_error
                        ▼
                    HTTP Response to Flink
```

The `CONTAINER_MODE` environment variable (`"xgboost"` or `"autoencoder"`) tells each container which model branch of `inference.py` to execute.

#### Inference Handler Functions

`inference.py` implements the SageMaker Python SDK handler protocol:

| Function | Called By | Description |
|----------|-----------|-------------|
| `model_fn(model_dir)` | Container startup (once) | Loads `scaler.pkl`, `model_metadata.json`, and the model artifact |
| `input_fn(body, content_type)` | Per request | Deserialises JSON body; validates `application/json` |
| `predict_fn(data, artifacts)` | Per request | Scales features; runs model; returns score dict |
| `output_fn(prediction, accept)` | Per request | Serialises dict to JSON bytes |

#### XGBoost Prediction Path

```python
features_scaled = scaler.transform(features)
proba = model.predict_proba(features_scaled)[0, 1]
result["xgboost_score"] = round(float(proba), 6)
```

#### Autoencoder Prediction Path

```python
reconstruction = model.predict(features_scaled)
error = mean((features_scaled - reconstruction) ** 2)
ae_score = min(1.0, error / ae_threshold)
result["autoencoder_score"] = round(ae_score, 6)
result["reconstruction_error"] = round(error, 6)
```

The reconstruction error is normalised relative to the `ae_threshold` (calibrated at training time as the p95 error on legitimate transactions). A score of exactly 1.0 means the error equals or exceeds the threshold — the transaction is as anomalous as the most anomalous 5% of normal traffic.

#### Endpoint Infrastructure

| Setting | Value | Notes |
|---------|-------|-------|
| Instance type | `ml.m5.xlarge` | 4 vCPU, 16 GB RAM |
| Initial instances | 2 | Baseline; auto-scales to 10 |
| Deployment strategy | Blue/Green + Linear traffic shift | 25% per step, 5-min intervals |
| Data capture | 10% sampling → S3 | Enables model drift monitoring |
| Auto-scaling trigger | 1,000 invocations per instance per minute | Scale-out cooldown: 60 s |

---

### 5.6 Lambda Response Function

**File:** `lambda_function/fraud_response.py`

#### Trigger Configuration

- **Event source:** Kinesis `*-fraud-alerts` stream
- **Batch size:** 100 records
- **Batching window:** 5 seconds (accumulates up to 100 records before invoking)
- **Starting position:** `LATEST`
- **Bisect on error:** `true` — on a function error, the batch is split in half and retried independently. This prevents one malformed record from blocking the entire shard.
- **Max retry attempts:** 3
- **On-failure destination:** SQS DLQ (`*-fraud-response-dlq`) with 14-day retention

#### Per-Record Processing Flow

For each Kinesis record in the batch:

**Step 1 — Decode and validate**
```python
payload_bytes = base64.b64decode(kinesis_record["kinesis"]["data"])
fraud_record  = json.loads(payload_bytes)
```
Base64 decoding is required because Kinesis ESM base64-encodes record data before passing to Lambda.

**Step 2 — Secondary threshold guard**  
Even though Flink routes only fraud-scored records to this stream, Lambda independently re-checks `ml_fraud_score >= 0.85 OR rule_fraud_signal == True`. This defense-in-depth prevents misrouted records from triggering false responses.

**Step 3 — Write audit record** (`write_fraud_decision`)  
DynamoDB `PutItem` with `ConditionExpression="attribute_not_exists(transaction_id)"`. If the same `transaction_id` arrives twice (e.g. due to Kinesis at-least-once delivery + Lambda retry), the condition fails with `ConditionalCheckFailedException` — silently skipped, not retried. This makes the handler **idempotent**.

Audit record includes: all transaction metadata, all ML scores, triggered rules, decision rationale, 90-day TTL.

**Step 4 — Lock the card** (`lock_card`)  
Calls the card management API (stub in current implementation — replace with your issuer's `POST /v1/cards/{id}/lock` endpoint). Returns a lock reference ID included in the audit record.

**Step 5 — Publish SNS alert** (`publish_sns_alert`)  
Publishes a structured JSON message with `MessageAttributes` for downstream filtering:
- `fraud_score` — numeric attribute for SNS filter policies
- `environment` — string attribute for prod vs. dev routing

Email subject: `[PROD] FRAUD ALERT — $142.57 | Score 85.30%`

#### Return Value — Partial Batch Failure

```python
return {"batchItemFailures": [{"itemIdentifier": sequence_number}, ...]}
```

Returning `batchItemFailures` instead of raising an exception tells the Kinesis ESM which specific sequence numbers failed. Only those records are retried — successful records in the same batch are not re-processed.

#### Lambda Configuration

| Setting | Value |
|---------|-------|
| Runtime | Python 3.12 |
| Memory | 512 MB |
| Timeout | 30 s |
| Reserved concurrency | 100 |
| Provisioned concurrency | 5–50 (auto-scales at 70% utilisation) |
| Tracing | AWS X-Ray Active |
| Log retention | 30 days |

---

### 5.7 SNS Alerting

**File:** `infrastructure/terraform/sns.tf`

Two SNS topics:

| Topic | Name Pattern | Purpose |
|-------|-------------|---------|
| Fraud Alerts | `*-fraud-alerts` | Analyst notifications for confirmed fraud |
| Operational Alerts | `*-operational-alerts` | CloudWatch alarm notifications for ops team |

Both topics use a dedicated KMS key (`alias/*-sns`) with a key policy that grants CloudWatch permission to publish encrypted messages — required for encrypted alarm notifications.

The `fraud_alerts` topic policy explicitly grants:
- Lambda execution role — `SNS:Publish`
- CloudWatch service principal — `SNS:Publish` (for alarm escalation)

---

## 6. Machine Learning Model

**Files:** `ml_model/model.py`, `ml_model/train.py`, `ml_model/inference.py`, `ml_model/deploy.py`

### 6.1 Feature Set

The model operates on a 20-element numeric feature vector. All features are scaled with `sklearn.preprocessing.RobustScaler` before training and inference. RobustScaler uses median and interquartile range — it is unaffected by the extreme outliers in the `amount` distribution (fraudulent high-value transactions).

| Index | Feature | Source | Type |
|-------|---------|--------|------|
| 0 | `amount` | Transaction | Continuous |
| 1 | `rule_high_amount` | Rule engine | Binary |
| 2 | `rule_velocity` | Rule engine | Binary |
| 3 | `rule_location_anomaly` | Rule engine | Binary |
| 4 | `rule_duplicate` | Rule engine | Binary |
| 5 | `triggered_rule_count` | Rule engine | Count (0–4) |
| 6 | `velocity_window_count` | Rule engine | Count |
| 7 | `max_location_delta_km` | Rule engine | Continuous |
| 8 | `duplicate_count` | Rule engine | Count |
| 9 | `avg_transaction_amount` | DynamoDB profile | Continuous |
| 10 | `std_transaction_amount` | DynamoDB profile | Continuous |
| 11 | `risk_score_baseline` | DynamoDB profile | Continuous (0–1) |
| 12 | `transaction_count_30d` | DynamoDB profile | Count |
| 13 | `unique_merchants_30d` | DynamoDB profile | Count |
| 14 | `international_tx_ratio` | DynamoDB profile | Continuous (0–1) |
| 15 | `tx_count_1h` | DynamoDB history | Count |
| 16 | `tx_count_24h` | DynamoDB history | Count |
| 17 | `amount_sum_1h` | DynamoDB history | Continuous |
| 18 | `amount_sum_24h` | DynamoDB history | Continuous |
| 19 | `unique_cities_7d` | DynamoDB history | Count |

> **Critical constraint:** The column order in `FEATURE_COLUMNS` (defined in `ml_model/model.py`) and the list returned by `build_feature_vector()` (in `flink_app/feature_engineering.py`) must match exactly. A mismatch causes silent score corruption — features are passed to the wrong model weights.

### 6.2 XGBoost Classifier

**Algorithm:** Gradient boosted decision trees (classification)  
**Purpose:** Recognises previously observed fraud patterns from labelled training data

**Hyperparameters:**

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `n_estimators` | 500 | Large ensemble for complex patterns; early stopping prevents overfitting |
| `max_depth` | 6 | Balanced — captures feature interactions without overfitting |
| `learning_rate` | 0.05 | Low rate + many estimators → smoother convergence |
| `subsample` | 0.8 | Row subsampling reduces variance |
| `colsample_bytree` | 0.8 | Feature subsampling reduces correlation between trees |
| `min_child_weight` | 10 | Prevents splits on very few fraud samples |
| `scale_pos_weight` | 49.0 | Compensates for 2% fraud rate (49 negatives per positive) |
| `reg_alpha` | 0.1 | L1 regularisation encourages sparse feature selection |
| `reg_lambda` | 1.0 | L2 regularisation prevents extreme weights |
| `eval_metric` | `aucpr` | AUCPR is more informative than ROC-AUC for imbalanced datasets |
| `early_stopping_rounds` | 30 | Stops if AUCPR does not improve for 30 rounds |
| `tree_method` | `hist` | Histogram-based algorithm — fast on large datasets |

**Training data split:**
- 75% training
- 10% validation (early stopping)
- 15% test (held-out evaluation)

All splits use stratification to maintain the fraud rate across partitions.

**Evaluation metrics:**

| Metric | Description |
|--------|-------------|
| `roc_auc` | Area under ROC curve |
| `avg_precision` | Area under Precision-Recall curve (primary metric for imbalanced data) |
| `precision_fraud` | Precision on fraud class at 0.5 threshold |
| `recall_fraud` | Recall on fraud class |
| `f1_fraud` | F1 score on fraud class |
| `false_positive_rate` | Rate of legitimate transactions misclassified as fraud |

### 6.3 Autoencoder (Anomaly Detector)

**Algorithm:** Fully connected variational autoencoder  
**Purpose:** Learns the normal transaction distribution; flags transactions that cannot be reconstructed accurately as anomalies

**Architecture:**

```
Input (20)
    │
Dense(16, relu) → Dropout(0.1)
    │
Dense(8, relu) → Dropout(0.1)
    │
Dense(4, relu) ← Latent space
    │
Dense(8, relu) → Dropout(0.1)
    │
Dense(16, relu) → Dropout(0.1)
    │
Dense(20, linear) ← Reconstruction
```

**Key training properties:**
- Trained **only on legitimate transactions** (`is_fraud_label == False`)
- Loss function: Mean Squared Error (MSE) between input and reconstruction
- Optimiser: Adam with `lr=1e-3`, `ReduceLROnPlateau` (halves LR after 5 epochs without validation improvement, minimum `1e-6`)
- Early stopping with patience=10, restores best weights
- Anomaly threshold: 95th percentile of reconstruction errors on training set

**Threshold calibration:**

```python
legit_errors = compute_reconstruction_error(ae_model, X_legit_train)
ae_threshold = np.percentile(legit_errors, 95.0)
```

At inference time, reconstruction error is normalised:
```python
ae_score = min(1.0, error / ae_threshold)
```

A score of 0 means the transaction reconstructs perfectly (normal). A score of 1.0 means the error matches the 95th percentile of normal — the transaction is highly anomalous.

### 6.4 Ensemble Combination

```
ml_fraud_score = 0.65 × xgboost_score + 0.35 × autoencoder_score
```

The 65/35 weighting gives XGBoost primary influence (it has direct fraud labels to learn from) while letting the autoencoder contribute enough weight to catch zero-day fraud patterns that XGBoost has never seen.

### 6.5 Model Artifacts

After training, the following files are saved to `SM_MODEL_DIR` and packaged into `model.tar.gz` for SageMaker:

| File | Contents |
|------|----------|
| `xgboost_model.json` | XGBoost model in XGBoost native JSON format |
| `autoencoder_model/` | TensorFlow SavedModel directory |
| `scaler.pkl` | Fitted `RobustScaler` (shared by both models) |
| `model_metadata.json` | Feature columns, XGBoost metrics, AE threshold, training statistics |

### 6.6 Training Pipeline

`ml_model/deploy.py` orchestrates the full lifecycle:

```
1. Upload training Parquet to S3
2. Launch SageMaker Training Job (ml.m5.4xlarge)
   └── train.py executes inside managed container
       ├── Load & preprocess data (RobustScaler fit)
       ├── Train XGBoost with early stopping
       ├── Train Autoencoder on legitimate samples only
       ├── Compute AE anomaly threshold
       └── Save all artifacts + model_metadata.json
3. Package artifacts → model.tar.gz → S3
4. Create SageMaker PipelineModel (XGBoost + Autoencoder containers)
5. Deploy serial pipeline endpoint (blue/green, 2× ml.m5.xlarge)
6. Run smoke test — invoke endpoint with synthetic record
```

---

## 7. Infrastructure & Terraform

**Directory:** `infrastructure/terraform/`

### Resource Inventory

| File | Resources Created |
|------|------------------|
| `main.tf` | Provider, S3 backend, `local.prefix` |
| `variables.tf` | 13 input variables with defaults |
| `kinesis.tf` | 3 Kinesis streams, 1 KMS key, 2 CloudWatch alarms |
| `dynamodb.tf` | 3 DynamoDB tables, 1 KMS key |
| `flink.tf` | S3 bucket (artifacts), Flink application, CloudWatch log group |
| `sagemaker.tf` | SageMaker model, endpoint config, endpoint, App Auto Scaling |
| `lambda.tf` | Lambda function, ESM, SQS DLQ, Lambda alias, App Auto Scaling |
| `sns.tf` | 2 SNS topics, 1 KMS key, 2 email subscriptions, topic policy |
| `iam.tf` | 3 IAM roles (Flink, Lambda, SageMaker) + inline policies |

### Naming Convention

All resources follow: `{project_name}-{environment}-{resource-type}`

Resolved by the `local.prefix = "${var.project_name}-${var.environment}"` local. Example:
- `fraud-detection-prod-transactions` (Kinesis stream)
- `fraud-detection-prod-customer-profiles` (DynamoDB table)
- `fraud-detection-prod-fraud-response` (Lambda function)

### IAM Role Permissions Summary

**Flink Role** (`kinesisanalytics.amazonaws.com` principal):
- Read from `*-transactions` Kinesis stream (EFO, GetRecords, DescribeStream, ListShards)
- Write to `*-fraud-alerts` and `*-enriched-events` Kinesis streams
- Read from `customer-profiles` and `transaction-history` DynamoDB tables + GSIs
- Invoke `fraud-detection-prod-fraud-model` SageMaker endpoint only
- Decrypt with Kinesis and DynamoDB KMS keys
- Write CloudWatch logs to `/aws/kinesis-analytics/*`
- Read application code from S3 artifacts bucket

**Lambda Role** (`lambda.amazonaws.com` principal):
- Read from `*-fraud-alerts` Kinesis stream (ESM)
- Write to `fraud-decisions` DynamoDB table only
- Publish to `*-fraud-alerts` SNS topic only
- Decrypt with Kinesis and DynamoDB KMS keys
- Basic execution role (CloudWatch Logs)

**SageMaker Role** (`sagemaker.amazonaws.com` principal):
- `AmazonSageMakerFullAccess` managed policy (required for Training Jobs)
- Read/write to S3 artifacts bucket for model data

### Terraform State Management

Remote state uses S3 backend with DynamoDB locking:
```hcl
backend "s3" {
  bucket         = "your-terraform-state-bucket"
  key            = "fraud-detection/terraform.tfstate"
  region         = "us-east-1"
  encrypt        = true
  dynamodb_table = "terraform-lock"
}
```
Update these values in `main.tf` before applying.

---

## 8. Security Model

### Encryption at Rest

| Service | Encryption | Key |
|---------|-----------|-----|
| Kinesis streams | AWS KMS | `alias/fraud-detection-prod-kinesis` |
| DynamoDB tables | AWS KMS | `alias/fraud-detection-prod-dynamodb` |
| SNS topics | AWS KMS | `alias/fraud-detection-prod-sns` |
| SQS DLQ | AWS KMS | `alias/aws/sqs` (AWS-managed) |
| S3 artifacts bucket | AWS KMS | Kinesis CMK |
| Lambda environment vars | AWS KMS | Managed by Lambda service |

All CMKs have:
- `deletion_window_in_days = 30` (30-day recovery window)
- `enable_key_rotation = true` (annual automatic rotation)

### Encryption in Transit

All AWS SDK calls use TLS 1.2+ by default. The Kinesis EFO consumer uses HTTP/2. SageMaker endpoints enforce HTTPS.

### Data Handling

- **Card numbers (PAN):** Never stored or transmitted. Only SHA-256 hashes are used throughout the pipeline.
- **Device fingerprints:** MD5 hashes only.
- **IP addresses:** Stored in transaction records but not used in ML features.
- **User IDs:** Internal identifiers — not PII in the synthetic generator; in production, substitute with tokenised IDs.

### IAM Least Privilege

Every service has a bespoke IAM role granting only the exact actions it needs:
- Flink can **read** DynamoDB but **cannot write** to it
- Lambda can **write** to the fraud-decisions table but **cannot read** customer profiles
- Neither Flink nor Lambda can delete or modify Kinesis streams
- SageMaker cannot access DynamoDB or SNS

### Compliance Features

| Feature | Implementation |
|---------|---------------|
| Audit trail | All fraud decisions persisted with 90-day TTL in `*-fraud-decisions` table |
| Point-in-time recovery | Enabled on all DynamoDB tables |
| Data capture | SageMaker captures 10% of requests/responses to S3 for model monitoring |
| Log retention | 30 days for Flink and Lambda CloudWatch log groups |
| Idempotency | DynamoDB `attribute_not_exists` prevents duplicate fraud decisions |

---

## 9. Configuration Reference

### Terraform Variables

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `aws_region` | string | `us-east-1` | Deployment region |
| `environment` | string | `prod` | Environment label; affects resource naming and Lambda log level |
| `project_name` | string | `fraud-detection` | Resource name prefix |
| `kinesis_shard_count` | number | `4` | Initial shard count (ignored in ON_DEMAND mode) |
| `kinesis_retention_hours` | number | `24` | Input stream retention |
| `flink_parallelism` | number | `4` | Default Flink operator parallelism |
| `sagemaker_instance_type` | string | `ml.m5.xlarge` | Inference endpoint instance |
| `sagemaker_instance_count` | number | `2` | Initial instance count |
| `fraud_score_threshold` | number | `0.85` | Ensemble score cutoff for fraud routing |
| `alert_email` | string | *(required)* | SNS subscription email for analyst alerts |
| `lambda_memory_mb` | number | `512` | Lambda function memory |
| `lambda_timeout_seconds` | number | `30` | Lambda execution timeout |

### Fraud Score Threshold

The `fraud_score_threshold` variable is the single most impactful operational tuning parameter.

| Threshold | Effect |
|-----------|--------|
| Lower (e.g. 0.70) | More fraud caught; more false positives; analysts receive more alerts |
| Higher (e.g. 0.95) | Fewer false positives; risk of missing borderline fraud |
| **Default (0.85)** | Balanced; tune using confusion matrix from test evaluation |

The value flows from Terraform → Managed Flink property group → Flink `FraudDecisionRouter` AND simultaneously into the Lambda `FRAUD_SCORE_THRESHOLD` environment variable. Changing it in `variables.tf` and running `terraform apply` updates both locations atomically.

### Lambda Environment Variables

Set by Terraform; do not modify manually in the AWS Console (Terraform will revert them).

| Variable | Set By | Description |
|----------|--------|-------------|
| `SNS_TOPIC_ARN` | Terraform | ARN of the fraud-alerts SNS topic |
| `FRAUD_DECISIONS_TABLE` | Terraform | DynamoDB fraud decisions table name |
| `FRAUD_SCORE_THRESHOLD` | Terraform | Same value as the Terraform variable |
| `ENVIRONMENT` | Terraform | `prod` / `dev` / `staging` |
| `LOG_LEVEL` | Terraform | `WARNING` in prod; `DEBUG` in other envs |

---

## 10. Deployment Guide

### Prerequisites

Ensure the following are installed and configured:

```bash
python --version      # 3.11 or later
terraform --version   # 1.5 or later
aws --version         # 2.x or later
pip --version         # latest
```

Configure AWS credentials:
```bash
aws configure --profile fraud-detection
# Enter: Access Key ID, Secret Access Key, Region (us-east-1), Output (json)
export AWS_PROFILE=fraud-detection
```

Verify access:
```bash
aws sts get-caller-identity
```

### Step 1 — Prepare the Terraform backend

Create the S3 bucket and DynamoDB table for Terraform state before the first `terraform apply`:
```bash
aws s3 mb s3://your-terraform-state-bucket --region us-east-1
aws s3api put-bucket-versioning \
  --bucket your-terraform-state-bucket \
  --versioning-configuration Status=Enabled

aws dynamodb create-table \
  --table-name terraform-lock \
  --attribute-definitions AttributeName=LockID,AttributeType=S \
  --key-schema AttributeName=LockID,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST \
  --region us-east-1
```

Then update `infrastructure/terraform/main.tf` with your bucket name.

### Step 2 — Generate Training Data

```bash
pip install -r ml_model/requirements.txt
python scripts/generate_training_data.py \
  --rows 500000 \
  --fraud-rate 0.02 \
  --output ./data/transactions.parquet
```

This creates a Parquet file with 500,000 synthetic transactions (∼10,000 fraud) with pre-computed enrichment fields. Runtime: ∼3–5 minutes.

### Step 3 — Train and Deploy the ML Model

```bash
python ml_model/deploy.py \
  --data-path ./data/transactions.parquet \
  --s3-bucket YOUR_BUCKET_NAME \
  --region us-east-1 \
  --role-arn arn:aws:iam::ACCOUNT_ID:role/fraud-detection-prod-sagemaker-role
```

This launches a SageMaker Training Job (∼20–40 minutes on `ml.m5.4xlarge`), then deploys the endpoint. Monitor progress in the SageMaker console under Training Jobs and Endpoints.

To redeploy using an existing model artifact (skip training):
```bash
python ml_model/deploy.py \
  --skip-training \
  --model-data-uri s3://YOUR_BUCKET/models/model-output/model.tar.gz \
  --s3-bucket YOUR_BUCKET_NAME \
  --role-arn arn:aws:iam::ACCOUNT_ID:role/fraud-detection-prod-sagemaker-role
```

### Step 4 — Full Infrastructure Deployment

```bash
chmod +x scripts/deploy.sh
./scripts/deploy.sh prod us-east-1 analyst@yourcompany.com
```

This script performs:
1. Installs Flink app dependencies and creates `flink_app/dist/fraud_detection_app.zip`
2. Packages the Lambda function into `lambda_function/dist/fraud_response.zip`
3. Runs `terraform init && terraform plan && terraform apply`
4. Loads 10,000 synthetic customer profiles into DynamoDB
5. Starts the Managed Flink application

**Approximate duration:** 15–25 minutes (Flink cold start takes ∼5 minutes)

### Step 5 — Confirm SNS Subscription

After `terraform apply`, AWS sends a confirmation email to `alert_email`. Click the confirmation link before the smoke test — otherwise no alerts will be delivered.

### Step 6 — Smoke Test

```bash
chmod +x scripts/smoke_test.sh
./scripts/smoke_test.sh us-east-1 prod
```

Injects a single $25,000 transaction that will trigger `rule_high_amount`. Polls DynamoDB every second for up to 30 seconds for the fraud decision. Exits 0 on success, 1 on timeout.

### Step 7 — Load Test

```bash
cd transaction_generator
pip install -r requirements.txt
python generator.py --tps 500 --duration 300 --fraud-rate 0.02
```

Runs 500 TPS for 5 minutes. Monitor the Flink Kinesis Data Analytics dashboard and CloudWatch metrics during the run.

### Tearing Down

```bash
cd infrastructure/terraform
terraform destroy -var="alert_email=analyst@yourcompany.com"
```

> Note: KMS keys have a 30-day minimum deletion window and will not be immediately destroyed.

---

## 11. Monitoring & Observability

### CloudWatch Log Groups

| Log Group | What It Contains |
|-----------|-----------------|
| `/aws/kinesis-analytics/fraud-detection-prod-flink` | Flink application logs at INFO level; task-level metrics |
| `/aws/lambda/fraud-detection-prod-fraud-response` | Lambda invocation logs including per-record decisions |

Tail logs in real time:
```bash
aws logs tail /aws/kinesis-analytics/fraud-detection-prod-flink \
  --follow --region us-east-1

aws logs tail /aws/lambda/fraud-detection-prod-fraud-response \
  --follow --region us-east-1
```

Search for confirmed fraud decisions in Lambda logs:
```bash
aws logs filter-log-events \
  --log-group-name /aws/lambda/fraud-detection-prod-fraud-response \
  --filter-pattern "FRAUD CONFIRMED" \
  --region us-east-1
```

### Key Metrics and Alarms

| Service | Metric | Alarm Threshold | Meaning |
|---------|--------|----------------|---------|
| Kinesis | `GetRecords.IteratorAgeMilliseconds` | > 60,000 ms | Flink is falling behind real-time |
| Kinesis | `WriteProvisionedThroughputExceeded` | > 0 | Throttling on input stream |
| SageMaker | `ModelLatency` | > 40 ms (p99) | Inference approaching 50 ms budget |
| SageMaker | `Invocations` | — | Track TPS reaching endpoint |
| Lambda | `Errors` | > 1% error rate | Processing failures; check DLQ |
| Lambda | `Duration` | > 25,000 ms | Approaching 30 s timeout |
| Lambda | `ConcurrentExecutions` | > 80 (of 100 reserved) | Approaching concurrency limit |
| DynamoDB | `ConsumedReadCapacityUnits` | — | Monitor enrichment query cost |
| DynamoDB | `ThrottledRequests` | > 0 | DynamoDB throttling during enrichment |

### SageMaker Model Monitor

Data capture is configured at 10% sampling rate. Captured request/response pairs are saved to:
```
s3://fraud-detection-prod-app-artifacts-ACCOUNT/sagemaker-capture/
```

Use SageMaker Model Monitor to detect data drift when transaction patterns shift (e.g. new geographies, post-holiday spend patterns). Set up a monitoring schedule in the SageMaker console using the captured data as the baseline.

### X-Ray Tracing

Lambda has X-Ray Active mode enabled. Navigate to AWS X-Ray → Service Map in the console to visualise the Lambda → DynamoDB → SNS call graph and identify latency bottlenecks.

### Flink Dashboard

Access the Flink Web UI through the Managed Flink console:
- **Operator backpressure** — identify slow operators
- **Checkpoint duration** — should stay well under 60,000 ms
- **State size** — monitor RocksDB memory usage per subtask
- **Records in/out per operator** — verify window operators are processing records

---

## 12. Performance & Scaling

### Throughput Capacity

| Component | Max Throughput | Scaling Mechanism |
|-----------|---------------|------------------|
| Kinesis | Unlimited (ON_DEMAND) | Automatic |
| Flink | Limited by KPU count | KPU auto-scaling (up to 64 KPUs) |
| DynamoDB enrichment | Up to 200 concurrent async calls per task slot | `capacity` parameter in `async_map` |
| SageMaker endpoint | 10 instances × 1,000 invocations/min = 10,000/min | Target tracking auto-scaling |
| Lambda | 50 provisioned concurrency instances | Target tracking auto-scaling at 70% utilisation |

### Latency Breakdown

At 500 TPS with 4 Flink KPUs:

| Stage | P50 | P99 |
|-------|-----|-----|
| Kinesis EFO delivery | ~5 ms | ~15 ms |
| Deserialization + rules | ~2 ms | ~5 ms |
| DynamoDB async enrichment | ~8 ms | ~25 ms |
| SageMaker inference | ~20 ms | ~45 ms |
| Flink routing + Kinesis write | ~3 ms | ~8 ms |
| **Total (Flink pipeline)** | **~38 ms** | **~98 ms** |
| Lambda processing | ~15 ms | ~25 ms |
| **End-to-end (incl. response)** | **~53 ms** | **~123 ms** |

### Tuning for Higher TPS

To increase throughput beyond 500 TPS:

1. **Increase Flink parallelism** — Update `flink_parallelism` in `variables.tf`. Each additional KPU adds ~125 TPS of processing capacity.

2. **Increase DynamoDB async capacity** — Change `capacity=200` in `fraud_detection_job.py` for the DynamoDB enrichment step. This allows more concurrent DynamoDB calls per task slot.

3. **Add SageMaker instances** — The auto-scaling policy adds instances when invocations exceed 1,000/min per instance. Increase `max_capacity` in `sagemaker.tf` if you need more than 10 instances.

4. **Switch SageMaker to Inf1** — For sustained high TPS, `ml.inf1.xlarge` instances provide lower inference latency and ∼40% cost reduction.

5. **DynamoDB read provisioning** — At very high TPS, consider switching from PAY_PER_REQUEST to provisioned capacity with DAX (DynamoDB Accelerator) for microsecond-latency profile reads.

---

## 13. Cost Analysis

### Monthly Cost Estimate (us-east-1, 500 TPS sustained 24/7)

| Service | Configuration | Est. Monthly (USD) |
|---------|--------------|-------------------|
| Kinesis Data Streams | ON_DEMAND, 3 streams, ~1.3 TB/month | ~$90 |
| Managed Apache Flink | 4 KPUs × 720 hours | ~$480 |
| DynamoDB | PAY_PER_REQUEST, ~43M reads/day | ~$140 |
| SageMaker Endpoint | 2× ml.m5.xlarge × 720 hours | ~$280 |
| AWS Lambda | ~43M invocations, 512 MB, avg 15 ms | ~$25 |
| SNS | ~860K publishes/month (2% fraud rate) | ~$1 |
| SQS DLQ | Negligible (failure path only) | ~$0 |
| KMS | 4 CMKs + API calls | ~$8 |
| CloudWatch Logs | Flink + Lambda, 30-day retention | ~$15 |
| S3 (artifacts + capture) | ~50 GB total | ~$5 |
| **Total** | | **~$1,044/month** |

### Cost Optimisation Options

| Option | Savings | Trade-off |
|--------|---------|-----------|
| Switch SageMaker to `ml.inf1.xlarge` | ~$120/month | Requires model recompile for Inferentia |
| Switch Flink to PROVISIONED shards | ~$30/month | Requires capacity planning |
| Reduce SageMaker data capture to 1% | ~$5/month | Less model monitoring data |
| Use Lambda ARM64 architecture | ~$4/month | Negligible |
| S3 Intelligent-Tiering for captures | ~$3/month | Negligible |

---

## 14. Troubleshooting Guide

### Flink Application Won't Start

**Symptom:** Application stuck in `STARTING` state

**Checklist:**
1. Verify the zip exists in S3: `aws s3 ls s3://BUCKET/flink-app/fraud_detection_app.zip`
2. Verify the Flink IAM role can access S3: check `iam.tf` S3AppCode policy
3. Check CloudWatch logs: `aws logs tail /aws/kinesis-analytics/fraud-detection-prod-flink`
4. Verify the Kinesis stream exists: `aws kinesis describe-stream-summary --stream-name fraud-detection-prod-transactions`
5. Rebuild the zip: re-run `scripts/deploy.sh` which packages dependencies into the zip before uploading

---

### High Iterator Age Alarm Firing

**Symptom:** `IteratorAgeMilliseconds > 60,000 ms` CloudWatch alarm

**Meaning:** Flink is processing records slower than they arrive — the pipeline is falling behind real-time.

**Causes and fixes:**

| Cause | Fix |
|-------|-----|
| DynamoDB enrichment timing out | Check DynamoDB throttling metrics; increase `capacity` in async_map |
| SageMaker latency spike | Check `ModelLatency` metric; increase endpoint instances |
| Insufficient Flink KPUs | Increase `flink_parallelism` in `variables.tf` and apply |
| Hot shard in Kinesis | Verify partition key distribution; `card_number_hash[:8]` should distribute evenly |

---

### No Fraud Decisions Appearing in DynamoDB

**Symptom:** Smoke test times out — no item found in `*-fraud-decisions`

**Checklist:**

1. **Verify Flink is running:** AWS Console → Managed Apache Flink → Check application status = `RUNNING`

2. **Check if records are reaching Kinesis:**
   ```bash
   aws kinesis get-shard-iterator \
     --stream-name fraud-detection-prod-transactions \
     --shard-id shardId-000000000000 \
     --shard-iterator-type LATEST
   # Then get-records with the returned iterator
   ```

3. **Verify Lambda is being triggered:**
   ```bash
   aws lambda list-event-source-mappings \
     --function-name fraud-detection-prod-fraud-response
   # Check State = "Enabled"
   ```

4. **Check Lambda logs for errors:**
   ```bash
   aws logs tail /aws/lambda/fraud-detection-prod-fraud-response --region us-east-1
   ```

5. **Verify SageMaker endpoint is InService:**
   ```bash
   aws sagemaker describe-endpoint \
     --endpoint-name fraud-detection-prod-fraud-model \
     --query "EndpointStatus"
   ```

---

### Lambda DLQ Accumulating Messages

**Symptom:** Messages appearing in `*-fraud-response-dlq` SQS queue

**Meaning:** Lambda failed to process records after 3 retries + bisection attempts.

**Checklist:**

1. Inspect a failed message:
   ```bash
   aws sqs receive-message \
     --queue-url https://sqs.us-east-1.amazonaws.com/ACCOUNT/fraud-detection-prod-fraud-response-dlq \
     --attribute-names All
   ```

2. Common causes:
   - **DynamoDB throughput exceeded** — Check `ThrottledRequests` metric
   - **SNS publish failure** — Check Lambda execution role has `sns:Publish` permission
   - **Malformed JSON** — Check if the Flink serialiser is emitting invalid JSON
   - **Lambda timeout** — Check if issuer card lock API is slow

---

### SageMaker Endpoint Returning Errors

**Symptom:** `ml_fraud_score = 0.0` and `ml_inference_error` field present in enriched records

**Meaning:** `AsyncSageMakerInferenceFunction` caught an exception and fell back to zero score. Rule engine still operates.

**Checklist:**
1. Check the endpoint status in the SageMaker console
2. Run a direct invocation test:
   ```bash
   aws sagemaker-runtime invoke-endpoint \
     --endpoint-name fraud-detection-prod-fraud-model \
     --content-type application/json \
     --body '{"transaction_id":"test","features":[100,0,0,0,0,0,0,0,0,150,80,0.03,45,20,0.08,3,8,300,900,1],"rule_signals":{}}' \
     /tmp/response.json && cat /tmp/response.json
   ```
3. Check endpoint CloudWatch logs for container errors
4. Verify `CONTAINER_MODE` environment variable is set correctly on each container

---

## 15. Extending the System

### Adding a New Fraud Rule

1. Create a new `ProcessWindowFunction` subclass in `flink_app/feature_engineering.py` following the existing patterns (e.g. `VelocityWindowFunction`).
2. Add the new boolean field name to `MergeRuleSignals.RULE_KEYS`.
3. If the new rule produces numeric context (like `velocity_window_count`), add it to `build_feature_vector()` and add the corresponding column to `FEATURE_COLUMNS` in `ml_model/model.py`.
4. Retrain the ML model to incorporate the new feature (`python scripts/generate_training_data.py` then `python ml_model/deploy.py`).
5. Wire the new operator into the DAG in `fraud_detection_job.py`.
6. Rebuild the Flink zip and run `terraform apply`.

### Replacing the Card Lock Stub

In `lambda_function/fraud_response.py`, replace the body of `lock_card()` with a real HTTP call to your card issuer API:

```python
import urllib.request

def lock_card(card_hash: str, transaction_id: str, user_id: str) -> dict:
    url = f"{ISSUER_API_BASE}/v1/cards/{resolve_card_id(card_hash)}/lock"
    request = urllib.request.Request(
        url,
        method="POST",
        headers={
            "Authorization": f"Bearer {get_issuer_token()}",
            "Content-Type": "application/json",
        },
        data=json.dumps({"reason": "fraud_detected", "reference": transaction_id}).encode()
    )
    with urllib.request.urlopen(request, timeout=5) as resp:
        return json.loads(resp.read())
```

Add `ISSUER_API_BASE` as a Lambda environment variable in `infrastructure/terraform/lambda.tf`.

### Integrating a Real Payment Gateway

Replace the transaction generator with your production source:
1. For **API Gateway → Kinesis**: Configure an API Gateway integration that forwards POST requests directly to Kinesis `PutRecord` using the AWS integration type.
2. For **Kafka/MSK**: Replace `FlinkKinesisConsumer` in `fraud_detection_job.py` with `FlinkKafkaConsumer` from `pyflink.datastream.connectors.kafka`.
3. For **EventBridge Pipes**: Use EventBridge Pipes to route payment events from any source to the Kinesis stream with built-in filtering and enrichment.

### Adding a New Notification Channel

Add a new SNS subscription in `infrastructure/terraform/sns.tf`:
```hcl
resource "aws_sns_topic_subscription" "pagerduty" {
  topic_arn = aws_sns_topic.fraud_alerts.arn
  protocol  = "https"
  endpoint  = "https://events.pagerduty.com/integration/YOUR_KEY/enqueue"
  filter_policy = jsonencode({
    fraud_score = [{ numeric = [">=", 0.95] }]
  })
}
```

The `MessageAttribute` `fraud_score` sent by Lambda enables SNS filter policies to route only high-confidence fraud (≥0.95) to PagerDuty while sending all fraud alerts to email.

### Retraining the Model on Production Data

Once the pipeline has been running for several weeks:

1. Export the enriched events stream from S3 (via Kinesis Firehose) into a Parquet dataset
2. Add the `is_fraud_label` ground-truth column from confirmed fraud decisions in DynamoDB
3. Run training:
   ```bash
   python ml_model/deploy.py \
     --data-path s3://YOUR_BUCKET/production-data/transactions.parquet \
     --s3-bucket YOUR_BUCKET \
     --role-arn arn:aws:iam::ACCOUNT_ID:role/fraud-detection-prod-sagemaker-role \
     --endpoint-name fraud-detection-prod-fraud-model
   ```
4. The deployment script uses blue/green traffic shifting — 25% of traffic routes to the new model every 5 minutes, with automatic rollback if error rates spike.

---

*End of Documentation*
