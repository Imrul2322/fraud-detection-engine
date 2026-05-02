# Real-Time Financial Fraud Detection Engine (AWS)

A production-grade, sub-100 ms fraud detection pipeline processing thousands
of transactions per second using Apache Flink, XGBoost, and a deep-learning
Autoencoder on AWS.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           INGESTION LAYER                                   │
│                                                                             │
│   API Gateway / App  ──►  Amazon Kinesis Data Streams (transactions)        │
│   Transaction Generator   [ON_DEMAND mode · KMS encrypted · EFO consumer]  │
└────────────────────────────────┬────────────────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                    STATEFUL STREAM PROCESSING (Apache Flink)                │
│                                                                             │
│  ┌──────────────┐   ┌──────────────────────────────────────────────────┐   │
│  │   Parse &    │   │              FRAUD RULE ENGINE                   │   │
│  │  Validate    │──►│  Rule 1: Amount > $10,000 (stateless filter)     │   │
│  └──────────────┘   │  Rule 2: >3 txns / 5-min  (sliding window)      │   │
│                     │  Rule 3: >500 km / 1-hour  (hopping window)      │   │
│                     │  Rule 4: Duplicate merchant (session window)     │   │
│                     └──────────────────┬─────────────────────────────-┘   │
│                                        │                                    │
│  ┌─────────────────────────────────────▼────────────────────────────────┐  │
│  │          ASYNC DYNAMODB ENRICHMENT (aiobotocore)                     │  │
│  │  • Customer profile: avg spend, risk baseline, home country          │  │
│  │  • 24-hour transaction history: velocity counts, amount sums         │  │
│  └─────────────────────────────────────┬────────────────────────────────┘  │
│                                        │                                    │
│  ┌─────────────────────────────────────▼────────────────────────────────┐  │
│  │          ASYNC SAGEMAKER INFERENCE  (50 ms budget)                   │  │
│  │  XGBoost (supervised) ──► 65 % weight ──┐                           │  │
│  │  Autoencoder (anomaly) ──► 35 % weight ──┴──► Ensemble fraud score  │  │
│  └─────────────────────────────────────┬────────────────────────────────┘  │
│                                        │                                    │
│              ┌─────────────────────────▼──────────────────────┐            │
│              │  Fraud Decision Router                          │            │
│              │  score ≥ 0.85 or rule hit → FRAUD stream       │            │
│              │  all records → Enriched events stream (audit)  │            │
│              └──────────────────────────────────────────────--┘            │
└─────────────────────────────────────────────────────────────────────────────┘
          │ (fraud alerts stream)                │ (enriched events stream)
          ▼                                      ▼
┌─────────────────────┐                ┌──────────────────────┐
│   AWS Lambda        │                │  S3 Data Lake        │
│  Fraud Response     │                │  (via Firehose)      │
│  • Lock card        │                └──────────────────────┘
│  • Write audit log  │
│  • Publish SNS →    │
│    Fraud Analyst    │
└─────────────────────┘
```

---

## Repository Structure

```
fraud-detection-engine/
├── infrastructure/
│   └── terraform/
│       ├── main.tf          # Provider & backend configuration
│       ├── variables.tf     # All tunable parameters
│       ├── kinesis.tf       # Input + output Kinesis streams
│       ├── dynamodb.tf      # Customer profiles + history + audit tables
│       ├── flink.tf         # Managed Apache Flink application
│       ├── sagemaker.tf     # Serial pipeline endpoint + auto-scaling
│       ├── lambda.tf        # Fraud response function + ESM
│       ├── sns.tf           # Alert topics
│       └── iam.tf           # Least-privilege roles for every service
│
├── transaction_generator/
│   └── generator.py         # Multi-threaded Kinesis publisher; 4 fraud scenarios
│
├── flink_app/
│   ├── fraud_detection_job.py   # Pipeline entry point & wiring
│   ├── feature_engineering.py  # 4 windowed rule operators + feature builder
│   ├── dynamodb_enrichment.py  # Async DynamoDB enrichment function
│   └── sagemaker_inference.py  # Async SageMaker inference function
│
├── ml_model/
│   ├── model.py        # XGBoost + Autoencoder architecture definitions
│   ├── train.py        # SageMaker training job entry point
│   ├── inference.py    # SageMaker inference handler (model_fn / predict_fn)
│   └── deploy.py       # Training job launcher + endpoint deployment
│
├── lambda_function/
│   └── fraud_response.py   # Kinesis ESM handler: audit + card lock + SNS
│
├── customer_profile_loader/
│   └── load_profiles.py    # Bootstrap DynamoDB with synthetic profiles
│
└── scripts/
    ├── deploy.sh                  # Full end-to-end deployment
    ├── smoke_test.sh              # Injects fraud tx and verifies decision
    └── generate_training_data.py  # Builds labelled Parquet training set
```

---

## Fraud Detection Rules

| Rule | Detection Mechanism | Flink Strategy | Threshold |
|------|---------------------|----------------|-----------|
| Velocity Checking | Rapid sequential transactions | 5-min Sliding Window by `user_id` | > 3 transactions |
| Location Anomaly | Geographically impossible travel | 1-hour Hopping Window (15-min hop) | > 500 km delta |
| Amount Thresholding | Single high-value transaction | Stateless filter operator | > $10,000 |
| Duplicate Transaction | Same merchant + exact amount | 10-min Session Window by `user_id:merchant_id` | ≥ 2 occurrences |

---

## ML Model

### XGBoost (Supervised)
- Trained on labelled fraud data; learns known fraud patterns
- `scale_pos_weight` handles the severe class imbalance (∼2% fraud rate)
- Evaluated on Area Under Precision-Recall Curve (AUCPR)

### Autoencoder (Unsupervised)
- Trained exclusively on legitimate transactions
- High reconstruction error signals a novel, unseen attack pattern
- Threshold calibrated at the 95th percentile of training-set errors

### Ensemble
```
final_score = 0.65 × xgboost_score + 0.35 × autoencoder_score
```
A score ≥ 0.85 triggers the fraud response path.

---

## Prerequisites

| Tool | Minimum Version |
|------|----------------|
| Python | 3.11 |
| Terraform | 1.5 |
| AWS CLI | 2.x |
| Apache Flink | 1.18 (managed by AWS) |

AWS permissions required: IAM, Kinesis, Managed Flink, DynamoDB, SageMaker,
Lambda, SNS, SQS, S3, KMS, CloudWatch, App Auto Scaling.

---

## Deployment

### 1. Configure AWS credentials
```bash
aws configure --profile fraud-detection
export AWS_PROFILE=fraud-detection
```

### 2. Generate training data and train the model
```bash
cd ml_model
pip install -r requirements.txt
cd ..
python scripts/generate_training_data.py --rows 500000 --output ./data/transactions.parquet

python ml_model/deploy.py \
  --data-path ./data/transactions.parquet \
  --s3-bucket YOUR_BUCKET_NAME \
  --region us-east-1 \
  --role-arn arn:aws:iam::ACCOUNT_ID:role/fraud-detection-prod-sagemaker-role
```

### 3. Deploy all infrastructure + application
```bash
chmod +x scripts/deploy.sh
./scripts/deploy.sh prod us-east-1 analyst@yourcompany.com
```

### 4. Run the smoke test
```bash
chmod +x scripts/smoke_test.sh
./scripts/smoke_test.sh us-east-1 prod
```

### 5. Start the transaction generator (load test)
```bash
cd transaction_generator
pip install -r requirements.txt
python generator.py --tps 500 --duration 300 --fraud-rate 0.02
```

---

## Key Design Decisions

### Kinesis over MSK (Kafka)
Kinesis ON_DEMAND mode eliminates shard capacity planning and removes the
ZooKeeper/KRaft operational burden — critical when the team wants to focus on
the detection logic rather than infrastructure.

### Async I/O in Flink
Both the DynamoDB enrichment and SageMaker inference use `AsyncFunction`
backed by `aiobotocore`.  This allows the Flink task slot to continue
processing other records while awaiting network responses, sustaining
throughput without sacrificing latency.

### Exactly-Once Semantics
Flink checkpoints every 60 seconds to S3 via RocksDB state backend.  The
Kinesis consumer uses Enhanced Fan-Out (EFO) for dedicated 2 MB/s throughput
per shard with push-based delivery — no polling latency.

### Partial Batch Failure (Lambda)
The Lambda Kinesis ESM returns `batchItemFailures` so that only failed
sequence numbers are retried.  A DynamoDB conditional write (`attribute_not_exists`)
provides idempotency — duplicate deliveries never double-count a fraud event.

### Defense in Depth (Thresholds)
The Flink router and Lambda both independently check the fraud threshold.
If a misconfigured Flink job emits below-threshold records, Lambda discards
them without writing to SNS or DynamoDB.

---

## Monitoring & Observability

| Metric | Alarm Threshold | Action |
|--------|----------------|--------|
| Kinesis `IteratorAgeMilliseconds` | > 60,000 ms | SNS → Ops team |
| Kinesis `WriteProvisionedThroughputExceeded` | > 0 | SNS → Ops team |
| SageMaker `ModelLatency` | > 40 ms | PagerDuty escalation |
| Lambda `Errors` | > 1 % error rate | SNS → On-call |

All Flink logs flow to CloudWatch Logs (`/aws/kinesis-analytics/…`) at INFO
level with TASK-level metrics granularity.

---

## Cost Estimate (us-east-1, 500 TPS sustained)

| Service | Config | Est. Monthly |
|---------|--------|-------------|
| Kinesis Data Streams | ON_DEMAND, 3 streams, 500 TPS | ~$90 |
| Managed Apache Flink | 4 KPUs, checkpointing | ~$480 |
| DynamoDB | On-demand, ~50M reads/day | ~$140 |
| SageMaker Endpoint | 2× ml.m5.xlarge | ~$280 |
| Lambda | 10M invocations, 512 MB | ~$25 |
| SNS + SQS + KMS | Baseline | ~$15 |
| **Total** | | **~$1,030/mo** |

Costs scale linearly with TPS. Switch SageMaker to Inf1 instances for
∼40% cost reduction at high throughput.
