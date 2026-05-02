# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Common Commands

### Local development / testing
```bash
# Install dependencies for each component independently
pip install -r flink_app/requirements.txt
pip install -r ml_model/requirements.txt
pip install -r transaction_generator/requirements.txt

# Generate a labelled training dataset (no AWS required)
python scripts/generate_training_data.py --rows 200000 --output ./data/transactions.parquet

# Train the model locally (SageMaker Training Job also supported)
cd ml_model && python train.py --data-path ../data/transactions.parquet --output-dir ./output

# Run the transaction generator against a live Kinesis stream
cd transaction_generator
python generator.py --tps 100 --duration 60 --stream fraud-detection-prod-transactions
```

### Infrastructure
```bash
cd infrastructure/terraform
terraform init
terraform plan -var="alert_email=you@example.com"
terraform apply -var="alert_email=you@example.com"
terraform output   # retrieve stream ARNs, table names, endpoint name
```

### Full deployment (packages + Terraform + DynamoDB seed + Flink start)
```bash
./scripts/deploy.sh prod us-east-1 analyst@company.com
```

### Smoke test (verifies the full pipeline end-to-end)
```bash
./scripts/smoke_test.sh us-east-1 prod
# Injects a $25,000 transaction and polls DynamoDB for the fraud decision
```

### Deploy / retrain the ML model
```bash
python ml_model/deploy.py \
  --data-path ./data/transactions.parquet \
  --s3-bucket YOUR_BUCKET \
  --region us-east-1 \
  --role-arn arn:aws:iam::ACCOUNT_ID:role/fraud-detection-prod-sagemaker-role
```

### Tail Flink application logs
```bash
aws logs tail /aws/kinesis-analytics/fraud-detection-prod-flink --follow
```

### Bootstrap DynamoDB with customer profiles
```bash
python customer_profile_loader/load_profiles.py \
  --table fraud-detection-prod-customer-profiles \
  --count 10000
```

## Architecture

The pipeline has five sequential stages, each in a separate module:

**1. Ingestion** — `transaction_generator/generator.py`
Raw JSON payloads land in the `*-transactions` Kinesis stream. Partition key is the first 8 hex chars of the SHA-256 card hash, co-locating a user's events on one shard. The generator can inject four fraud patterns: velocity bursts, location anomalies, high-value transfers, and duplicate pairs.

**2. Stateful stream processing** — `flink_app/`
`fraud_detection_job.py` is the PyFlink entry point; it reads runtime config from the Managed Flink property group at `/etc/flink/application_properties.json` (falls back to env vars for local runs). The four rule operators in `feature_engineering.py` run sequentially in the DAG — each *annotates* records with a boolean signal rather than dropping them, so the ML model always receives full context. `MergeRuleSignals` consolidates these into `rule_fraud_signal` + `triggered_rules`.

**3. Async enrichment** — `flink_app/dynamodb_enrichment.py`
`AsyncDynamoDBEnrichmentFunction` fires two concurrent aiobotocore requests per record: customer profile (`*-customer-profiles` table) and 24-hour history (`*-transaction-history` table, `user-time-index` GSI). On failure it emits the un-enriched record rather than dropping it.

**4. Async ML inference** — `flink_app/sagemaker_inference.py`
`AsyncSageMakerInferenceFunction` calls a serial-pipeline SageMaker endpoint (XGBoost → Autoencoder containers) with a hard 50 ms timeout. The 20-element feature vector is built by `feature_engineering.build_feature_vector()` — **the column order in this function must stay in sync with `ml_model/model.py:FEATURE_COLUMNS`**. Ensemble: `0.65 × xgboost_score + 0.35 × autoencoder_score`.

**5. Response** — `lambda_function/fraud_response.py`
Triggered by the `*-fraud-alerts` Kinesis stream. Performs three actions per record: (a) idempotent DynamoDB `put_item` with `attribute_not_exists` guard, (b) card lock API call (stub — replace with real issuer API), (c) SNS publish. Returns `batchItemFailures` so Kinesis ESM retries only the failed sequence numbers; the Flink router and Lambda independently re-check the threshold as defense in depth.

## Critical Coupling Points

- **Feature vector column order** — `flink_app/feature_engineering.py:build_feature_vector()` and `ml_model/model.py:FEATURE_COLUMNS` must list columns in the same order. Mismatches cause silent score corruption, not errors.
- **Fraud score threshold** — defined as Terraform variable `fraud_score_threshold` (default `0.85`) and injected into both the Flink app (via property group) and Lambda (via env var `FRAUD_SCORE_THRESHOLD`). Change it in `variables.tf`; `terraform apply` propagates it everywhere.
- **SageMaker `CONTAINER_MODE`** — `ml_model/inference.py` serves both models from the same file, switching behaviour on the `CONTAINER_MODE` env var (`"xgboost"` or `"autoencoder"`). The Terraform `sagemaker.tf` sets this per container in the serial pipeline definition.
- **Flink packaging** — `scripts/deploy.sh` zips `flink_app/*.py` plus all pip-installed dependencies into `flink_app/dist/fraud_detection_app.zip`. The Terraform `flink.tf` uploads this zip to S3 and references it by MD5 etag; always rebuild the zip before `terraform apply` if Python files changed.

## Naming Convention

All AWS resources are prefixed `{project_name}-{environment}` (e.g., `fraud-detection-prod-transactions`). The `local.prefix` Terraform local resolves this; use `terraform output` to get exact names rather than constructing them manually.

## ML Model Notes

The autoencoder is trained **only on legitimate transactions** (`y == 0`). Reconstruction error is normalised against the p95 threshold computed at training time (`model_metadata.json:ae_threshold`). Re-training after significant traffic pattern changes (new geographies, new merchant categories) is expected; run `ml_model/deploy.py --skip-training --model-data-uri <s3-uri>` to re-deploy without retraining.

XGBoost uses `scale_pos_weight ≈ 49` (negatives/positives ratio for 2% fraud rate). Adjust this if the dataset fraud rate changes significantly.
