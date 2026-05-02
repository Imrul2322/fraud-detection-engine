"""
SageMaker Training Job launcher and model deployment script.

Run once to:
  1. Upload training data to S3
  2. Launch a SageMaker Training Job for XGBoost + Autoencoder
  3. Register model artifacts
  4. Deploy the serial inference pipeline endpoint

Usage:
    python deploy.py \
        --data-path ./data/transactions.parquet \
        --s3-bucket fraud-detection-prod-app-artifacts-<account-id> \
        --region us-east-1 \
        --role-arn arn:aws:iam::<account>:role/fraud-detection-prod-sagemaker-role
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import tarfile
import tempfile
from pathlib import Path

import boto3
import sagemaker
from sagemaker.estimator import Estimator
from sagemaker.model import Model
from sagemaker.pipeline import PipelineModel
from sagemaker.serializers import JSONSerializer
from sagemaker.deserializers import JSONDeserializer

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

XGB_IMAGE_URI  = None  # resolved at runtime from SageMaker container registry
AE_IMAGE_URI   = None


def upload_training_data(s3_client, data_path: str, bucket: str, prefix: str) -> str:
    key = f"{prefix}/train/transactions.parquet"
    log.info("Uploading training data → s3://%s/%s", bucket, key)
    s3_client.upload_file(data_path, bucket, key)
    return f"s3://{bucket}/{key}"


def package_source_dir(source_dir: str) -> str:
    """Create a tar.gz of the ml_model source directory for SageMaker."""
    tmp = tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False)
    with tarfile.open(tmp.name, "w:gz") as tar:
        tar.add(source_dir, arcname=".")
    return tmp.name


def launch_training_job(
    session: sagemaker.Session,
    role_arn: str,
    training_data_uri: str,
    output_bucket: str,
    output_prefix: str,
    instance_type: str = "ml.m5.4xlarge",
) -> tuple[str, str]:
    """Launch training and return (xgb_model_uri, ae_model_uri)."""
    source_dir  = str(Path(__file__).parent)
    source_tar  = package_source_dir(source_dir)

    estimator = Estimator(
        image_uri=sagemaker.image_uris.retrieve(
            "xgboost", session.boto_region_name, version="1.7-1"
        ),
        role=role_arn,
        instance_count=1,
        instance_type=instance_type,
        output_path=f"s3://{output_bucket}/{output_prefix}/model-output",
        sagemaker_session=session,
        entry_point="train.py",
        source_dir=source_dir,
        hyperparameters={
            "ae-epochs":  100,
            "xgb-rounds": 500,
            "test-size":  0.15,
        },
        metric_definitions=[
            {"Name": "xgb:roc_auc",        "Regex": r'"roc_auc":\s*([\d.]+)'},
            {"Name": "xgb:avg_precision",   "Regex": r'"avg_precision":\s*([\d.]+)'},
            {"Name": "ae:threshold",         "Regex": r'Autoencoder anomaly threshold.*:\s*([\d.]+)'},
        ],
        enable_sagemaker_metrics=True,
    )

    estimator.fit({"train": training_data_uri}, wait=True, logs="All")

    model_data = estimator.model_data
    log.info("Training complete.  Model artifact: %s", model_data)
    return model_data


def deploy_pipeline_endpoint(
    session: sagemaker.Session,
    role_arn: str,
    model_data_uri: str,
    endpoint_name: str,
    region: str,
    instance_type: str = "ml.m5.xlarge",
    instance_count: int = 2,
) -> str:
    """
    Deploy a serial pipeline endpoint:
        XGBoost container → Autoencoder container
    """
    xgb_model = Model(
        model_data=model_data_uri,
        image_uri=sagemaker.image_uris.retrieve(
            "xgboost", region, version="1.7-1"
        ),
        role=role_arn,
        sagemaker_session=session,
        env={"CONTAINER_MODE": "xgboost"},
        entry_point="inference.py",
    )

    ae_model = Model(
        model_data=model_data_uri,
        # Custom TF image built from ml_model/Dockerfile.autoencoder
        image_uri=f"{session.account_id()}.dkr.ecr.{region}.amazonaws.com/fraud-autoencoder:latest",
        role=role_arn,
        sagemaker_session=session,
        env={"CONTAINER_MODE": "autoencoder"},
        entry_point="inference.py",
    )

    pipeline_model = PipelineModel(
        models=[xgb_model, ae_model],
        role=role_arn,
        sagemaker_session=session,
        name=endpoint_name,
    )

    predictor = pipeline_model.deploy(
        initial_instance_count=instance_count,
        instance_type=instance_type,
        endpoint_name=endpoint_name,
        serializer=JSONSerializer(),
        deserializer=JSONDeserializer(),
    )

    log.info("Endpoint deployed: %s", endpoint_name)
    return endpoint_name


def smoke_test(endpoint_name: str, region: str) -> None:
    """Send a synthetic record to verify the endpoint responds correctly."""
    client = boto3.client("sagemaker-runtime", region_name=region)
    payload = {
        "transaction_id": "smoke-test-001",
        "features": [100.0] + [0.0] * 19,
        "rule_signals": {
            "high_amount": False,
            "velocity": False,
            "location_anomaly": False,
            "duplicate": False,
        },
    }
    resp = client.invoke_endpoint(
        EndpointName=endpoint_name,
        ContentType="application/json",
        Accept="application/json",
        Body=json.dumps(payload).encode(),
    )
    result = json.loads(resp["Body"].read())
    log.info("Smoke test result: %s", result)
    assert "xgboost_score" in result or "autoencoder_score" in result, \
        "Unexpected response format"
    log.info("Smoke test PASSED.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-path",    required=True)
    parser.add_argument("--s3-bucket",    required=True)
    parser.add_argument("--region",       default="us-east-1")
    parser.add_argument("--role-arn",     required=True)
    parser.add_argument("--endpoint-name",default="fraud-detection-prod-fraud-model")
    parser.add_argument("--instance-type",default="ml.m5.xlarge")
    parser.add_argument("--instance-count",type=int, default=2)
    parser.add_argument("--skip-training", action="store_true",
                        help="Skip training and use existing model artifact")
    parser.add_argument("--model-data-uri", default=None)
    args = parser.parse_args()

    boto_session = boto3.Session(region_name=args.region)
    sm_session   = sagemaker.Session(boto_session=boto_session)
    s3_client    = boto_session.client("s3")

    if not args.skip_training:
        data_uri = upload_training_data(
            s3_client, args.data_path, args.s3_bucket, "training-data"
        )
        model_data_uri = launch_training_job(
            session=sm_session,
            role_arn=args.role_arn,
            training_data_uri=data_uri,
            output_bucket=args.s3_bucket,
            output_prefix="models",
        )
    else:
        assert args.model_data_uri, "--model-data-uri required with --skip-training"
        model_data_uri = args.model_data_uri

    deploy_pipeline_endpoint(
        session=sm_session,
        role_arn=args.role_arn,
        model_data_uri=model_data_uri,
        endpoint_name=args.endpoint_name,
        region=args.region,
        instance_type=args.instance_type,
        instance_count=args.instance_count,
    )

    smoke_test(args.endpoint_name, args.region)


if __name__ == "__main__":
    main()
