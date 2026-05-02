"""
Asynchronous SageMaker inference function.

Calls the serial-pipeline endpoint (XGBoost → Autoencoder) and attaches
both the ensemble fraud probability and the per-model scores to the record.
The combined score drives the routing decision in FraudDecisionRouter.

Latency budget: this call must complete within ~50 ms to preserve the
overall sub-100 ms end-to-end SLA.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Optional

import aiobotocore.session
from pyflink.datastream.functions import AsyncFunction, ResultFuture

from feature_engineering import build_feature_vector

log = logging.getLogger(__name__)

# How to combine the two model scores into a single risk signal.
# Weighted average gives XGBoost (supervised) more influence while letting
# the autoencoder reconstruction error surface novel attack patterns.
XGBOOST_WEIGHT    = 0.65
AUTOENCODER_WEIGHT = 0.35


class AsyncSageMakerInferenceFunction(AsyncFunction):
    """
    Non-blocking SageMaker endpoint invocation via aiobotocore.
    Expects the endpoint to return a JSON body:
        {
          "xgboost_score": 0.93,
          "autoencoder_score": 0.71,
          "reconstruction_error": 0.42
        }
    """

    def __init__(self, endpoint_name: str, region: str):
        self.endpoint_name = endpoint_name
        self.region        = region
        self._session: Optional[aiobotocore.session.AioSession] = None
        self._loop:   Optional[asyncio.AbstractEventLoop] = None

    def open(self, runtime_context) -> None:
        self._loop    = asyncio.new_event_loop()
        self._session = aiobotocore.session.AioSession()

    def close(self) -> None:
        if self._loop and not self._loop.is_closed():
            self._loop.close()

    def _build_payload(self, record: dict) -> bytes:
        feature_vector = build_feature_vector(record)
        payload = {
            "transaction_id": record.get("transaction_id"),
            "features": feature_vector,
            # Pass rule signals as context — the model can use them as features
            "rule_signals": {
                "high_amount":      record.get("rule_high_amount", False),
                "velocity":         record.get("rule_velocity", False),
                "location_anomaly": record.get("rule_location_anomaly", False),
                "duplicate":        record.get("rule_duplicate", False),
            },
        }
        return json.dumps(payload).encode("utf-8")

    async def _invoke(self, record: dict) -> dict:
        async with self._session.create_client(
            "sagemaker-runtime", region_name=self.region
        ) as client:
            response = await client.invoke_endpoint(
                EndpointName=self.endpoint_name,
                ContentType="application/json",
                Accept="application/json",
                Body=self._build_payload(record),
            )
            body = await response["Body"].read()
            result = json.loads(body)

        xgb_score = float(result.get("xgboost_score", 0.0))
        ae_score  = float(result.get("autoencoder_score", 0.0))
        ensemble  = round(
            XGBOOST_WEIGHT * xgb_score + AUTOENCODER_WEIGHT * ae_score, 4
        )

        record["ml_xgboost_score"]       = xgb_score
        record["ml_autoencoder_score"]   = ae_score
        record["ml_reconstruction_error"]= float(result.get("reconstruction_error", 0.0))
        record["ml_fraud_score"]         = ensemble
        return record

    def async_invoke(self, record: dict, result_future: ResultFuture) -> None:
        async def _run():
            try:
                scored = await self._invoke(record)
                result_future.complete([scored])
            except Exception as exc:
                log.error("SageMaker inference error for tx %s: %s",
                          record.get("transaction_id"), exc)
                # Degrade gracefully — pass record without ML score;
                # rule signals alone can still trigger a fraud decision.
                record["ml_fraud_score"]       = 0.0
                record["ml_inference_error"]   = str(exc)
                result_future.complete([record])

        self._loop.run_until_complete(_run())
