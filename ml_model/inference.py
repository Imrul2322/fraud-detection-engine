"""
SageMaker inference handler — deployed inside the container.

SageMaker calls:
    model_fn()        → load model artifacts once at container startup
    input_fn()        → deserialise raw HTTP request bytes
    predict_fn()      → run inference
    output_fn()       → serialise prediction to HTTP response bytes
"""

from __future__ import annotations

import json
import logging
import os
import pickle
from pathlib import Path
from typing import Any

import numpy as np

log = logging.getLogger(__name__)

# SageMaker mounts the model artifact at /opt/ml/model
MODEL_DIR = os.environ.get("SM_MODEL_DIR", "/opt/ml/model")

# Injected by the serial pipeline — indicates which stage this container is
CONTAINER_MODE = os.environ.get("CONTAINER_MODE", "xgboost")  # "xgboost" | "autoencoder"


def model_fn(model_dir: str) -> dict:
    """Load all artifacts needed for inference."""
    model_dir = Path(model_dir)
    artifacts: dict[str, Any] = {}

    with open(model_dir / "scaler.pkl", "rb") as f:
        artifacts["scaler"] = pickle.load(f)

    with open(model_dir / "model_metadata.json") as f:
        artifacts["metadata"] = json.load(f)

    if CONTAINER_MODE == "xgboost":
        import xgboost as xgb
        model = xgb.XGBClassifier()
        model.load_model(str(model_dir / "xgboost_model.json"))
        artifacts["model"] = model
        log.info("XGBoost model loaded.")

    elif CONTAINER_MODE == "autoencoder":
        import tensorflow as tf
        model = tf.keras.models.load_model(str(model_dir / "autoencoder_model"))
        artifacts["model"]        = model
        artifacts["ae_threshold"] = artifacts["metadata"]["ae_threshold"]
        log.info("Autoencoder loaded.  Threshold=%.6f", artifacts["ae_threshold"])

    return artifacts


def input_fn(request_body: bytes, content_type: str) -> dict:
    if content_type != "application/json":
        raise ValueError(f"Unsupported content type: {content_type}")
    return json.loads(request_body)


def predict_fn(data: dict, artifacts: dict) -> dict:
    scaler   = artifacts["scaler"]
    model    = artifacts["model"]
    metadata = artifacts["metadata"]

    features = np.array(data["features"], dtype=np.float32).reshape(1, -1)
    features_scaled = scaler.transform(features)

    result = {
        "transaction_id": data.get("transaction_id", ""),
        "rule_signals":   data.get("rule_signals", {}),
    }

    if CONTAINER_MODE == "xgboost":
        proba = model.predict_proba(features_scaled)[0, 1]
        result["xgboost_score"] = round(float(proba), 6)

    elif CONTAINER_MODE == "autoencoder":
        reconstruction = model.predict(features_scaled, verbose=0)
        error = float(np.mean((features_scaled - reconstruction) ** 2))
        threshold = artifacts["ae_threshold"]
        # Normalise error to [0, 1] relative to calibrated threshold
        ae_score = min(1.0, error / (threshold + 1e-9))
        result["autoencoder_score"]    = round(ae_score, 6)
        result["reconstruction_error"] = round(error, 6)

    return result


def output_fn(prediction: dict, accept: str) -> tuple[bytes, str]:
    if accept not in ("application/json", "*/*"):
        raise ValueError(f"Unsupported accept type: {accept}")
    return json.dumps(prediction).encode("utf-8"), "application/json"
