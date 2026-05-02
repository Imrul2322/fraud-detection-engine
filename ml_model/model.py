"""
Hybrid fraud detection model:
  • XGBoost  — supervised classifier trained on labelled fraud samples
  • Autoencoder — unsupervised anomaly detector trained on legitimate traffic

Both models are packaged separately as SageMaker containers and deployed
behind a serial inference pipeline endpoint.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Optional

import numpy as np

log = logging.getLogger(__name__)

# Column order must match feature_engineering.build_feature_vector()
FEATURE_COLUMNS = [
    "amount",
    "rule_high_amount",
    "rule_velocity",
    "rule_location_anomaly",
    "rule_duplicate",
    "triggered_rule_count",
    "velocity_window_count",
    "max_location_delta_km",
    "duplicate_count",
    "avg_transaction_amount",
    "std_transaction_amount",
    "risk_score_baseline",
    "transaction_count_30d",
    "unique_merchants_30d",
    "international_tx_ratio",
    "tx_count_1h",
    "tx_count_24h",
    "amount_sum_1h",
    "amount_sum_24h",
    "unique_cities_7d",
]

N_FEATURES = len(FEATURE_COLUMNS)


@dataclass
class XGBoostConfig:
    n_estimators:      int   = 500
    max_depth:         int   = 6
    learning_rate:     float = 0.05
    subsample:         float = 0.8
    colsample_bytree:  float = 0.8
    min_child_weight:  int   = 10
    scale_pos_weight:  float = 49.0   # ratio of negatives/positives for imbalanced data
    reg_alpha:         float = 0.1    # L1
    reg_lambda:        float = 1.0    # L2
    eval_metric:       str   = "aucpr"
    early_stopping_rounds: int = 30
    random_state:      int   = 42
    tree_method:       str   = "hist"
    device:            str   = "cpu"


@dataclass
class AutoencoderConfig:
    input_dim:     int         = N_FEATURES
    encoder_dims:  list[int]   = field(default_factory=lambda: [16, 8])
    latent_dim:    int         = 4
    dropout_rate:  float       = 0.1
    learning_rate: float       = 1e-3
    epochs:        int         = 100
    batch_size:    int         = 512
    reconstruction_threshold_percentile: float = 95.0


def build_xgboost_model(config: XGBoostConfig):
    """Returns a fitted-ready XGBClassifier with the project hyperparameters."""
    import xgboost as xgb
    return xgb.XGBClassifier(
        n_estimators=config.n_estimators,
        max_depth=config.max_depth,
        learning_rate=config.learning_rate,
        subsample=config.subsample,
        colsample_bytree=config.colsample_bytree,
        min_child_weight=config.min_child_weight,
        scale_pos_weight=config.scale_pos_weight,
        reg_alpha=config.reg_alpha,
        reg_lambda=config.reg_lambda,
        eval_metric=config.eval_metric,
        early_stopping_rounds=config.early_stopping_rounds,
        random_state=config.random_state,
        tree_method=config.tree_method,
        device=config.device,
        enable_categorical=False,
        n_jobs=-1,
    )


def build_autoencoder(config: AutoencoderConfig):
    """
    Returns a compiled Keras autoencoder.  Architecture:
        Input → [encoder dims] → latent → [decoder dims] → Reconstruction
    """
    import tensorflow as tf
    from tensorflow import keras

    inputs  = keras.Input(shape=(config.input_dim,), name="features")
    x       = inputs

    # Encoder
    for dim in config.encoder_dims:
        x = keras.layers.Dense(dim, activation="relu")(x)
        x = keras.layers.Dropout(config.dropout_rate)(x)

    latent = keras.layers.Dense(config.latent_dim, activation="relu", name="latent")(x)

    # Decoder (mirror of encoder)
    x = latent
    for dim in reversed(config.encoder_dims):
        x = keras.layers.Dense(dim, activation="relu")(x)
        x = keras.layers.Dropout(config.dropout_rate)(x)

    outputs = keras.layers.Dense(config.input_dim, activation="linear", name="reconstruction")(x)

    model = keras.Model(inputs=inputs, outputs=outputs, name="fraud_autoencoder")
    model.compile(
        optimizer=keras.optimizers.Adam(learning_rate=config.learning_rate),
        loss="mse",
    )
    return model


def compute_reconstruction_error(autoencoder, X: np.ndarray) -> np.ndarray:
    """Mean squared reconstruction error per sample."""
    reconstructed = autoencoder.predict(X, verbose=0)
    return np.mean((X - reconstructed) ** 2, axis=1)


def calibrate_threshold(
    reconstruction_errors: np.ndarray,
    percentile: float = 95.0,
) -> float:
    """
    Determine the anomaly threshold on the training (legitimate) distribution.
    Transactions with reconstruction error above this value are flagged.
    """
    return float(np.percentile(reconstruction_errors, percentile))
