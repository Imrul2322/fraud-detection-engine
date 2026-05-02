"""
Model training script — runs as a SageMaker Training Job.

Usage (local):
    python train.py --data-path ./data/transactions.parquet --output-dir ./output

Usage (SageMaker):
    Launched automatically by deploy.py.  SageMaker injects:
        SM_CHANNEL_TRAIN  →  /opt/ml/input/data/train/
        SM_MODEL_DIR      →  /opt/ml/model/
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import pickle
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    classification_report,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedKFold, train_test_split
from sklearn.preprocessing import RobustScaler

from model import (
    AutoencoderConfig,
    XGBoostConfig,
    build_autoencoder,
    build_xgboost_model,
    calibrate_threshold,
    compute_reconstruction_error,
    FEATURE_COLUMNS,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def load_data(data_path: str) -> pd.DataFrame:
    path = Path(data_path)
    if path.suffix == ".parquet":
        return pd.read_parquet(path)
    elif path.suffix == ".csv":
        return pd.read_csv(path)
    else:
        # Directory of Parquet shards
        return pd.read_parquet(path)


def preprocess(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, RobustScaler]:
    for col in FEATURE_COLUMNS:
        if col not in df.columns:
            df[col] = 0.0

    X = df[FEATURE_COLUMNS].fillna(0.0).astype(np.float32).values
    y = df["is_fraud_label"].astype(int).values

    scaler = RobustScaler()  # robust to the heavy-tailed amount distribution
    X_scaled = scaler.fit_transform(X)
    return X_scaled, y, scaler


def train_xgboost(
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    config: XGBoostConfig,
):
    model = build_xgboost_model(config)
    model.fit(
        X_train, y_train,
        eval_set=[(X_val, y_val)],
        verbose=50,
    )
    return model


def train_autoencoder(
    X_legit: np.ndarray,
    config: AutoencoderConfig,
):
    """Train autoencoder only on legitimate transactions."""
    import tensorflow as tf

    tf.random.set_seed(42)
    callbacks = [
        tf.keras.callbacks.EarlyStopping(
            monitor="val_loss",
            patience=10,
            restore_best_weights=True,
        ),
        tf.keras.callbacks.ReduceLROnPlateau(
            monitor="val_loss",
            factor=0.5,
            patience=5,
            min_lr=1e-6,
        ),
    ]

    model = build_autoencoder(config)
    model.fit(
        X_legit, X_legit,
        epochs=config.epochs,
        batch_size=config.batch_size,
        validation_split=0.1,
        callbacks=callbacks,
        verbose=1,
    )
    return model


def evaluate_xgboost(model, X_test: np.ndarray, y_test: np.ndarray) -> dict:
    y_prob = model.predict_proba(X_test)[:, 1]
    y_pred = (y_prob >= 0.5).astype(int)
    report = classification_report(y_test, y_pred, output_dict=True)
    return {
        "roc_auc":            round(roc_auc_score(y_test, y_prob), 4),
        "avg_precision":      round(average_precision_score(y_test, y_prob), 4),
        "precision_fraud":    round(report["1"]["precision"], 4),
        "recall_fraud":       round(report["1"]["recall"], 4),
        "f1_fraud":           round(report["1"]["f1-score"], 4),
        "false_positive_rate": round(
            report["0"]["recall"] - 1 + report["0"]["precision"], 4
        ),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-path",   default=os.environ.get("SM_CHANNEL_TRAIN", "./data"))
    parser.add_argument("--output-dir",  default=os.environ.get("SM_MODEL_DIR",     "./output"))
    parser.add_argument("--test-size",   type=float, default=0.15)
    parser.add_argument("--val-size",    type=float, default=0.10)
    parser.add_argument("--ae-epochs",   type=int,   default=100)
    parser.add_argument("--xgb-rounds",  type=int,   default=500)
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    log.info("Loading data from %s", args.data_path)
    df = load_data(args.data_path)
    log.info("Dataset shape: %s  Fraud rate: %.3f%%", df.shape, df["is_fraud_label"].mean() * 100)

    X, y, scaler = preprocess(df)

    X_train_full, X_test, y_train_full, y_test = train_test_split(
        X, y, test_size=args.test_size, stratify=y, random_state=42
    )
    X_train, X_val, y_train, y_val = train_test_split(
        X_train_full, y_train_full,
        test_size=args.val_size / (1 - args.test_size),
        stratify=y_train_full,
        random_state=42,
    )

    # ── XGBoost ───────────────────────────────────────────────────────────────
    log.info("Training XGBoost classifier …")
    xgb_config = XGBoostConfig(n_estimators=args.xgb_rounds)
    xgb_model  = train_xgboost(X_train, y_train, X_val, y_val, xgb_config)

    xgb_metrics = evaluate_xgboost(xgb_model, X_test, y_test)
    log.info("XGBoost metrics: %s", xgb_metrics)

    # ── Autoencoder ───────────────────────────────────────────────────────────
    log.info("Training autoencoder on legitimate transactions only …")
    X_legit = X_train[y_train == 0]
    ae_config = AutoencoderConfig(epochs=args.ae_epochs)
    ae_model  = train_autoencoder(X_legit, ae_config)

    legit_errors  = compute_reconstruction_error(ae_model, X_legit)
    ae_threshold  = calibrate_threshold(
        legit_errors,
        ae_config.reconstruction_threshold_percentile,
    )
    log.info("Autoencoder anomaly threshold (p%.0f): %.6f",
             ae_config.reconstruction_threshold_percentile, ae_threshold)

    # ── Persist artifacts ─────────────────────────────────────────────────────
    xgb_model.save_model(str(output_dir / "xgboost_model.json"))
    ae_model.save(str(output_dir / "autoencoder_model"))

    with open(output_dir / "scaler.pkl", "wb") as f:
        pickle.dump(scaler, f)

    metadata = {
        "feature_columns":    FEATURE_COLUMNS,
        "xgb_metrics":        xgb_metrics,
        "ae_threshold":       ae_threshold,
        "ae_threshold_pct":   ae_config.reconstruction_threshold_percentile,
        "training_samples":   int(len(X_train)),
        "fraud_rate":         float(y_train.mean()),
    }
    with open(output_dir / "model_metadata.json", "w") as f:
        json.dump(metadata, f, indent=2)

    log.info("Artifacts saved to %s", output_dir)
    log.info("Training complete.")


if __name__ == "__main__":
    main()
