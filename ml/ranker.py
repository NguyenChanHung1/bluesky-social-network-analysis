"""Scoring API for the radar job. Only Spark SQL is needed to use a trained model."""

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ml.features import FEATURES, build_features, post_features

SETTINGS = Path(__file__).resolve().parents[1] / "conf" / "settings.yaml"


def read_settings(path: Path = SETTINGS) -> dict:
    import yaml

    return yaml.safe_load(path.read_text(encoding="utf-8"))


def predict(features: DataFrame, model: dict) -> DataFrame:
    """Score with the logistic regression margin, which preserves probability order."""
    weights = model["weights"]
    if set(weights) != set(FEATURES):
        raise ValueError("Model features differ from ml/features.py. Retrain the model.")
    margin = sum((F.col(k) * weights[k] for k in FEATURES), F.lit(model["intercept"]))
    return features.withColumn("score", margin.cast("double"))


def score(posts: DataFrame, accounts: DataFrame, model_dir: str) -> DataFrame:
    """Score one live snapshot. Missing model files select the fastest baseline."""
    try:
        model = json.loads((Path(model_dir) / "model.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        features = post_features(posts, read_settings()["repost_window_minutes"])
        return features.select("post_uri", F.col("reposts_30m").cast("double").alias("score"))

    features = build_features(posts, accounts, model["repost_window_minutes"])
    return predict(features, model).select("post_uri", "score")
