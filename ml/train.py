"""Train on earlier snapshots and evaluate one UTC day. Run with python -m ml.train."""

import argparse
import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.evaluate import evaluate
from ml.features import FEATURES, KEY, build_features
from ml.ranker import SETTINGS, predict, read_settings


def split_days(examples: DataFrame, day: date, outcome_hours: int) -> tuple[DataFrame, DataFrame]:
    """Exclude training snapshots whose outcomes extend into the test day."""
    start = datetime.combine(day, time.min, tzinfo=UTC)
    cutoff = start - timedelta(hours=outcome_hours)
    ts = F.col("snapshot_ts")
    return examples.where(ts < cutoff), examples.where(
        (ts >= start) & (ts < start + timedelta(days=1))
    )


def fit(features: DataFrame, window_minutes: int) -> dict:
    """Balance the two classes because only about 0.15% of the examples spread widely."""
    classes = {
        r.spread_widely: r["count"] for r in features.groupBy("spread_widely").count().collect()
    }
    if set(classes) != {True, False}:
        raise ValueError("Training requires both positive and negative examples before the cutoff")
    label = F.col("spread_widely")
    weighted = features.select(
        *FEATURES,
        label.cast("double").alias("label"),
        F.when(label, classes[False] / classes[True]).otherwise(1.0).alias("weight"),
    )
    assembled = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(weighted)
    lr = LogisticRegression(weightCol="weight", regParam=0.01, maxIter=30).fit(assembled)
    # Store named coefficients so B can score with Spark SQL and no ML runtime.
    return {
        "repost_window_minutes": window_minutes,
        "intercept": float(lr.intercept),
        "weights": dict(zip(FEATURES, map(float, lr.coefficients), strict=True)),
    }


def train_day(
    examples: DataFrame, accounts: DataFrame, day: date, settings: dict
) -> tuple[dict, DataFrame]:
    train, test = split_days(examples, day, settings["outcome_hours"])
    minutes = settings["repost_window_minutes"]

    def labelled(rows):
        return build_features(rows, accounts, minutes).join(rows.select(*KEY, "spread_widely"), KEY)

    training = labelled(train).persist()
    try:
        model = fit(training, minutes)
    finally:
        training.unpersist()
    return model, evaluate(predict(labelled(test), model))


def start_spark(inputs: dict) -> SparkSession:
    builder = SparkSession.builder.appName("post-ranker").config(
        "spark.sql.session.timeZone", "UTC"
    )
    if any(spec["format"] == "delta" for spec in inputs.values()):
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(
            builder.config(
                "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
            ).config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    return builder.getOrCreate()


def documents(metrics: DataFrame) -> list[dict]:
    # Format UTC in Spark, before collect() converts timestamps to the host time zone.
    rows = metrics.withColumn(
        "snapshot_ts", F.date_format("snapshot_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )
    return [
        {"_index": "model_eval", "_id": f"{r.snapshot_ts}_{r.ranking}", "_source": r.asDict()}
        for r in rows.orderBy("snapshot_ts", "ranking").collect()
    ]


def main(args):
    settings = read_settings(args.settings)
    lake = Path(settings["lake"])
    inputs = {key: settings["inputs"][key] for key in ("training_examples", "accounts")}
    spark = start_spark(inputs)

    def read(name):
        spec = inputs[name]
        return spark.read.format(spec["format"]).load(str(lake / spec["path"]))

    try:
        model, metrics = train_day(
            read("training_examples"), read("accounts"), args.test_day, settings
        )
        actions = documents(metrics)
    finally:
        spark.stop()

    if not actions:
        raise SystemExit("No test snapshots on this UTC day. No model published.")
    directory = lake / "models" / "post_ranker" / args.test_day.isoformat()
    directory.mkdir(parents=True, exist_ok=True)
    temp = directory / "model.json.tmp"
    temp.write_text(json.dumps(model, allow_nan=False, indent=2), encoding="utf-8")
    temp.replace(directory / "model.json")
    print(f"Saved model to {directory}")
    for action in actions:
        print(json.dumps(action["_source"]))
    if args.elasticsearch:
        from elasticsearch import Elasticsearch
        from elasticsearch.helpers import bulk

        with Elasticsearch(args.elasticsearch) as es:
            if not es.indices.exists(index="model_eval"):
                raise SystemExit("Run infra/up.sh to create model_eval before publishing")
            bulk(es, actions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-day", required=True, type=date.fromisoformat, metavar="YYYY-MM-DD")
    parser.add_argument("--settings", type=Path, default=SETTINGS)
    parser.add_argument("--elasticsearch", help="Publish metrics to this URL if supplied")
    main(parser.parse_args())
