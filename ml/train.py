"""Train on earlier snapshots and evaluate one UTC day. Run with python -m ml.train."""

import argparse
import json
import os
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pyspark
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


def start_spark(inputs: dict, warehouse: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName("post-ranker")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", Path(warehouse).as_uri())
    )
    if any(spec["format"] == "delta" for spec in inputs.values()):
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        # The shared Spark image ships the jars. Only plain pip installs need Maven.
        jars = Path(os.environ.get("SPARK_HOME", Path(pyspark.__file__).parent)) / "jars"
        if not (any(jars.glob("delta-spark_*.jar")) and any(jars.glob("delta-storage-*.jar"))):
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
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


def publish_model(lake: Path, day: date, model: dict) -> Path:
    """Expose a complete model to the radar, including on the first run of a day."""
    payload = json.dumps(model, allow_nan=False, indent=2)
    root = lake / "models" / "post_ranker"
    root.mkdir(parents=True, exist_ok=True)
    directory = root / day.isoformat()
    # B selects the newest dated directory. Stage on the same filesystem under
    # a name B ignores, then rename the whole day or replace a same-day model.
    with TemporaryDirectory(dir=root, prefix=".pending-") as temp:
        staged = Path(temp) / directory.name
        staged.mkdir()
        model_file = staged / "model.json"
        model_file.write_text(payload, encoding="utf-8")
        if directory.is_dir():
            model_file.replace(directory / "model.json")
        else:
            staged.rename(directory)
    return directory


def main(args):
    settings = read_settings(args.settings)
    lake = Path(settings["lake"])
    inputs = {key: settings["inputs"][key] for key in ("training_examples", "accounts")}

    # Compose mounts the repository read-only. Keep Spark's warehouse outside it.
    with TemporaryDirectory() as warehouse, start_spark(inputs, warehouse) as spark:

        def read(name):
            spec = inputs[name]
            return spark.read.format(spec["format"]).load(str(lake / spec["path"]))

        model, metrics = train_day(
            read("training_examples"), read("accounts"), args.test_day, settings
        )
        actions = documents(metrics)

    if not actions:
        raise SystemExit("No test snapshots on this UTC day. No model published.")
    directory = publish_model(lake, args.test_day, model)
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


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-day", required=True, type=date.fromisoformat, metavar="YYYY-MM-DD")
    parser.add_argument("--settings", type=Path, default=SETTINGS)
    parser.add_argument(
        "--elasticsearch",
        nargs="?",
        const=os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200"),
        metavar="URL",
        help="Publish metrics to URL (defaults to ELASTICSEARCH_URL or http://localhost:9200)",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    main(parse_args())
