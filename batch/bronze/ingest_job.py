"""Bronze job: store every message of bluesky.raw, unchanged, in the Delta table LAKE/bronze/events.

Run inside the shared Spark image (see infra/spark/README.md), from the repository root:

    python -m batch.bronze.ingest_job --lake /workspace/data/lake \\
        --checkpoint /workspace/data/checkpoints/bronze

Kafka keeps 6 hours: leave the job running, or run it with --available-now more often than that.
If Kafka has already deleted the next events, the job fails rather than skipping them silently.

The checkpoint and the Delta log together store each Kafka message exactly once, also after a
restart. Messages that A sent twice are stored twice: removing duplicates is the work of silver.
A checkpoint belongs to one lake.

Nothing is filtered or parsed: likes, follows, account events and malformed messages stay here, and
only C reads this table.
"""
import argparse
import json
import os
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.session import create_session

TOPIC = "bluesky.raw"
TABLE = "bronze/events"  # inside LAKE
TRIGGER = "5 minutes"  # one set of files per trigger: shorter means many small files
DATE = "event_date"  # partition


def to_bronze(raw: DataFrame) -> DataFrame:
    """Return `value` as text, unchanged, and the UTC day of its `time_us`.

    The day is event time, so loading saved events gives the same partitions as the live stream.
    It is null for a message without a readable `time_us`, which is stored all the same.
    """
    value = F.col("value").cast("string")
    time_us = F.get_json_object(value, "$.time_us").cast("bigint")
    return raw.select(value.alias("value"), F.to_date(F.timestamp_micros(time_us)).alias(DATE))


def read_raw(spark: SparkSession, servers: str) -> DataFrame:
    """Stream bluesky.raw from its start; a known checkpoint continues from its position."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Store bluesky.raw in LAKE/bronze/events.")
    parser.add_argument("--lake", required=True, help="folder of the Delta tables")
    parser.add_argument("--checkpoint", required=True,
                        help="folder of the reading position. It belongs to one lake")
    parser.add_argument("--bootstrap-servers",
                        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--available-now", action="store_true",
                        help="store what Kafka holds now, then stop")
    args = parser.parse_args()
    trigger = {"availableNow": True} if args.available_now else {"processingTime": TRIGGER}

    with TemporaryDirectory() as warehouse:
        spark = create_session("bronze-ingest", warehouse)
        try:
            query = (
                to_bronze(read_raw(spark, args.bootstrap_servers))
                .writeStream.queryName("bronze_events").format("delta").partitionBy(DATE)
                .option("checkpointLocation", args.checkpoint)
                .trigger(**trigger)
                .start(f"{args.lake}/{TABLE}")
            )
            last, stopped = -1, False
            while not stopped:
                stopped = query.awaitTermination(10)
                for progress in query.recentProgress:
                    report = json.loads(progress.json)
                    # Spark also reports triggers that found nothing to read.
                    if report["batchId"] > last and report["numInputRows"]:
                        print(json.dumps({"batch_id": report["batchId"],
                                          "stored": report["numInputRows"]}), flush=True)
                        last = report["batchId"]
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
