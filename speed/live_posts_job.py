"""Speed job: read bluesky.raw with Structured Streaming and parse the posts and reposts.

For now the parsed events are only counted: storing them and writing live_posts come next. Run inside
the shared Spark image (see speed/README.md), from the repository root:

    python -m speed.live_posts_job --checkpoint /workspace/data/checkpoints/live_posts_source

One JSON line is printed per micro-batch, with its counts and Kafka offsets.
"""
import argparse
import json
import os
from collections.abc import Callable
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from speed.event_parser import parse_events

TOPIC = "bluesky.raw"
TRIGGER = "5 minutes"  # time between live snapshots, PLAN.md section 7


def create_session(warehouse: str) -> SparkSession:
    """`warehouse` must be writable, unlike the default, which is inside the repository."""
    return (
        SparkSession.builder.appName("live-posts")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def read_raw(spark: SparkSession, servers: str) -> DataFrame:
    """Stream bluesky.raw. `earliest` only applies to a new checkpoint: Kafka keeps 6 hours, which
    covers the 3 hours the job needs. Otherwise the query continues from its checkpoint, and fails
    if Kafka has already deleted the next events, rather than skipping them silently.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
    )


def parse_and_count(raw: DataFrame) -> DataFrame:
    """Parse the messages, counting them before and after while they flow, with no second read.

    The counts are right only if each micro-batch is computed once: a foreachBatch function that
    uses its batch several times must persist it first.
    """
    received = raw.observe("received", F.count(F.lit(1)).alias("messages"))
    return parse_events(received).observe("accepted", F.count(F.lit(1)).alias("events"))


def start_query(events: DataFrame, checkpoint: str, write_batch: Callable[[DataFrame, int], None],
                available_now: bool = False) -> StreamingQuery:
    """Pass each micro-batch to `write_batch`. With `available_now`, stop at the current end."""
    trigger = {"availableNow": True} if available_now else {"processingTime": TRIGGER}
    return (
        events.writeStream.queryName("live_posts")
        .option("checkpointLocation", checkpoint)
        .trigger(**trigger)
        .foreachBatch(write_batch)
        .start()
    )


def batch_counts(query: StreamingQuery, after: int = -1) -> list[dict]:
    """Counts and offsets of the recent micro-batches whose number is greater than `after`.

    Offsets are given per partition; the end is exclusive. `start_offsets` can be None for the first
    batch of a checkpoint, when Spark only reports the end.
    """
    counts = []
    for progress in query.recentProgress:
        report = json.loads(progress.json)
        metrics = report.get("observedMetrics") or {}
        # Spark also reports triggers that found nothing to read.
        if report["batchId"] <= after or "received" not in metrics:
            continue
        [source] = report["sources"]
        received = metrics["received"]["messages"]
        accepted = metrics["accepted"]["events"]
        counts.append({
            "batch_id": report["batchId"],
            "received": received,
            "accepted": accepted,
            "filtered": received - accepted,
            "start_offsets": (source["startOffset"] or {}).get(TOPIC),
            "end_offsets": source["endOffset"][TOPIC],
        })
    return counts


def _discard(batch: DataFrame, _batch_id: int) -> None:
    batch.write.format("noop").mode("overwrite").save()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read bluesky.raw and count posts and reposts.")
    parser.add_argument("--checkpoint", required=True,
                        help="folder of the reading position. Events read so far are not stored, so "
                             "do not reuse it for a version of this job that stores them")
    parser.add_argument("--bootstrap-servers",
                        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--available-now", action="store_true",
                        help="read what Kafka holds now, then stop")
    args = parser.parse_args()

    with TemporaryDirectory() as warehouse:
        spark = create_session(warehouse)
        try:
            events = parse_and_count(read_raw(spark, args.bootstrap_servers))
            query = start_query(events, args.checkpoint, _discard, args.available_now)
            last, stopped = -1, False
            while not stopped:
                stopped = query.awaitTermination(10)
                for counts in batch_counts(query, after=last):
                    print(json.dumps(counts), flush=True)
                    last = counts["batch_id"]
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
