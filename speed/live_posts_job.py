"""Speed job: read bluesky.raw with Structured Streaming and publish live_posts every 5 minutes.

Run inside the shared Spark image (see speed/README.md), from the repository root:

    python -m speed.live_posts_job --lake /workspace/data/lake \\
        --checkpoint /workspace/data/checkpoints/live_posts

One JSON line is printed per micro-batch, with its counts and Kafka offsets. Without --lake the
events are only counted. Use another checkpoint for that: the events it has read are not stored.

Each micro-batch with input, even if all of it is filtered out:

1. appends its posts and reposts to the Delta table LAKE/speed/recent_events;
2. rebuilds the state from that table, and replaces live_posts;
3. removes from recent_events the hours that can no longer matter.

After a failure at any point, Spark runs the same micro-batch again, with the same Kafka offsets. Both
writes carry the identity of the checkpoint and the number of the micro-batch, so Delta ignores the
ones already done. Step 3 only removes events that merge_events would drop, so it can be repeated.

A checkpoint and its recent_events table belong together. The job stops if one is missing, older or
from another run, instead of publishing from an incomplete history. To start again, use a new
checkpoint and a lake without recent_events: Kafka still holds the last 6 hours.

Files removed from the tables stay on disk until VACUUM, which this job never runs.
"""
import argparse
import json
import os
import sys
from collections.abc import Callable
from tempfile import TemporaryDirectory

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from speed.event_parser import parse_events
from speed.post_state import HISTORY, merge_events
from speed.snapshot import RETENTION, write_live_posts

TOPIC = "bluesky.raw"
TRIGGER = "5 minutes"  # time between live snapshots, PLAN.md section 7
EVENTS = "speed/recent_events"  # inside LAKE; private to this job
HOUR = "event_hour"  # partition of EVENTS: hours since 1970, from event_ts
HOUR_US = 3_600_000_000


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


def _checkpoint_id(spark: SparkSession, checkpoint: str) -> str:
    """The identity Spark gives a checkpoint when it creates it, before the first micro-batch."""
    lines = spark.read.text(f"{checkpoint}/metadata").collect()
    return json.loads("".join(line.value for line in lines))["id"]


def check_history(spark: SparkSession, lake: str, transaction: dict[str, str]) -> None:
    """Stop unless EVENTS holds exactly the micro-batches before this one, and possibly this one."""
    path = f"{lake}/{EVENTS}"
    app, batch_id = transaction["txnAppId"], int(transaction["txnVersion"])
    last = None
    if DeltaTable.isDeltaTable(spark, path):
        # Each append describes itself. Only cleanups can come after the last one.
        appends = (
            DeltaTable.forPath(spark, path).history(50)
            .where("operation = 'WRITE' AND userMetadata IS NOT NULL")
            .orderBy(F.desc("version")).limit(1).collect()
        )
        last = json.loads(appends[0].userMetadata) if appends else {}
    elif batch_id == 0:
        return
    allowed = [{"txnAppId": app, "txnVersion": str(number)}
               for number in (batch_id - 1, batch_id) if number >= 0]
    if last not in allowed:
        raise RuntimeError(
            f"incomplete history: micro-batch {batch_id} of {app} cannot follow {last} in {path}. "
            "Use the lake that belongs to this checkpoint, or a new checkpoint and a lake "
            f"without {EVENTS}")


def append_events(batch: DataFrame, lake: str, transaction: dict[str, str]) -> None:
    """Store the events of a micro-batch. Delta ignores the call if they are already stored."""
    (
        batch.withColumn(HOUR, F.expr(f"unix_micros(event_ts) div {HOUR_US}"))
        .write.format("delta").mode("append").partitionBy(HOUR)
        .option("delta.deletedFileRetentionDuration", RETENTION)
        .option("userMetadata", json.dumps(transaction))
        .options(**transaction)
        .save(f"{lake}/{EVENTS}")
    )


def read_state(spark: SparkSession, lake: str) -> DataFrame:
    """The state of post_state.py, from every event stored so far."""
    return merge_events(None, spark.read.format("delta").load(f"{lake}/{EVENTS}").drop(HOUR))


def prune_events(spark: SparkSession, lake: str) -> None:
    """Remove the whole hours that ended before the oldest marker. No data file is rewritten.

    merge_events ignores these events, now and later, because its clock never goes back.
    """
    table = DeltaTable.forPath(spark, f"{lake}/{EVENTS}")
    limits = table.toDF().agg(
        F.min(HOUR).alias("oldest"),
        F.expr(f"unix_micros(max(event_ts) - {HISTORY}) div {HOUR_US}").alias("keep_from"),
    ).first()
    if limits.oldest is not None and limits.oldest < limits.keep_from:
        table.delete(F.col(HOUR) < limits.keep_from)


def store_and_publish(spark: SparkSession, lake: str,
                      checkpoint: str) -> Callable[[DataFrame, int], None]:
    """Return the function for start_query that stores a micro-batch and publishes live_posts."""

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        transaction = {"txnAppId": f"live_posts-{_checkpoint_id(spark, checkpoint)}",
                       "txnVersion": str(batch_id)}
        batch.persist()
        try:
            # Read the input once, completely, even if Delta then ignores the append: the counts of
            # parse_and_count depend on it.
            batch.count()
            check_history(spark, lake, transaction)
            append_events(batch, lake, transaction)
        finally:
            batch.unpersist()

        state = read_state(spark, lake).persist()
        try:
            write_live_posts(state, lake, transaction)
        finally:
            state.unpersist()
        prune_events(spark, lake)

    return write_batch


def _discard(batch: DataFrame, _batch_id: int) -> None:
    batch.write.format("noop").mode("overwrite").save()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read bluesky.raw and publish live_posts.")
    parser.add_argument("--checkpoint", required=True,
                        help="folder of the reading position. It belongs to one lake: never use it "
                             "with another one, or both with and without --lake")
    parser.add_argument("--lake", help="folder of the Delta tables. Without it, events are only "
                                       "counted, and nothing is stored or published")
    parser.add_argument("--bootstrap-servers",
                        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--available-now", action="store_true",
                        help="read what Kafka holds now, then stop")
    args = parser.parse_args()
    if args.lake is None:
        print("warning: no --lake, so events are counted but not stored. Do not use this checkpoint "
              "with --lake later", file=sys.stderr, flush=True)

    with TemporaryDirectory() as warehouse:
        spark = create_session(warehouse)
        try:
            events = parse_and_count(read_raw(spark, args.bootstrap_servers))
            write_batch = (_discard if args.lake is None
                           else store_and_publish(spark, args.lake, args.checkpoint))
            query = start_query(events, args.checkpoint, write_batch, args.available_now)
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
