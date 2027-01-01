"""Publish live_posts: replace the Delta table LAKE/speed/live_posts with the posts of a state.

Each call is one Delta commit, so a reader sees the previous snapshot or the new one, never a mix.
Files of replaced snapshots stay on disk until VACUUM removes them, which this module never runs:
see "Clean up old snapshots" in speed/README.md.
"""
from pyspark.sql import DataFrame

from speed.aggregation import live_posts

TABLE = "speed/live_posts"  # inside LAKE
RETENTION = "interval 1 days"  # how long VACUUM keeps the files of a replaced snapshot


def write_live_posts(state: DataFrame, lake: str, transaction: dict[str, str] | None = None) -> None:
    """Replace the whole table, also when no post qualifies: the table is then empty.

    `state` is a result of merge_events, in a UTC session with the Delta extension. Spark reads it
    several times, so it must be stored or checkpointed. There must be only one writer.

    `transaction` holds the Delta options txnAppId and txnVersion. Delta then ignores the call if
    that application has already published this version or a later one.
    """
    (
        live_posts(state).write.format("delta").mode("overwrite")
        # Delta uses this only when the write creates the table.
        .option("delta.deletedFileRetentionDuration", RETENTION)
        .options(**(transaction or {}))
        .save(f"{lake}/{TABLE}")
    )
