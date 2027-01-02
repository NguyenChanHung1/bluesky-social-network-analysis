"""Build the tables `posts` and `reposts` (PLAN.md, Output of C) from the events of the history.

No I/O. Both functions take the result of parse_events and give the final state of the whole
history. It depends only on the events and their own time, never on the order of the rows.

- A delete removes what happened to the record before it, or at the same microsecond. Only a later
  create publishes the record again, as a new one.
- Only a create publishes a post. Updates replace its content, never created_at.
- Updates of reposts are ignored. An account counts once per post, at its first repost left.
- Nothing else is filtered: adult posts, authors reposting themselves and reposts of posts that are
  missing or deleted stay. Readers of the tables decide.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CONTENT = ["text", "lang", "reply_to_did", "quote_of_did"]


def _records(events: DataFrame, event_type: str) -> DataFrame:
    """Creates and updates of one type of record that are later than its last delete."""
    record = Window.partitionBy("did", "rkey")
    deleted_at = F.max(F.when(F.col("operation") == "delete", F.col("event_ts"))).over(record)
    return (
        events.where(F.col("event_type") == event_type)
        .withColumn("deleted_at", deleted_at)
        .where(F.col("deleted_at").isNull() | (F.col("event_ts") > F.col("deleted_at")))
        .drop("deleted_at")
    )


def build_posts(events: DataFrame) -> DataFrame:
    """Return one row per post that still exists, with its latest content."""
    record = Window.partitionBy("did", "rkey")
    created_at = F.min(F.when(F.col("operation") == "create", F.col("event_ts"))).over(record)
    # The fields after event_ts only decide between versions of the same microsecond.
    version = F.struct("event_ts", (F.col("operation") == "update").alias("is_update"),
                       "is_adult", *CONTENT)
    return (
        _records(events, "post")
        .withColumn("created_at", created_at)
        # Also drops the posts without a create, whose created_at is null.
        .where(F.col("event_ts") >= F.col("created_at"))
        .groupBy("post_uri", "author_did", "created_at")
        .agg(F.max(version).alias("latest"))
        .select("post_uri", "author_did", "created_at",
                *[f"latest.{name}" for name in CONTENT], "latest.is_adult")
    )


def build_reposts(events: DataFrame) -> DataFrame:
    """Return one row per post and account that reposts it, at the time of the first repost."""
    # At the same microsecond, prefer the repost that says where it came from.
    first = F.struct("event_ts", F.col("via_did").isNull().alias("no_via"), "via_did")
    return (
        _records(events, "repost")
        .where(F.col("operation") == "create")
        .groupBy("post_uri", "author_did", "did")
        .agg(F.min(first).alias("first"))
        .select("post_uri", "author_did", "did", F.col("first.event_ts").alias("ts"),
                "first.via_did")
    )
