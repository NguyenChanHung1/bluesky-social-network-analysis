"""Build training_examples: small posts at past moments, and how far each one spread next.

No I/O: the caller reads the silver tables and writes the result. The rules below match those of
live_posts (speed/post_state.py), so the model sees the same data in training and live. They are
written again here because the batch layer does not import the speed layer.

Rules (PLAN.md section 6, Module C):

- A post is recent up to and including 3 hours after its creation. Adult posts are left out; deleted
  posts are already absent from the silver tables.
- A repost counts unless the author made it or it is dated before the post. One at snapshot_ts is
  an input; the outcome counts those later than that, up to and including 6 hours after.
- The top 1% is taken among all recent posts with at least one repost so far, including those with
  10 or more, which are removed only afterwards. Posts equal to the limit are in the top 1%; a post
  with no later repost never is.

Known limit: the default snapshots only look at the earliest and latest time of the data. A gap in
the middle is not detected, and the outcomes around it are too low.
"""
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# PLAN.md section 7
RECENT_HOURS = 3
OUTCOME_HOURS = 6
MIN_REPOSTS, MAX_REPOSTS = 1, 9
TOP_SHARE_PERCENTILE = 0.99  # top 1%
SNAPSHOT_STEP_US = 3_600_000_000  # 1 hour

COLUMNS = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length", "is_reply",
           "is_quote", "reposts", "reposts_after", "spread_widely"]


def _hour(time: str) -> str:
    """SQL for the number of full hours since 1970: unlike date_trunc, always UTC."""
    return f"unix_micros({time}) div {SNAPSHOT_STEP_US}"


def _covered_snapshots(posts: DataFrame, reposts: DataFrame) -> DataFrame:
    """Every full hour with 3 hours of data before it and 6 hours after it: snapshot_ts."""
    times = posts.select(F.col("created_at").alias("ts")).unionByName(reposts.select("ts"))
    return (
        times.agg(F.min("ts").alias("start"), F.max("ts").alias("end"))
        # Less one microsecond, plus one hour: rounds up to the next full hour.
        .withColumn("first", F.expr(
            _hour(f"start + INTERVAL {RECENT_HOURS} HOURS - INTERVAL 1 MICROSECOND") + " + 1"))
        .withColumn("last", F.expr(_hour(f"end - INTERVAL {OUTCOME_HOURS} HOURS")))
        # sequence fails when it would go backwards; explode of null gives no row.
        .select(F.expr("explode(IF(first <= last, sequence(first, last), NULL))").alias("hour"))
        .select(F.expr(f"timestamp_micros(hour * {SNAPSHOT_STEP_US})").alias("snapshot_ts"))
    )


def _given_snapshots(posts: DataFrame, snapshots: list[datetime]) -> DataFrame:
    # Spark would read a datetime without a zone in the zone of the computer; ours are all UTC.
    times = {time if time.tzinfo else time.replace(tzinfo=timezone.utc) for time in snapshots}
    return posts.sparkSession.createDataFrame([(time,) for time in times], "snapshot_ts timestamp")


def _population(posts: DataFrame, reposts: DataFrame, snapshots: DataFrame) -> DataFrame:
    """One row per snapshot and recent post with at least one repost so far, with its outcome."""
    history = (
        reposts.where("did != author_did")
        .groupBy("post_uri")
        .agg(F.array_sort(F.collect_list(F.struct("ts", "did", "via_did"))).alias("history"))
    )
    # Joining on the hour of creation gives each post its few candidate snapshots, without
    # comparing every post with every snapshot. The exact limits are checked after.
    candidates = snapshots.withColumn("created_hour", F.expr(
        f"explode(sequence({_hour(f'snapshot_ts - INTERVAL {RECENT_HOURS} HOURS')}, "
        f"{_hour('snapshot_ts')}))"))
    return (
        posts.where(~F.col("is_adult"))
        .withColumn("created_hour", F.expr(_hour("created_at")))
        .join(F.broadcast(candidates), "created_hour")
        .where(f"created_at BETWEEN snapshot_ts - INTERVAL {RECENT_HOURS} HOURS AND snapshot_ts")
        .join(history, "post_uri")
        .withColumn("reposts", F.expr("""
            transform(filter(history, r -> r.ts >= created_at AND r.ts <= snapshot_ts),
                      r -> struct(r.did AS did, r.ts AS ts, r.via_did AS via_did))"""))
        .where(F.size("reposts") >= MIN_REPOSTS)
        .withColumn("reposts_after", F.expr(f"""
            size(filter(history, r -> r.ts > snapshot_ts
                                  AND r.ts <= snapshot_ts + INTERVAL {OUTCOME_HOURS} HOURS))"""))
    )


def build_training_examples(posts: DataFrame, reposts: DataFrame,
                            snapshots: list[datetime] | None = None) -> DataFrame:
    """Return one row per snapshot and small recent post, with the columns of training_examples.

    `posts` and `reposts` are the silver tables. Without `snapshots`, use every full hour for which
    the data holds the 3 hours before and the 6 hours after. A datetime without a zone is UTC.
    """
    moments = (_covered_snapshots(posts, reposts) if snapshots is None
               else _given_snapshots(posts, snapshots))
    # percentile is exact; percentile_approx could change from one run to the next.
    limit = F.expr(
        f"percentile(reposts_after, {TOP_SHARE_PERCENTILE}) OVER (PARTITION BY snapshot_ts)")
    return (
        _population(posts, reposts, moments)
        .withColumn("spread_widely", (F.col("reposts_after") >= limit)
                    & (F.col("reposts_after") > 0))
        # Only now: posts that are already big belong to the top 1%.
        .where(F.size("reposts") <= MAX_REPOSTS)
        .withColumn("text_length", F.length("text"))
        .withColumn("is_reply", F.col("reply_to_did").isNotNull())
        .withColumn("is_quote", F.col("quote_of_did").isNotNull())
        .select(*COLUMNS)
    )
