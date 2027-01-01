"""Keep the posts and reposts of the last 3 hours, and derive the state of each recent post.

No I/O: the caller stores the result of merge_events and passes it back with the next micro-batch.
The state is a set of events returned by parse_events, without duplicates. Which events it holds
depends only on their own time and on the clock, never on the order or the batch they came in. So
replays, late events and any order of arrival give the same state, and the same recent posts.

- Every event is kept complete for 3 hours, limit included. After that its content is gone.
- Of the creates and deletes of posts, a marker stays until they are 6 hours old: event_type,
  operation, event_ts and post_uri, every other column being null. A post at most 3 hours old may be
  the repetition of a create up to 3 hours older, unless a delete separates them: 3 + 3 hours are
  enough to know. Markers only serve to decide this. The posts they created are not returned.

Time is event time only. The clock is the latest event_ts of the state, so it never goes back.
There is no watermark: an event is too old only when it is outside these limits, however late it
arrives.

Rules (PLAN.md section 6, B003-L02):

- Exact limits: a post is recent up to and including 3 hours after its creation. A delete at the
  same microsecond as a create wins; an update at that microsecond replaces the content.
- Only a create publishes a post. Updates replace the content and labels, never created_at. Without
  a create, they publish nothing.
- A create repeated without a delete, up to and including 3 hours after the previous one, is the
  same post: created_at stays the time of the first, and the post is not recent again. After a
  longer silence it is a new post.
- A delete removes the post. Only a create later than the delete publishes it again, as a new post:
  the reposts and edits from before no longer count.
- A post is excluded while its latest version has a label. Any value counts, including those that
  start with "!" and may not describe content. Missing, empty and unreadable labels all reach this
  module as an empty list, and do not exclude the post.
- An account counts once per post, at its first repost. Reposts dated before the post, updates of
  reposts and authors reposting themselves do not count.

Known limit: an event dated in the future moves the clock and expires older posts.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

RECENT = "INTERVAL 3 HOURS"  # PLAN.md section 7
HISTORY = "INTERVAL 6 HOURS"  # markers of creates and deletes; must be at least twice RECENT
MARKER = ["event_type", "operation", "event_ts", "post_uri"]
CONTENT = ["lang", "text", "text_length", "is_reply", "is_quote"]
REPOSTS_TYPE = "array<struct<did: string, ts: timestamp, via_did: string>>"


def merge_events(state: DataFrame | None, batch: DataFrame) -> DataFrame:
    """Add a micro-batch of parse_events to the state, and drop what is too old.

    `state` is the previous result, or None the first time. The result has the columns of `batch`.
    Events are kept even if they do not count yet: the create of a reposted post may arrive after
    the repost.
    """
    events = batch if state is None else state.unionByName(batch)
    clock = events.agg(F.max("event_ts").alias("clock"))
    is_recent = F.expr(f"event_ts >= clock - {RECENT}")
    is_marker = F.expr(f"""
        event_type = 'post' AND operation IN ('create', 'delete')
        AND event_ts >= clock - {HISTORY}""")
    return (
        events.crossJoin(clock)
        .where(is_recent | is_marker)
        .select(*[F.col(name) if name in MARKER else F.when(is_recent, F.col(name)).alias(name)
                  for name in batch.columns])
        # Last, so that an old event replayed with its content equals the marker already stored.
        .dropDuplicates()
    )


def _published(state: DataFrame) -> DataFrame:
    """One row per post created in the last 3 hours and not deleted: post_uri, created_at, clock."""
    clock = state.agg(F.max("event_ts").alias("snapshot_ts"))
    return (
        state.where(F.col("event_type") == "post")
        .groupBy("post_uri")
        .agg(F.expr("collect_set(event_ts) FILTER (WHERE operation = 'create')").alias("creates"),
             F.expr("max(event_ts) FILTER (WHERE operation = 'delete')").alias("deleted_at"))
        .crossJoin(clock)
        .withColumn("creates", F.expr(
            "filter(creates, x -> deleted_at IS NULL OR x > deleted_at)"))
        .withColumn("created_at", F.expr(
            f"array_min(filter(creates, x -> x >= snapshot_ts - {RECENT}))"))
        .withColumn("previous", F.expr("array_max(filter(creates, x -> x < created_at))"))
        # With a previous create close enough, this one only repeats a post that has expired.
        .where(F.expr(f"""
            created_at IS NOT NULL
            AND (previous IS NULL OR previous < created_at - {RECENT})"""))
        .select("post_uri", "created_at", "snapshot_ts")
    )


def recent_posts(state: DataFrame) -> DataFrame:
    """Return one row per eligible post of the last 3 hours, including those without a repost.

    `state` is a result of merge_events. The columns are the first nine of live_posts, then text.
    `reposts` is oldest first, may be empty and has no upper limit: choosing the posts with 1 to 9
    reposts is the work of the next step.
    """
    since_creation = (
        state.join(_published(state), "post_uri").where(F.col("event_ts") >= F.col("created_at"))
    )

    # The fields after event_ts only decide between versions of the same microsecond, so that the
    # result never depends on the order of arrival.
    version = F.struct(
        "event_ts",
        (F.col("operation") == "update").alias("is_update"),
        F.coalesce(F.size("labels") > 0, F.lit(False)).alias("is_labelled"),
        *CONTENT,
    )
    posts = (
        since_creation.where(F.col("event_type") == "post")
        .groupBy("snapshot_ts", "post_uri", "author_did", "created_at")
        .agg(F.max(version).alias("latest"))
        .where(~F.col("latest.is_labelled"))
    )

    # At the same microsecond, prefer the repost that says where it came from.
    first = F.struct(F.col("event_ts").alias("ts"), F.col("via_did").isNull().alias("no_via"),
                     "via_did")
    reposts = (
        since_creation.where((F.col("event_type") == "repost") & (F.col("operation") == "create")
                             & (F.col("did") != F.col("author_did")))
        .groupBy("post_uri", "did")
        .agg(F.min(first).alias("first"))
        .groupBy("post_uri")
        .agg(F.array_sort(F.collect_list(F.struct("first.ts", "did", "first.via_did")))
             .alias("reposts"))
        .withColumn("reposts", F.transform("reposts", lambda repost: F.struct(
            repost["did"].alias("did"), repost["ts"].alias("ts"),
            repost["via_did"].alias("via_did"))))
    )
    return posts.join(reposts, "post_uri", "left").select(
        "snapshot_ts", "post_uri", "author_did", "created_at",
        F.col("latest.lang").alias("lang"),
        F.col("latest.text_length").alias("text_length"),
        F.col("latest.is_reply").alias("is_reply"),
        F.col("latest.is_quote").alias("is_quote"),
        F.coalesce("reposts", F.array().cast(REPOSTS_TYPE)).alias("reposts"),
        F.col("latest.text").alias("text"),
    )
