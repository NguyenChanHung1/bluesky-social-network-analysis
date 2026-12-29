"""Spark features computed at the same instant in training and in the radar job."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

KEY = ["snapshot_ts", "post_uri"]
POST_FEATURES = [
    "age_minutes",
    "text_length",
    "is_reply",
    "is_quote",
    "reposts_now",
    "reposts_30m",
    "minutes_since_last",
]
FEATURES = POST_FEATURES + [
    "author_pagerank",
    "max_reposter_pagerank",
    "max_reposter_log_spread",
    "reposter_communities",
]


def post_features(posts: DataFrame, window_minutes: int) -> DataFrame:
    """Use only the shared live/training columns, even when labels are present."""
    now = F.col("snapshot_ts")
    recent = now - F.make_interval(mins=F.lit(window_minutes))
    reposts = F.filter("reposts", lambda r: r.ts.between(F.col("created_at"), now))
    last = F.array_max(F.transform(reposts, lambda r: r.ts))
    return posts.select(
        *KEY,
        "author_did",
        F.transform(reposts, lambda r: r.did).alias("reposter_dids"),
        ((F.unix_micros(now) - F.unix_micros("created_at")) / 60e6).alias("age_minutes"),
        "text_length",
        F.col("is_reply").cast("int").alias("is_reply"),
        F.col("is_quote").cast("int").alias("is_quote"),
        F.size(reposts).alias("reposts_now"),
        F.size(F.filter(reposts, lambda r: r.ts > recent)).alias("reposts_30m"),
        ((F.unix_micros(now) - F.unix_micros(F.coalesce(last, now))) / 60e6).alias(
            "minutes_since_last"
        ),
    )


def build_features(posts: DataFrame, accounts: DataFrame, window_minutes: int) -> DataFrame:
    """Return one feature vector per (snapshot_ts, post_uri), including unknown accounts."""
    base = post_features(posts, window_minutes)
    # Select a complete daily version first. A DID missing from that version must
    # not silently pick up its old community ID from a different day.
    versions = accounts.select("computed_at").distinct()
    calendar = (
        base.select("snapshot_ts")
        .distinct()
        .join(F.broadcast(versions), F.col("computed_at") < F.col("snapshot_ts"), "left")
        .groupBy("snapshot_ts")
        .agg(F.max("computed_at").alias("computed_at"))
    )
    people = base.join(F.broadcast(calendar), "snapshot_ts").select(
        *KEY,
        *POST_FEATURES,
        "computed_at",
        F.posexplode(F.concat(F.array("author_did"), "reposter_dids")).alias("pos", "did"),
    )
    # B can pass its narrower projection of D's table. Prefer the full table.
    profiles = accounts.select(
        "computed_at",
        "did",
        "pagerank_pct",
        "spread_count" if "spread_count" in accounts.columns else F.lit(0).alias("spread_count"),
        "community_id" if "community_id" in accounts.columns else F.lit(None).alias("community_id"),
    )
    author = F.col("pos") == 0
    return (
        people.join(profiles, ["computed_at", "did"], "left")
        .groupBy(*KEY, *POST_FEATURES)
        .agg(
            F.max(F.when(author, F.col("pagerank_pct"))).alias("author_pagerank"),
            F.max(F.when(~author, F.col("pagerank_pct"))).alias("max_reposter_pagerank"),
            F.max(F.when(~author, F.log1p("spread_count"))).alias("max_reposter_log_spread"),
            F.count_distinct(F.when(~author, F.col("community_id"))).alias("reposter_communities"),
        )
        .fillna(0, subset=FEATURES)
    )
