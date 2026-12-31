"""Turn a live_posts snapshot, its scores and the latest accounts into the rows of radar_posts.

No I/O and no clock: publishing, and `updated_at` with it, belong to radar_job.py.

PLAN.md leaves these choices open. They are local to Module B, to verify with D and E at B-013:
  ties            equal scores are ordered by post_uri, ascending
  community_name  equally common communities: the one of the earliest repost. Accounts that are
                  unknown or without a named community do not count
  top_reposters   equal PageRank: the earliest repost first. Unknown accounts come last, in the order
                  of `reposts`, so without accounts these are the first three
  short lists     fewer than 100 posts give fewer rows, never padding; no post gives no row
"""
import math
from collections.abc import Iterable, Sequence

from pyspark.sql import DataFrame, Row, SparkSession, Window
from pyspark.sql import functions as F

# PLAN.md section 7
LIST_LENGTH = 100
MAX_REPOSTERS = 3

# The first nine columns of live_posts: what score() receives.
MODEL_COLUMNS = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length",
                 "is_reply", "is_quote", "reposts"]
# PLAN.md, output of D
ACCOUNTS_SCHEMA = ("did string, pagerank_pct double, spread_count bigint, community_id string, "
                   "community_name string, is_kol boolean, computed_at timestamp")
# PLAN.md, output of E
SCORES_SCHEMA = "post_uri string, score double"


def empty_accounts(spark: SparkSession) -> DataFrame:
    """Stand for the accounts of D while there are none."""
    return spark.createDataFrame([], ACCOUNTS_SCHEMA)


def latest_accounts(accounts: DataFrame) -> DataFrame:
    """Keep the version with the latest computed_at, with the columns unchanged."""
    latest = accounts.agg(F.max("computed_at").alias("computed_at"))
    return (
        accounts.join(F.broadcast(latest), "computed_at", "left_semi")
        .select(*accounts.columns)  # the join puts computed_at first
    )


def fallback_scores(posts: DataFrame) -> DataFrame:
    """Add the `score` used without a model."""
    return posts.withColumn("score", F.col("reposts_30m").cast("double"))


def select_scores(scores: DataFrame) -> DataFrame:
    """Return the two columns of score(). Raise ValueError if one is missing or has another type."""
    observed = sorted(pair for pair in scores.dtypes if pair[0] in ("post_uri", "score"))
    if observed != [("post_uri", "string"), ("score", "double")]:
        raise ValueError(f"score() must return {SCORES_SCHEMA}, not {scores.dtypes}")
    return scores.select("post_uri", "score")


def check_scores(post_uris: Iterable[str], rows: Sequence[Row]) -> None:
    """Raise ValueError unless `rows` hold one finite score for each post, and nothing else."""
    invalid = sum(row["score"] is None or not math.isfinite(row["score"]) for row in rows)
    if invalid:
        raise ValueError(f"score() returned {invalid} null or non-finite scores")
    expected, scored = set(post_uris), {row["post_uri"] for row in rows}
    duplicates = len(rows) - len(scored)
    missing, extra = len(expected - scored), len(scored - expected)
    if duplicates or missing or extra:
        raise ValueError(f"score() must return one row per post: {duplicates} duplicate, "
                         f"{missing} missing and {extra} unexpected post_uri")


def attach_scores(posts: DataFrame, rows: Sequence[Row]) -> DataFrame:
    """Add the `score` of each post, from the collected `rows` that check_scores accepted."""
    return posts.join(posts.sparkSession.createDataFrame(rows, SCORES_SCHEMA), "post_uri")


def rank_posts(scored: DataFrame, accounts: DataFrame) -> DataFrame:
    """Return the best posts of one snapshot, ranked 1 to min(posts, 100).

    `scored` is live_posts with a `score`; `accounts` has each `did` once. The columns are those of
    radar_posts in PLAN.md, except the last one, `updated_at`.
    """
    best_first = [F.col("score").desc(), F.col("post_uri").asc()]
    best = (
        scored.orderBy(*best_first).limit(LIST_LENGTH)
        # One partition for the whole window is fine: at most 100 rows are left.
        .withColumn("rank", F.row_number().over(Window.orderBy(*best_first)))
    )
    return best.join(_describe_reposters(best, accounts), "rank", "left").select(
        "rank",
        "post_uri",
        F.concat(F.lit("https://bsky.app/profile/"), "author_did", F.lit("/post/"),
                 F.substring_index("post_uri", "/", -1)).alias("post_url"),
        "text",
        "author_did",
        "created_at",
        "score",
        "reposts_now",
        "reposts_30m",
        "community_name",
        # A post without reposts has no row in the join.
        F.coalesce("top_reposters", F.array().cast("array<string>")).alias("top_reposters"),
        "snapshot_ts",
    ).orderBy("rank")


def rank_fallback(posts: DataFrame) -> DataFrame:
    """Rank one live_posts snapshot without accounts or model."""
    return rank_posts(fallback_scores(posts), empty_accounts(posts.sparkSession))


def _describe_reposters(best: DataFrame, accounts: DataFrame) -> DataFrame:
    """Return community_name and top_reposters for each rank with a repost."""
    # `reposts` is oldest first, so a lower position is an earlier repost.
    reposters = (
        best.select("rank", F.posexplode("reposts").alias("position", "repost"))
        .select("rank", "position", F.col("repost.did").alias("did"))
        .join(accounts.select("did", "pagerank_pct", "community_name"), "did", "left")
    )
    community = Window.partitionBy("rank", "community_name")
    pagerank = F.col("pagerank_pct")
    return (
        reposters
        .withColumn("size", F.count(F.lit(1)).over(community))
        .withColumn("earliest", F.min("position").over(community))
        .groupBy("rank").agg(
            # min_by skips the rows whose order is null: here, those without a community.
            F.min_by("community_name", F.when(
                F.col("community_name").isNotNull(),
                F.struct(-F.col("size"), "earliest"))).alias("community_name"),
            F.array_sort(F.collect_list(F.struct(
                pagerank.isNull().alias("unknown"), (-pagerank).alias("descending"),
                "position", "did"))).alias("ordered"))
        .select("rank", "community_name",
                F.slice(F.col("ordered.did"), 1, MAX_REPOSTERS).alias("top_reposters"))
    )
