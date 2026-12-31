"""Rank a live_posts snapshot without accounts or model: the fallback rows of radar_posts.

No I/O and no clock: publishing, and `updated_at` with it, belong to radar_job.py.

PLAN.md leaves these choices open. They are local to Module B, to verify with E at B-013:
  ties            equal scores are ordered by post_uri, ascending
  top_reposters   without PageRank, the first three accounts in the order of `reposts`
  short lists     fewer than 100 posts give fewer rows, never padding; no post gives no row
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# PLAN.md section 7
LIST_LENGTH = 100
MAX_REPOSTERS = 3


def rank_fallback(posts: DataFrame) -> DataFrame:
    """Return the best posts of one live_posts snapshot, ranked 1 to min(posts, 100).

    The columns are those of radar_posts in PLAN.md, except the last one, `updated_at`.
    """
    best_first = [F.col("score").desc(), F.col("post_uri").asc()]
    best = (
        posts.withColumn("score", F.col("reposts_30m").cast("double"))
        .orderBy(*best_first)
        .limit(LIST_LENGTH)
    )
    return best.select(
        # One partition for the whole window is fine: at most 100 rows are left.
        F.row_number().over(Window.orderBy(*best_first)).alias("rank"),
        "post_uri",
        F.concat(F.lit("https://bsky.app/profile/"), "author_did", F.lit("/post/"),
                 F.substring_index("post_uri", "/", -1)).alias("post_url"),
        "text",
        "author_did",
        "created_at",
        "score",
        "reposts_now",
        "reposts_30m",
        F.lit(None).cast("string").alias("community_name"),
        F.slice(F.col("reposts.did"), 1, MAX_REPOSTERS).alias("top_reposters"),
        "snapshot_ts",
    ).orderBy("rank")
