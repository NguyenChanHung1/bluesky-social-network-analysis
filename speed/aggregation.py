"""Choose the small posts of a state and count their reposts: the rows of live_posts.

No I/O: writing the table is the work of the next step. Which posts are recent, which reposts count
and in what order is decided in post_state.py. Time is event time only: snapshot_ts is the latest
event_ts of the state, even if that event belongs to a post that is not returned.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from speed.post_state import recent_posts

# PLAN.md section 7
MIN_REPOSTS, MAX_REPOSTS = 1, 9
RATE_PERIOD = "INTERVAL 30 MINUTES"


def live_posts(state: DataFrame) -> DataFrame:
    """Return one row per recent post with 1 to 9 reposts, with the columns of live_posts.

    `state` is a result of merge_events. The columns are those of recent_posts, then `reposts_now`
    and `reposts_30m`. A repost exactly 30 minutes before snapshot_ts is not in `reposts_30m`; one
    at snapshot_ts is, and none can be later.
    """
    return (
        recent_posts(state)
        .withColumn("reposts_now", F.size("reposts"))
        .where(F.col("reposts_now").between(MIN_REPOSTS, MAX_REPOSTS))
        .withColumn("reposts_30m", F.expr(
            f"size(filter(reposts, repost -> repost.ts > snapshot_ts - {RATE_PERIOD}))"))
    )
