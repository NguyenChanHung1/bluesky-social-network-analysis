"""Daily batch job: rebuild posts, reposts and training_examples from everything in bronze.

Run inside the shared Spark image, from the repository root:

    python -m batch.daily_job --lake /workspace/data/lake

Each table is replaced in one Delta commit, and computed from the whole history: running the job
twice gives the same tables, and a post deleted on Bluesky is gone after the next run.

ponytail: full rebuild. It reads all of bronze every day, which fits the 40 hours a machine holds
(PLAN.md section 5). Rebuild only the days that changed when the history outgrows that.
"""
import argparse
import json
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession

from batch.gold.training_examples import build_training_examples
from batch.session import create_session
from batch.silver.events import parse_events
from batch.silver.tables import build_posts, build_reposts

BRONZE = "bronze/events"  # inside LAKE
POSTS = "silver/posts"
REPOSTS = "silver/reposts"
EXAMPLES = "gold/training_examples"
# Every run replaces the tables: without VACUUM each day would leave one more full copy on disk.
RETENTION = "interval 1 days"


def _replace(table: DataFrame, path: str) -> None:
    (
        table.write.format("delta").mode("overwrite")
        # Delta uses this only when the write creates the table.
        .option("delta.deletedFileRetentionDuration", RETENTION)
        .save(path)
    )


def run(spark: SparkSession, lake: str) -> dict[str, int]:
    """Rebuild the three tables of C in `lake`, and return their row counts."""

    def read(table: str) -> DataFrame:
        return spark.read.format("delta").load(f"{lake}/{table}")

    # Both silver tables come from the same events: parse bronze once. On disk, since a day of
    # events does not fit in memory.
    events = parse_events(read(BRONZE)).persist(StorageLevel.DISK_ONLY)
    try:
        _replace(build_posts(events), f"{lake}/{POSTS}")
        _replace(build_reposts(events), f"{lake}/{REPOSTS}")
    finally:
        events.unpersist()

    # From the stored tables, like every other reader: gold holds what D and E can reproduce.
    _replace(build_training_examples(read(POSTS), read(REPOSTS)), f"{lake}/{EXAMPLES}")

    counts = {}
    for table in (POSTS, REPOSTS, EXAMPLES):
        spark.sql(f"VACUUM delta.`{lake}/{table}`")
        counts[table] = read(table).count()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild posts, reposts and training_examples.")
    parser.add_argument("--lake", required=True, help="folder of the Delta tables")
    args = parser.parse_args()
    with TemporaryDirectory() as warehouse:
        spark = create_session("batch-daily", warehouse)
        try:
            print(json.dumps(run(spark, args.lake)), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
