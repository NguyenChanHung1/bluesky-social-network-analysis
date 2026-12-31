"""Radar job: publish a radar list for each new live_posts snapshot, with the latest accounts.

Run inside the shared Spark image (see speed/README.md), from the repository root, beside the speed
job and in its own process:

    python -m serving.radar_job --lake /workspace/data/lake

The speed job sets the rhythm: this one looks for a new version of live_posts every 10 seconds. While
the table does not exist yet, it waits. One JSON line is printed per version read:

  live_posts_version       version of the Delta table
  published                number of posts published, or null if its snapshot_ts was already published
  snapshot_ts, updated_at  as in radar_posts; null when no post was published

If Elasticsearch fails, the job says so on stderr and tries again at the next poll. Any other error
stops it: a table that cannot be read is not a missing table.

In RadarJob, the readers, the scorer, the publisher and the clock are given by the caller. Without
accounts, community_name is null; without a scorer or a model folder, the score is reposts_30m. The
publisher for Elasticsearch is RadarWriter, in radar_writer.py. Not here yet: ml/ranker.py, so the
command line always uses reposts_30m.

Choices local to Module B, to verify with D and E at B-013:
  new snapshot    one whose snapshot_ts differs from the last list published
  failed publish  it may have changed part of the list, so the next snapshot is published even if it
                  is the last one published, until a publication succeeds
  empty snapshot  has no snapshot_ts: it publishes an empty list once, then is skipped while it lasts
  restart         the last published snapshot is kept in memory only, so a restart publishes again
  bad scores      an error in score(), or a result that breaks its contract, is raised: the previous
                  list stays, and the next call tries again. Only a missing model uses reposts_30m
  retry           each attempt reads the accounts and calls score() again
"""
import argparse
import json
import os
import re
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from elasticsearch import ApiError, Elasticsearch, TransportError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from serving.radar_transform import (MODEL_COLUMNS, attach_scores, check_scores, empty_accounts,
                                     fallback_scores, latest_accounts, rank_posts, select_scores)
from serving.radar_writer import INDEX, PublicationError, RadarWriter

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
EMPTY = "empty"  # stands for the snapshot_ts of a snapshot without rows
LIVE_POSTS = "speed/live_posts"  # inside LAKE, written by the speed job
ACCOUNTS = "gold/accounts"  # inside LAKE, written by D
POLL_SECONDS = 10


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_text(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _from_micros(micros: int) -> str:
    return _utc_text(EPOCH + timedelta(microseconds=micros))


def _is_day(name: str) -> bool:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", name):
        return False
    try:
        date.fromisoformat(name)
    except ValueError:
        return False
    return True


def latest_model_dir(root: str | Path | None) -> str | None:
    """Return the most recent <YYYY-MM-DD> folder in `root`, or None if there is none."""
    if root is None or not Path(root).is_dir():
        return None
    days = [entry for entry in Path(root).iterdir() if _is_day(entry.name) and entry.is_dir()]
    return str(max(days, key=lambda entry: entry.name)) if days else None


@contextmanager
def _cached(frame: DataFrame) -> Iterator[DataFrame]:
    """Keep `frame` cached inside the block. A cache that the caller already has is used, and kept.

    Spark finds caches by plan, not by object: unpersist could also release the caller's.
    """
    level = frame.storageLevel
    if level.useMemory or level.useDisk or level.useOffHeap:
        yield frame
        return
    frame.persist()
    try:
        yield frame
    finally:
        frame.unpersist()


class RadarJob:
    """Call `run_once` at each poll.

    `read_posts()` returns the current live_posts. `publish(documents)` must replace the whole
    current list, so that ranks missing from `documents` disappear, and raise if it fails. Each
    document is `{"_id": str(rank), "_source": <the 13 fields of radar_posts>}`, best first.

    `read_accounts()` returns all versions of the accounts of D, or None if the table is missing.
    `score(posts, accounts, model_dir)` is the function of E, and `model_root` is the folder
    LAKE/models/post_ranker, which may not exist.
    """

    def __init__(self, read_posts: Callable[[], DataFrame],
                 publish: Callable[[list[dict]], None],
                 clock: Callable[[], datetime] = _utc_now,
                 read_accounts: Callable[[], DataFrame | None] | None = None,
                 score: Callable[[DataFrame, DataFrame, str], DataFrame] | None = None,
                 model_root: str | Path | None = None):
        self._read_posts = read_posts
        self._publish = publish
        self._clock = clock
        self._read_accounts = read_accounts
        self._score = score
        self._model_root = model_root
        self._published = None  # nothing published yet: differs from any snapshot, even EMPTY
        self._incomplete = False  # True from the start of a publication until it succeeds

    def run_once(self) -> bool:
        """Publish the current snapshot if it is new, or if the last publication failed.

        Return whether a list was published.
        """
        # Cached, so that the model, the checks and the ranking see the same rows.
        with _cached(self._read_posts()) as posts:
            # Microseconds, because the datetimes of collect() depend on the local time zone.
            keys = posts.select("post_uri", F.unix_micros("snapshot_ts").alias("micros")).collect()
            snapshot = keys[0]["micros"] if keys else EMPTY
            if snapshot == self._published and not self._incomplete:
                return False
            rows = self._rank(posts, [key["post_uri"] for key in keys]) if keys else []

        updated_at = _utc_text(self._clock())
        documents = [
            {"_id": str(row["rank"]), "_source": {
                **row,
                "created_at": _from_micros(row["created_at"]),
                "snapshot_ts": _from_micros(row["snapshot_ts"]),
                "updated_at": updated_at}}
            for row in rows]
        # If publishing raises, the list can be a mix: the next call publishes whatever is current.
        self._incomplete = True
        self._publish(documents)
        self._published = snapshot
        self._incomplete = False
        return True

    def _rank(self, posts: DataFrame, post_uris: list[str]) -> list[dict]:
        """Return the rows of the list, with their timestamps in microseconds."""
        table = self._read_accounts() if self._read_accounts else None
        latest = empty_accounts(posts.sparkSession) if table is None else latest_accounts(table)
        with _cached(latest) as accounts:
            ranked = rank_posts(self._add_scores(posts, post_uris, accounts), accounts)
            return [row.asDict() for row in ranked.withColumns({
                name: F.unix_micros(name) for name in ("created_at", "snapshot_ts")}).collect()]

    def _add_scores(self, posts: DataFrame, post_uris: list[str],
                    accounts: DataFrame) -> DataFrame:
        model_dir = latest_model_dir(self._model_root) if self._score else None
        if model_dir is None:
            return fallback_scores(posts)
        scores = self._score(posts.select(*MODEL_COLUMNS), accounts, model_dir)
        # Collected once (at most 28,000 small rows): Spark could compute the result of score()
        # again for the ranking, and give other values than those checked here.
        rows = select_scores(scores).collect()
        check_scores(post_uris, rows)
        return attach_scores(posts, rows)


def create_session(warehouse: str) -> SparkSession:
    """`warehouse` must be writable, unlike the default, which is inside the repository."""
    return (
        SparkSession.builder.appName("radar")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def latest_version(table: str) -> int | None:
    """Version of the last commit of a Delta table in a local folder, or None without any commit.

    Only the names in its log are read, so polling costs no Spark job. A log that exists but cannot
    be listed raises an error.
    """
    try:
        names = os.listdir(Path(table) / "_delta_log")
    except FileNotFoundError:
        return None
    return max((int(name[:20]) for name in names if re.fullmatch(r"[0-9]{20}\.json", name)),
               default=None)


def read_version(spark: SparkSession, table: str, version: int) -> DataFrame:
    """Read one version, so that a commit made meanwhile cannot mix two snapshots."""
    return spark.read.format("delta").option("versionAsOf", version).load(table)


def follow(spark: SparkSession, lake: str, publish: Callable[[list[dict]], None]) -> None:
    """Publish a list for each new snapshot of `lake`, until the process is stopped."""
    posts_table, accounts_table = f"{lake}/{LIVE_POSTS}", f"{lake}/{ACCOUNTS}"
    version = done = None

    def read_accounts() -> DataFrame | None:
        current = latest_version(accounts_table)
        return None if current is None else read_version(spark, accounts_table, current)

    def publish_and_report(documents: list[dict]) -> None:
        publish(documents)
        first = documents[0]["_source"] if documents else {}
        _report(version, len(documents), first.get("snapshot_ts"), first.get("updated_at"))

    job = RadarJob(lambda: read_version(spark, posts_table, version), publish_and_report,
                   read_accounts=read_accounts)
    if latest_version(posts_table) is None:
        print(f"waiting for {posts_table}: the speed job has not published yet",
              file=sys.stderr, flush=True)
    while True:
        version = latest_version(posts_table)
        if version is not None and version != done:
            try:
                if not job.run_once():
                    _report(version, None, None, None)
                done = version
            except (ApiError, TransportError, PublicationError) as error:
                # Only the type for the first two: their message can quote the text of a post.
                reason = error if isinstance(error, PublicationError) else type(error).__name__
                print(f"version {version} not published, trying again: {reason}",
                      file=sys.stderr, flush=True)
        time.sleep(POLL_SECONDS)


def _report(version: int, published: int | None, snapshot_ts: str | None,
            updated_at: str | None) -> None:
    print(json.dumps({"live_posts_version": version, "published": published,
                      "snapshot_ts": snapshot_ts, "updated_at": updated_at}), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish radar_posts from live_posts.")
    parser.add_argument("--lake", required=True, help="local folder of the Delta tables")
    parser.add_argument("--elasticsearch-url",
                        default=os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200"))
    parser.add_argument("--index", default=INDEX,
                        help="an existing index with the mapping of radar_posts")
    args = parser.parse_args()

    with (TemporaryDirectory() as warehouse,
          Elasticsearch(args.elasticsearch_url, request_timeout=30) as es):
        spark = create_session(warehouse)
        try:
            follow(spark, args.lake, RadarWriter(es, args.index))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
