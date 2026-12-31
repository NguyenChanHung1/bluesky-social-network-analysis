"""Publish a radar list for each new live_posts snapshot, with the latest accounts and model.

The readers, the scorer, the publisher and the clock are given by the caller. Without accounts,
community_name is null; without a scorer or a model folder, the score is reposts_30m. The publisher
for Elasticsearch is RadarWriter, in radar_writer.py. Not here yet: the real Delta readers,
ml/ranker.py and the 5 minute loop.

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
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from serving.radar_transform import (MODEL_COLUMNS, attach_scores, check_scores, empty_accounts,
                                     fallback_scores, latest_accounts, rank_posts, select_scores)

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
EMPTY = "empty"  # stands for the snapshot_ts of a snapshot without rows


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
