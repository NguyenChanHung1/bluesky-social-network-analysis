"""Publish a radar list for each new live_posts snapshot, without accounts or model.

The reader, the publisher and the clock are given by the caller. Not here yet: the real Delta reader
and Elasticsearch publisher, the 5 minute loop, accounts and the model.

Choices local to Module B, to verify with E at B-013:
  new snapshot    one whose snapshot_ts differs from the last list published
  empty snapshot  has no snapshot_ts: it publishes an empty list once, then is skipped while it lasts
  restart         the last published snapshot is kept in memory only, so a restart publishes again
"""
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from serving.radar_transform import rank_fallback

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
EMPTY = "empty"  # stands for the snapshot_ts of a snapshot without rows


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_text(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _from_micros(micros: int) -> str:
    return _utc_text(EPOCH + timedelta(microseconds=micros))


class RadarJob:
    """Call `run_once` at each poll.

    `read_posts()` returns the current live_posts. `publish(documents)` must replace the whole
    current list, so that ranks missing from `documents` disappear, and raise if it fails. Each
    document is `{"_id": str(rank), "_source": <the 13 fields of radar_posts>}`, best first.
    """

    def __init__(self, read_posts: Callable[[], DataFrame],
                 publish: Callable[[list[dict]], None],
                 clock: Callable[[], datetime] = _utc_now):
        self._read_posts = read_posts
        self._publish = publish
        self._clock = clock
        self._published = None  # nothing published yet: differs from any snapshot, even EMPTY

    def run_once(self) -> bool:
        """Publish the current snapshot if it is new. Return whether a list was published."""
        ranked = rank_fallback(self._read_posts())
        # A single collect: the rows and their snapshot_ts cannot come from two snapshots.
        # Microseconds, because the datetimes of collect() depend on the local time zone.
        rows = [row.asDict() for row in ranked.withColumns({
            name: F.unix_micros(name) for name in ("created_at", "snapshot_ts")}).collect()]
        snapshot = rows[0]["snapshot_ts"] if rows else EMPTY
        if snapshot == self._published:
            return False

        updated_at = _utc_text(self._clock())
        self._publish([
            {"_id": str(row["rank"]), "_source": {
                **row,
                "created_at": _from_micros(row["created_at"]),
                "snapshot_ts": _from_micros(row["snapshot_ts"]),
                "updated_at": updated_at}}
            for row in rows])
        # Only now: if publishing raised, the next call tries this snapshot again.
        self._published = snapshot
        return True
