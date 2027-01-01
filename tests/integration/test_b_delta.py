"""Check speed/snapshot.py on real Delta tables in temporary folders. No Kafka or network.

Run inside the shared Spark image (see speed/README.md). One table receives these snapshots:

  version 0  A      the shared fixture, at 22:00: three posts
  version 1  B      at 23:10: one post has expired, another has a new repost
  version 2  empty  at 04:00: every post has expired
  version 3  A      again
  version 4  A      again, from a state that received every event twice

VACUUM only runs on copies of that table, whose history is made older by editing the copy. That
shows the one-day limit with the normal command and its safety checks, without waiting a day.
"""
import json
import os
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from speed.event_parser import parse_events
from speed.post_state import merge_events
from speed.snapshot import write_live_posts

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "module_b"
COLUMNS = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length", "is_reply",
           "is_quote", "reposts", "text", "reposts_now", "reposts_30m"]
POST2 = "at://did:plc:synthauthor2/app.bsky.feed.post/synthpost2"
POST3 = "at://did:plc:synthauthor3/app.bsky.feed.post/synthpost3"
RETENTION = {"delta.deletedFileRetentionDuration": "interval 1 days"}
HOUR_MS = 3_600_000


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-delta-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


# --- States and expected rows ----------------------------------------------------------------------

def _us(text):
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (moment - epoch) // timedelta(microseconds=1)


def _repost(time, did, uri, via=None):
    record = {"subject": {"uri": uri}}
    if via:
        record["via"] = {"uri": f"at://{via}/app.bsky.feed.repost/via"}
    return {"did": did, "time_us": _us(time), "kind": "commit",
            "commit": {"operation": "create", "collection": "app.bsky.feed.repost",
                       "rkey": "synthrepost", "record": record}}


def _fixture_events():
    lines = (FIXTURES / "raw_events.tsv").read_text(encoding="utf-8").splitlines()
    return [json.loads(line.split("\t")[1]) for line in lines]


def _state(spark, events, state=None):
    raw = spark.createDataFrame([(json.dumps(event).encode(),) for event in events], "value binary")
    return merge_events(state, parse_events(raw)).localCheckpoint()


def _expected_a():
    rows = {}
    for line in (FIXTURES / "live_posts.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        rows[row["post_uri"]] = {
            **row, "snapshot_ts": _us(row["snapshot_ts"]), "created_at": _us(row["created_at"]),
            "reposts": [(r["did"], _us(r["ts"]), r["via_did"]) for r in row["reposts"]]}
    assert len(rows) == 3
    return rows


def _expected_b():
    """Written by hand from A: synthpost1, created at 20:00, is more than 3 hours old at 23:10."""
    a, now = _expected_a(), _us("2026-12-27T23:10:00Z")
    return {
        POST2: {**a[POST2], "snapshot_ts": now, "reposts_now": 2, "reposts_30m": 1, "reposts": [
            ("did:plc:synthreposter3", _us("2026-12-27T22:00:00Z"), None),
            ("did:plc:synthreposter5", now, "did:plc:synthreposter3")]},
        POST3: {**a[POST3], "snapshot_ts": now, "reposts_now": 1, "reposts_30m": 0},
    }


# --- Publishing and observing ----------------------------------------------------------------------

def _load(spark, table, version=None):
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(str(table))


def _rows(posts):
    """All 12 fields by post address, times in microseconds: datetimes depend on the local zone."""
    assert posts.columns == COLUMNS
    rows = posts.selectExpr(
        "unix_micros(snapshot_ts) AS snapshot_ts", "post_uri", "author_did",
        "unix_micros(created_at) AS created_at", "lang", "text_length", "is_reply", "is_quote",
        "transform(reposts, r -> struct(r.did, unix_micros(r.ts) AS ts, r.via_did)) AS reposts",
        "text", "reposts_now", "reposts_30m").collect()
    view = {row.post_uri: {**row.asDict(), "reposts": [tuple(r) for r in row.reposts]}
            for row in rows}
    assert len(view) == len(rows), "a post appears twice"
    print("observed:", json.dumps(view, ensure_ascii=False))
    return view


def _contract():
    schemas = json.loads((FIXTURES / "schemas.json").read_text(encoding="utf-8"))
    fields = StructType.fromJson(schemas["live_posts"]).fields
    return [(field.name, field.dataType.simpleString()) for field in fields]


def _properties(spark, table):
    return spark.sql(f"DESCRIBE DETAIL delta.`{table}`").first()["properties"]


def _files(spark, table, version):
    """Names of the data files of one version."""
    return {Path(name).name for name in _load(spark, table, version).inputFiles()}


def _on_disk(table):
    return {path.name for path in Path(table).glob("*.parquet")}


@pytest.fixture(scope="module")
def published(spark, tmp_path_factory):
    """Publish the five snapshots. Return the table and what a reader saw after each of them."""
    lake = tmp_path_factory.mktemp("lake")
    table = lake / "speed" / "live_posts"
    events = _fixture_events()
    a = _state(spark, events)
    b = _state(spark, [_repost("2026-12-27T23:10:00Z", "did:plc:synthreposter5", POST2,
                               via="did:plc:synthreposter3")], state=a)
    # A repost of an unknown post only moves the clock.
    empty = _state(spark, [_repost("2026-12-28T04:00:00Z", "did:plc:synthreposter5",
                                   "at://did:plc:synthauthor9/app.bsky.feed.post/unseen")], state=b)
    replayed = _state(spark, events + events, state=a)
    seen = []
    for state in (a, b, empty, a, replayed):
        write_live_posts(state, str(lake))
        latest = _load(spark, table)
        seen.append((latest.dtypes, _rows(latest)))
    return table, seen


# --- Snapshots -------------------------------------------------------------------------------------

def test_each_snapshot_replaces_the_previous_one(published):
    _, seen = published
    a, b = _expected_a(), _expected_b()
    assert [rows for _, rows in seen] == [a, b, {}, a, a]


def test_every_snapshot_has_the_schema_of_the_contract(published):
    _, seen = published
    contract = _contract()
    assert [name for name, _ in contract] == COLUMNS
    for dtypes, _ in seen:
        assert dtypes == contract


def test_each_publication_is_one_version_and_old_versions_stay_readable(spark, published):
    table, seen = published
    history = spark.sql(f"DESCRIBE HISTORY delta.`{table}`").collect()
    assert sorted((row.version, row.operation) for row in history) == [
        (version, "WRITE") for version in range(5)]
    for version, (_, rows) in enumerate(seen):
        assert _rows(_load(spark, table, version)) == rows


def test_first_snapshot_can_be_empty(spark, tmp_path):
    """Also with no event at all, where snapshot_ts has no value."""
    write_live_posts(_state(spark, []), str(tmp_path))
    table = tmp_path / "speed" / "live_posts"
    assert _rows(_load(spark, table)) == {}
    assert _load(spark, table).dtypes == _contract()
    assert _properties(spark, table) == RETENTION

    write_live_posts(_state(spark, _fixture_events()), str(tmp_path))
    assert _rows(_load(spark, table)) == _expected_a()


# --- Cleanup ---------------------------------------------------------------------------------------

def _older_copy(table, target, removed_hours_ago):
    """Copy a table as if some versions had been written that many hours ago.

    VACUUM deletes a file when it was modified, and removed from the table, before the limit. Both
    times are changed. The copy has its own path, so Delta has nothing about it in memory. Checksum
    files are left out because the edited log no longer matches them.
    """
    shutil.copytree(table, target, ignore=shutil.ignore_patterns("*.crc"))
    now = time.time()
    for path in target.glob("*.parquet"):
        os.utime(path, (now - 48 * 3600,) * 2)
    for version, hours in removed_hours_ago.items():
        log = target / "_delta_log" / f"{version:020}.json"
        actions = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
        removals = [action["remove"] for action in actions if "remove" in action]
        assert removals, f"version {version} removes no file"
        for removal in removals:
            removal["deletionTimestamp"] = int(now * 1000) - hours * HOUR_MS
        log.write_text("".join(json.dumps(action) + "\n" for action in actions), encoding="utf-8")
    return target


def test_retention_is_one_day_and_overwrites_keep_it(spark, published):
    table, _ = published
    assert _properties(spark, table) == RETENTION


def test_vacuum_removes_only_files_replaced_more_than_a_day_ago(spark, published, tmp_path):
    """Version 1 replaced the first A 25 hours ago, version 2 replaced B 23 hours ago."""
    table, _ = published
    copy = _older_copy(table, tmp_path / "copy", {1: 25, 2: 23})
    first_a, b, current = (_files(spark, copy, version) for version in (0, 1, 4))
    before = _on_disk(copy)
    assert first_a and b and current
    assert first_a | b | current <= before

    spark.sql(f"VACUUM delta.`{copy}`")

    after = _on_disk(copy)
    print("files:", {"before": len(before), "after": len(after), "first A": len(first_a),
                     "B": len(b), "current": len(current)})
    assert not first_a & after
    assert b | current <= after
    assert _rows(_load(spark, copy)) == _expected_a()
    assert _rows(_load(spark, copy, 1)) == _expected_b()


def test_vacuum_refuses_to_keep_less_than_a_day(spark, published, tmp_path):
    table, _ = published
    copy = _older_copy(table, tmp_path / "copy", {1: 25, 2: 23})
    before = _on_disk(copy)
    with pytest.raises(PySparkException, match="retentionDurationCheck"):
        spark.sql(f"VACUUM delta.`{copy}` RETAIN 23 HOURS")
    assert _on_disk(copy) == before
