"""The daily job of C on a temporary lake, and its agreement with module B on B's own fixture.

No service is needed: bronze is filled directly, as batch/bronze/ingest_job.py would fill it.
"""
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from batch.bronze.ingest_job import DATE, to_bronze
from batch.daily_job import BRONZE, EXAMPLES, POSTS, REPOSTS, run
from batch.gold.training_examples import build_training_examples
from batch.silver.events import parse_events
from batch.silver.tables import build_posts, build_reposts

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "module_b"
MIDNIGHT_US = 1_798_329_600_000_000  # 2026-12-27T00:00:00Z
HOUR_US = 3_600_000_000
POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
AUTHOR = "did:plc:author"
POST_URI = f"at://{AUTHOR}/{POST}/p1"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("c-daily-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    yield session
    session.stop()


def _event(hours, did, collection, rkey, record=None, operation="create"):
    commit = {"operation": operation, "collection": collection, "rkey": rkey,
              "rev": f"rev-{rkey}-{operation}-{hours}"}
    if record is not None:
        commit["record"] = record
    return json.dumps({"did": did, "time_us": MIDNIGHT_US + int(hours * HOUR_US),
                       "kind": "commit", "commit": commit})


def _repost(hours, did, rkey):
    return _event(hours, did, REPOST, rkey, {"subject": {"uri": POST_URI}})


# Events from 00:00 to 10:00: only the snapshots of 03:00 and 04:00 have 3 hours before and 6 after.
HISTORY = [
    _event(0, "did:plc:first", POST, "edge1", {"text": "start of the data"}),
    _event(1, AUTHOR, POST, "p1", {"text": "hello", "langs": ["en"]}),
    _repost(1.5, "did:plc:r1", "a"),
    _repost(2.5, "did:plc:r2", "b"),
    _repost(5, "did:plc:r3", "c"),
    _event(10, "did:plc:last", POST, "edge2", {"text": "end of the data"}),
    '{"kind":"account","did":"did:plc:x","time_us":1798329600000001}',
    "not json {",
]


def _store(spark, lake, messages):
    raw = spark.createDataFrame([(m,) for m in messages], "value string")
    to_bronze(raw).write.format("delta").mode("append").partitionBy(DATE).save(f"{lake}/{BRONZE}")


def _tables(spark, lake):
    return {table: sorted(map(str, spark.read.format("delta").load(f"{lake}/{table}").collect()))
            for table in (POSTS, REPOSTS, EXAMPLES)}


def _at(hours):
    return datetime.fromtimestamp((MIDNIGHT_US + hours * HOUR_US) / 1e6, timezone.utc).replace(
        tzinfo=None)


def test_should_give_the_same_tables_when_the_job_runs_twice(spark, tmp_path):
    lake = str(tmp_path)
    _store(spark, lake, HISTORY)

    counts = run(spark, lake)
    first = _tables(spark, lake)
    assert run(spark, lake) == counts
    assert _tables(spark, lake) == first

    assert counts == {POSTS: 3, REPOSTS: 3, EXAMPLES: 2}
    examples = spark.read.format("delta").load(f"{lake}/{EXAMPLES}").orderBy("snapshot_ts").collect()
    assert [(e.snapshot_ts, e.post_uri, [r.did for r in e.reposts], e.reposts_after, e.spread_widely)
            for e in examples] == [
        (_at(3), POST_URI, ["did:plc:r1", "did:plc:r2"], 1, True),
        (_at(4), POST_URI, ["did:plc:r1", "did:plc:r2"], 1, True),
    ]
    assert all(r.ts <= e.snapshot_ts for e in examples for r in e.reposts)


def test_should_remove_a_deleted_post_at_the_next_run(spark, tmp_path):
    lake = str(tmp_path)
    _store(spark, lake, HISTORY)
    run(spark, lake)

    _store(spark, lake, [_event(9, AUTHOR, POST, "p1", operation="delete")])
    counts = run(spark, lake)

    posts = spark.read.format("delta").load(f"{lake}/{POSTS}")
    assert posts.where(posts.post_uri == POST_URI).count() == 0
    # Its reposts stay in silver, for D; the examples only know posts that still exist.
    assert counts == {POSTS: 2, REPOSTS: 3, EXAMPLES: 0}


def test_should_describe_b_fixture_posts_exactly_as_live_posts_does(spark):
    """Training and live data must agree: same events, same snapshot, same nine columns."""
    shared = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length",
              "is_reply", "is_quote", "reposts"]

    def us(text):
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return moment.replace(tzinfo=None)

    expected = []
    for line in (FIXTURES / "live_posts.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        expected.append((us(row["snapshot_ts"]), row["post_uri"], row["author_did"],
                         us(row["created_at"]), row["lang"], row["text_length"], row["is_reply"],
                         row["is_quote"],
                         [(r["did"], us(r["ts"]), r["via_did"]) for r in row["reposts"]]))
    snapshot_ts = expected[0][0]

    values = [line.split("\t", 1)[1] for line in
              (FIXTURES / "raw_events.tsv").read_text(encoding="utf-8").splitlines()]
    events = parse_events(spark.createDataFrame([(v,) for v in values], "value string"))
    examples = build_training_examples(build_posts(events), build_reposts(events), [snapshot_ts])

    assert examples.columns[:len(shared)] == shared
    actual = [(*row[:8], [tuple(r) for r in row[8]])
              for row in examples.select(shared).orderBy("post_uri").collect()]
    assert actual == sorted(expected, key=lambda row: row[1])
