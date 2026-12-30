"""Check speed/aggregation.py on synthetic events. Needs Spark with Delta, but no Kafka or network.

Run inside the shared Spark image (see speed/README.md). Events are JSON messages read by the real
parser and merged by the real state. Times are given in minutes after BASE_US.

Limits recorded here, to compare with Module C later (nothing here shows that C agrees):
  created_at    a post created exactly 3 hours before snapshot_ts is included, 1 us earlier is not
  reposts_30m   a repost exactly 30 minutes before snapshot_ts is not counted, 1 us later is
"""
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from speed import aggregation
from speed.aggregation import live_posts
from speed.event_parser import parse_events
from speed.post_state import merge_events, recent_posts

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "module_b"
POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
AUTHOR = "did:plc:synthauthor"
BASE_US = 1798401600000000
MINUTE = 60_000_000
US = 1 / MINUTE  # one microsecond, in minutes
COLUMNS = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length", "is_reply",
           "is_quote", "reposts", "text", "reposts_now", "reposts_30m"]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-aggregation-check")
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


# --- Events ----------------------------------------------------------------------------------------

def _us(minute):
    return BASE_US + round(minute * MINUTE)


def _uri(key):
    return f"at://{AUTHOR}/{POST}/{key}"


def _fan(number):
    return f"did:plc:synthfan{number}"


def _event(minute, did, collection, operation, rkey, record=None):
    commit = {"operation": operation, "collection": collection, "rkey": rkey}
    if record is not None:
        commit["record"] = record
    return {"did": did, "time_us": _us(minute), "kind": "commit", "commit": commit}


def post(minute, key, **record):
    return _event(minute, AUTHOR, POST, "create", key,
                  {"text": f"text of {key}", "langs": ["en"], **record})


def delete(minute, key):
    return _event(minute, AUTHOR, POST, "delete", key)


def repost(minute, did, key, via=None):
    record = {"subject": {"uri": _uri(key)}}
    if via:
        record["via"] = {"uri": f"at://{via}/{REPOST}/via"}
    return _event(minute, did, REPOST, "create", "repost1", record)


def tick(minute):
    """Move the clock, with a repost of a post that was never seen."""
    return repost(minute, "did:plc:synthclock", "unseen")


# --- Running and observing -------------------------------------------------------------------------

def _run(spark, *batches, state=None):
    for events in batches:
        raw = spark.createDataFrame([(json.dumps(event).encode(),) for event in events],
                                    "value binary")
        # localCheckpoint computes the state now, as storing it between two micro-batches would.
        state = merge_events(state, parse_events(raw)).localCheckpoint()
    return state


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
    print("observed:", json.dumps(view, ensure_ascii=False, indent=1))
    return view


def _live(state):
    return _rows(live_posts(state))


def _expected(snapshot, created, key, reposts, reposts_now, reposts_30m):
    """The counts are written by hand in each test, not derived from `reposts`."""
    text = f"text of {key}"
    return {_uri(key): {
        "snapshot_ts": _us(snapshot), "post_uri": _uri(key), "author_did": AUTHOR,
        "created_at": _us(created), "lang": "en", "text_length": len(text), "is_reply": False,
        "is_quote": False, "reposts": [(did, _us(minute), via) for minute, did, via in reposts],
        "text": text, "reposts_now": reposts_now, "reposts_30m": reposts_30m}}


def _counts(view):
    return {uri.rsplit("/", 1)[-1]: (row["reposts_now"], row["reposts_30m"])
            for uri, row in view.items()}


# --- Shared fixtures -------------------------------------------------------------------------------

def _fixture_us(text):
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (moment - epoch) // timedelta(microseconds=1)


def _fixture_events():
    lines = (FIXTURES / "raw_events.tsv").read_text(encoding="utf-8").splitlines()
    return [json.loads(line.split("\t")[1]) for line in lines]


def test_shared_fixture_gives_exactly_its_live_posts(spark):
    expected = {}
    for line in (FIXTURES / "live_posts.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        assert list(row) == COLUMNS
        expected[row["post_uri"]] = {
            **row, "snapshot_ts": _fixture_us(row["snapshot_ts"]),
            "created_at": _fixture_us(row["created_at"]),
            "reposts": [(r["did"], _fixture_us(r["ts"]), r["via_did"]) for r in row["reposts"]]}
    events = _fixture_events()
    state = _run(spark, events)
    observed = _live(state)
    assert observed == expected
    assert _counts(observed) == {"synthpost1": (3, 2), "synthpost2": (1, 1), "synthpost3": (1, 0)}
    assert _live(_run(spark, events, events, state=state)) == expected


# --- Schema ----------------------------------------------------------------------------------------

def _plan_columns(table):
    """(name, Spark type) of each field in the table that describes `table` in PLAN.md."""
    header = "| Field | Type | Meaning |\n"
    plan = (ROOT / "PLAN.md").read_text(encoding="utf-8")
    [section] = [part for part in re.split(r"\n(?=\*\*`|#)", plan)
                 if part.startswith(f"**`{table}`**:") and header in part]
    columns = []
    for line in section.split(header)[1].splitlines()[1:]:  # after the |---| line
        if not line.startswith("|"):
            break
        names, kind = [cell.strip() for cell in line.split("|")[1:3]]
        if kind.startswith("array of struct"):
            fields = re.findall(r"`(\w+)` (\w+)", kind)
            kind = "array<struct<" + ",".join(f"{name}:{of}" for name, of in fields) + ">>"
        columns += [(name, kind) for name in re.findall(r"`(\w+)`", names)]
    return columns


def test_schema_matches_the_shared_contracts(spark):
    """Names, order and types, nested ones included. Nullability is what Spark infers, so it is not
    compared: the other tests compare the values."""
    observed = live_posts(_run(spark, [post(0, "a"), repost(1, _fan(1), "a")])).dtypes
    print("observed:", observed)
    schemas = json.loads((FIXTURES / "schemas.json").read_text(encoding="utf-8"))
    fixture = StructType.fromJson(schemas["live_posts"])
    assert observed == [(field.name, field.dataType.simpleString()) for field in fixture.fields]
    assert observed == _plan_columns("live_posts")
    assert observed[-2:] == [("reposts_now", "int"), ("reposts_30m", "int")]

    # What score() reads: PLAN.md gives it the first nine columns, shared with training_examples.
    training = _plan_columns("training_examples")
    assert observed[:9] == training[:9]
    assert [name for name, _ in training[9:]] == ["reposts_after", "spread_widely"]


@pytest.mark.parametrize("events", [
    pytest.param([], id="no-event"),
    pytest.param([tick(5)], id="no-post"),
    pytest.param([post(0, "a"), *[repost(n, _fan(n), "b") for n in range(1, 11)], post(0, "b")],
                 id="only-0-and-10-reposts"),
])
def test_nothing_to_return_keeps_the_schema(spark, events):
    posts = live_posts(_run(spark, events))
    some = live_posts(_run(spark, [post(0, "a"), repost(1, _fan(1), "a")]))
    assert posts.dtypes == some.dtypes
    assert _rows(posts) == {}


def test_recent_posts_is_called_once_and_its_columns_are_kept(spark, monkeypatch):
    calls = []

    def spy(state):
        calls.append(state)
        return recent_posts(state)

    monkeypatch.setattr(aggregation, "recent_posts", spy)
    state = _run(spark, [post(0, "a"), repost(1, _fan(1), "a", via=_fan(2)), tick(5)])
    posts = live_posts(state)
    assert len(calls) == 1 and calls[0] is state
    source = recent_posts(state)
    assert posts.columns[:10] == source.columns
    assert posts.select(source.columns).collect() == source.collect()


# --- Which posts, and their counts -----------------------------------------------------------------

# The clock ends at minute 100, so reposts count in reposts_30m after minute 70.
COUNTS = [
    post(0, "zero"),
    post(1, "one"), repost(90, _fan(1), "one", via=_fan(7)),
    # Accounts in the opposite order of time, to see that time decides. Three are after minute 70.
    post(2, "nine"), *[repost(64 + n, _fan(10 - n), "nine") for n in range(1, 10)],
    # Neither may be counted: with one of them, this post would have 10 reposts.
    repost(99, _fan(9), "nine"), repost(98, AUTHOR, "nine"),
    post(3, "ten"), *[repost(64 + n, _fan(n), "ten") for n in range(1, 11)],
    post(4, "only-author"), repost(80, AUTHOR, "only-author"),
    post(5, "deleted"), repost(81, _fan(1), "deleted"), delete(82, "deleted"),
    tick(100),
]
COUNTS_LIVE = {
    **_expected(100, 1, "one", [(90, _fan(1), _fan(7))], 1, 1),
    **_expected(100, 2, "nine", [
        (65, _fan(9), None), (66, _fan(8), None), (67, _fan(7), None), (68, _fan(6), None),
        (69, _fan(5), None), (70, _fan(4), None), (71, _fan(3), None), (72, _fan(2), None),
        (73, _fan(1), None)], 9, 3),
}


def test_only_posts_with_1_to_9_distinct_reposters(spark):
    state = _run(spark, COUNTS)
    sizes = {row.post_uri.rsplit("/", 1)[-1]: len(row.reposts)
             for row in recent_posts(state).collect()}
    assert sizes == {"zero": 0, "one": 1, "nine": 9, "ten": 10, "only-author": 0}
    assert _live(state) == COUNTS_LIVE


def test_replaying_twice_changes_nothing(spark):
    state = _run(spark, COUNTS)
    assert _live(state) == COUNTS_LIVE
    for replay in (COUNTS, COUNTS[::-1]):
        state = _run(spark, replay, state=state)
        assert _live(state) == COUNTS_LIVE


def test_post_leaves_at_its_tenth_reposter(spark):
    events = [post(0, "a"), *[repost(n, _fan(n), "a") for n in range(1, 10)]]
    state = _run(spark, events)
    assert _counts(_live(state)) == {"a": (9, 9)}
    assert _live(_run(spark, [repost(10, _fan(10), "a")], state=state)) == {}


def test_reposts_at_the_same_time_are_ordered_by_account(spark):
    events = [post(0, "a"), repost(10, _fan(3), "a"), repost(10, _fan(1), "a", via=_fan(3)),
              repost(10, _fan(2), "a"), repost(9, _fan(4), "a")]
    expected = _expected(10, 0, "a", [(9, _fan(4), None), (10, _fan(1), _fan(3)),
                                      (10, _fan(2), None), (10, _fan(3), None)], 4, 4)
    for order in (events, events[::-1]):
        assert _live(_run(spark, order)) == expected


def test_snapshot_is_shared_and_can_come_from_a_post_left_out(spark):
    """The latest event creates a labelled post. It also decides what the last 30 minutes are."""
    events = [post(0, "a"), repost(65, _fan(1), "a"), post(50, "b"), repost(75, _fan(2), "b")]
    before = {**_expected(75, 0, "a", [(65, _fan(1), None)], 1, 1),
              **_expected(75, 50, "b", [(75, _fan(2), None)], 1, 1)}
    state = _run(spark, events)
    assert _live(state) == before
    labelled = post(100, "labelled", labels={"values": [{"val": "porn"}]})
    after = {**_expected(100, 0, "a", [(65, _fan(1), None)], 1, 0),
             **_expected(100, 50, "b", [(75, _fan(2), None)], 1, 1)}
    assert _live(_run(spark, [labelled], state=state)) == after


# --- Exact limits, to compare with Module C --------------------------------------------------------

def test_30_minutes_limit(spark):
    """At minute 100: later than minute 70, up to and including minute 100."""
    times = {"before": 70 - US, "at": 70, "after": 70 + US, "now": 100}
    events = [event for key, minute in times.items()
              for event in (post(0, key), repost(minute, _fan(1), key))]
    state = _run(spark, events)
    expected = {}
    for key, reposts_30m in {"before": 0, "at": 0, "after": 1, "now": 1}.items():
        expected |= _expected(100, 0, key, [(times[key], _fan(1), None)], 1, reposts_30m)
    assert _live(state) == expected

    # One microsecond later, the repost that was just inside is exactly at the limit.
    later = _live(_run(spark, [tick(100 + US)], state=state))
    assert _counts(later) == {"before": (1, 0), "at": (1, 0), "after": (1, 0), "now": (1, 1)}
    assert {row["snapshot_ts"] for row in later.values()} == {_us(100) + 1}


def test_3_hours_limit(spark):
    """At minute 180: created at minute 0 or later."""
    times = {"before": -US, "at": 0, "after": US}
    events = [event for key, minute in times.items()
              for event in (post(minute, key), repost(170, _fan(1), key))]
    state = _run(spark, [*events, tick(180)])
    assert _live(state) == {
        **_expected(180, 0, "at", [(170, _fan(1), None)], 1, 1),
        **_expected(180, US, "after", [(170, _fan(1), None)], 1, 1)}
    later = _live(_run(spark, [tick(180 + US)], state=state))
    assert later == _expected(180 + US, US, "after", [(170, _fan(1), None)], 1, 1)
