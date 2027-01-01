"""Check speed/post_state.py on synthetic events. Needs Spark with Delta, but no Kafka or network.

Run inside the shared Spark image (see speed/README.md). Events are JSON messages read by the real
parser. Times are given in minutes after BASE_US.

SCENARIOS records what Module B expects for edits, deletes, labels and exact limits. It is meant to
be compared with Module C later: nothing here shows that C agrees.
"""
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from speed.event_parser import parse_events
from speed.post_state import merge_events, recent_posts

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "module_b"
POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
AUTHOR = "did:plc:synthauthor"
BASE_US = 1798401600000000
MINUTE = 60_000_000
US = 1 / MINUTE  # one microsecond, in minutes


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-state-check")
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


def post(minute, key="post1", text="original", operation="create", **record):
    return _event(minute, AUTHOR, POST, operation, key, {"text": text, **record})


def edit(minute, key="post1", text="edited", **record):
    return post(minute, key, text, "update", **record)


def delete(minute, key="post1"):
    return _event(minute, AUTHOR, POST, "delete", key)


def repost(minute, did, key="post1", via=None, operation="create"):
    record = {"subject": {"uri": _uri(key)}}
    if via:
        record["via"] = {"uri": f"at://{via}/{REPOST}/via"}
    return _event(minute, did, REPOST, operation, "repost1", record)


def tick(minute):
    """Move the clock, with a repost of a post that was never seen."""
    return repost(minute, "did:plc:synthclock", "unseen")


def labels(*values):
    return {"labels": {"values": [{"val": value} for value in values]}}


# --- Running and observing -------------------------------------------------------------------------

def _parsed(spark, events):
    rows = [(json.dumps(event).encode(),) for event in events]
    return parse_events(spark.createDataFrame(rows, "value binary"))


def _merge(spark, state, events):
    # localCheckpoint computes the state now, as storing it between two micro-batches would.
    return merge_events(state, _parsed(spark, events)).localCheckpoint()


def _run(spark, *batches):
    state = None
    for events in batches:
        state = _merge(spark, state, events)
    return state


MARKER = ["event_type", "operation", "event_ts", "post_uri"]
CONTENT = ["author_did", "did", "via_did", "lang", "text", "text_length", "is_reply", "is_quote",
           "labels"]
MARKER_SIZE = len(MARKER)
NO_CONTENT = (None,) * len(CONTENT)


def _rows(state):
    """Every field of the state, as a sorted list so that a duplicate is visible."""
    rows = state.selectExpr("event_type", "operation", "unix_micros(event_ts)", "post_uri",
                            *CONTENT).collect()
    # repr, because null cannot be compared with text.
    return sorted((tuple(tuple(value) if isinstance(value, list) else value for value in row)
                   for row in rows), key=repr)


def _marker(event):
    """What stays of a create or delete of a post after 3 hours."""
    commit = event["commit"]
    return ("post", commit["operation"], event["time_us"], _uri(commit["rkey"]),
            *NO_CONTENT)


def _full(event):
    commit, did = event["commit"], event["did"]
    record = commit.get("record")
    if commit["collection"] == REPOST:
        uri = record["subject"]["uri"]
        via = record["via"]["uri"].split("/")[2] if "via" in record else None
        return ("repost", commit["operation"], event["time_us"], uri, uri.split("/")[2], did, via,
                *[None] * 6)
    content = [None] * 6
    if record is not None:
        values = record.get("labels", {"values": []})["values"]
        content = [record.get("langs", ["?"])[0], record["text"], len(record["text"]), False, False,
                   tuple(value["val"] for value in values)]
    return ("post", commit["operation"], event["time_us"], _uri(commit["rkey"]), did, did, None,
            *content)


def _retained(events, clock):
    """Rows that the state must hold when the clock is at this minute: the rule, in plain Python."""
    rows = set()
    for event in events:
        commit = event["commit"]
        if event["time_us"] >= _us(clock - 180):
            rows.add(_full(event))
        elif (commit["collection"] == POST and commit["operation"] in ("create", "delete")
              and event["time_us"] >= _us(clock - 360)):
            rows.add(_marker(event))
    return sorted(rows, key=repr)


def _store(spark, table, events):
    """The way a job would use it: read the Delta table, merge, overwrite, read again."""
    state = spark.read.format("delta").load(table) if Path(table).exists() else None
    merge_events(state, _parsed(spark, events)).write.format("delta").mode("overwrite").save(table)
    return spark.read.format("delta").load(table)


def _view(state):
    """Recent posts by address, with times in microseconds: datetimes depend on the local zone."""
    rows = recent_posts(state).selectExpr(
        "unix_micros(snapshot_ts) AS snapshot_us", "post_uri", "author_did",
        "unix_micros(created_at) AS created_us", "lang", "text_length", "is_reply", "is_quote",
        "transform(reposts, r -> struct(r.did, unix_micros(r.ts) AS us, r.via_did)) AS reposts",
        "text").collect()
    view = {row.post_uri: {**row.asDict(), "reposts": [tuple(r) for r in row.reposts]}
            for row in rows}
    assert len(view) == len(rows), "a post appears twice"
    print("observed:", json.dumps(view, ensure_ascii=False, indent=1))
    return view


def _summary(view):
    return {uri: (row["created_us"], row["text"], [(did, us) for did, us, _ in row["reposts"]])
            for uri, row in view.items()}


def _expected(minute, text, reposts=()):
    return _us(minute), text, [(did, _us(at)) for did, at in reposts]


# --- Shared fixture and schema ---------------------------------------------------------------------

def _fixture_us(text):
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (moment - epoch) // timedelta(microseconds=1)


def test_fixture_gives_the_live_posts_and_the_post_without_a_repost(spark):
    raw = (FIXTURES / "raw_events.tsv").read_text(encoding="utf-8").splitlines()
    events = [json.loads(line.split("\t")[1]) for line in raw]
    expected = {}
    for line in (FIXTURES / "live_posts.jsonl").read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        expected[row["post_uri"]] = {
            "snapshot_us": _fixture_us(row["snapshot_ts"]),
            "created_us": _fixture_us(row["created_at"]),
            "reposts": [(r["did"], _fixture_us(r["ts"]), r["via_did"]) for r in row["reposts"]],
            **{name: row[name] for name in ("post_uri", "author_did", "lang", "text_length",
                                            "is_reply", "is_quote", "text")}}
    silent = f"at://did:plc:synthauthor6/{POST}/synthpost6"
    expected[silent] = {
        "snapshot_us": 1798408800000000, "post_uri": silent, "author_did": "did:plc:synthauthor6",
        "created_us": 1798405300000000, "lang": "en", "text_length": 31, "is_reply": False,
        "is_quote": False, "reposts": [], "text": "Synthetic post without a repost"}
    assert len(expected) == 4
    assert _view(_run(spark, events)) == expected


def test_schemas(spark):
    batch = _parsed(spark, [post(0)])
    state = merge_events(None, batch)
    assert state.dtypes == batch.dtypes
    assert sorted(state.columns) == sorted(MARKER + CONTENT), "_rows must compare every field"
    assert merge_events(state, batch).dtypes == state.dtypes
    live = StructType.fromJson(json.loads((FIXTURES / "schemas.json").read_text())["live_posts"])
    assert recent_posts(state).schema.simpleString() == StructType(live.fields[:10]).simpleString()


# --- Order, duplicates and bounds ------------------------------------------------------------------

# The clock ends at minute 200, so the oldest recent minute is 20.
MIXED = [
    post(0, "old"), repost(5, _fan(1), "old"),
    post(20, "labelled", **labels("porn")),
    post(30, "a"), repost(40, _fan(1), "a"), repost(45, AUTHOR, "a"), repost(50, _fan(2), "a"),
    repost(60, _fan(1), "a"), edit(100, "a"),
    post(35, "quiet"),
    post(60, "deleted"), repost(61, _fan(1), "deleted"), delete(70, "deleted"),
    post(80, "relabelled"), edit(90, "relabelled", **labels("nudity")),
    repost(95, _fan(3), "unseen"),
    post(200, "new"),
]
MIXED_VIEW = {
    _uri("a"): _expected(30, "edited", [(_fan(1), 40), (_fan(2), 50)]),
    _uri("quiet"): _expected(35, "original"),
    _uri("new"): _expected(200, "original"),
}


def _orders():
    delivered = MIXED + MIXED[::2]
    yield "in-order", delivered
    yield "reversed", delivered[::-1]
    for seed in range(3):
        yield f"seed-{seed}", random.Random(seed).sample(delivered, len(delivered))


@pytest.mark.parametrize("events", [pytest.param(events, id=name) for name, events in _orders()])
def test_late_and_duplicate_events_give_the_same_state(spark, events):
    state, clock = None, 0
    for start in range(0, len(events), 6):
        state = _merge(spark, state, events[start:start + 6])
        previous, clock = clock, max(key[2] for key in _rows(state))
        assert clock >= previous
        assert clock == max(event["time_us"] for event in events[:start + 6])
    assert _rows(state) == _retained(MIXED, 200)
    view = _view(state)
    assert _summary(view) == MIXED_VIEW
    assert {row["snapshot_us"] for row in view.values()} == {_us(200)}


def test_replaying_everything_changes_nothing(spark):
    once = _run(spark, MIXED)
    twice = _merge(spark, once, MIXED)
    assert _rows(twice) == _rows(once)
    assert _view(twice) == _view(once)


def test_empty_batch_changes_nothing(spark):
    state = _run(spark, MIXED)
    assert _rows(_merge(spark, state, [])) == _rows(state)
    empty = _run(spark, [])
    assert (_rows(empty), _view(empty)) == ([], {})


def test_state_is_bounded_while_time_passes(spark):
    """A post, an edit and a repost every 30 minutes for 10 hours: 3 hours stay, 6 for markers."""
    state, events = None, []
    for minute in range(0, 601, 30):
        key = f"p{minute}"
        new = [post(minute, key), edit(minute, key), repost(minute, _fan(1), key)]
        events += new
        state = _merge(spark, state, new)
        rows = _rows(state)
        assert rows == _retained(events, minute)
        recent = [_us(at) for at in range(max(0, minute - 180), minute + 1, 30)]
        history = [_us(at) for at in range(max(0, minute - 360), minute + 1, 30)]
        # Sorted rows: creates of posts, then updates of posts, then reposts.
        assert [row[2] for row in rows] == history + recent + recent
        assert [row[2] for row in rows if row[1] == "create" and row[0] == "post"
                and row[MARKER_SIZE:] != NO_CONTENT] == recent
    assert set(_view(state)) == {_uri(f"p{at}") for at in range(420, 601, 30)}


# All at minute 20: two versions of a create, an edit, a repost, and the delete of another post.
# 200 is their last minute with content, 380 the last minute of the markers.
CONTENT_EVENTS = [
    post(20, "a", text="expired text", langs=["en"], **labels("porn")),
    post(20, "a", text="expired version"),
    edit(20, "a", text="expired edit"), repost(20, _fan(1), "a", via=_fan(2)),
    delete(20, "b"),
]


@pytest.mark.parametrize("content_first", [True, False], ids=["expires-in-state", "arrives-late"])
def test_content_is_gone_one_microsecond_after_3_hours(spark, tmp_path, content_first):
    """B005-L03: only markers stay, in Delta too, and a full replay changes nothing."""
    table = str(tmp_path / "state")
    if content_first:
        state = _store(spark, table, [*CONTENT_EVENTS, tick(200)])
        assert _rows(state) == _retained([*CONTENT_EVENTS, tick(200)], 200)
        assert len(_rows(state)) == 6
        assert "expired text" in repr(_rows(state))
        batches = [[tick(200 + US)], CONTENT_EVENTS, CONTENT_EVENTS[::-1]]
    else:
        _store(spark, table, [tick(200 + US)])
        batches = [CONTENT_EVENTS, CONTENT_EVENTS[::-1]]
    for events in batches:
        state = _store(spark, table, events)
        rows = [row for row in _rows(state) if row[2] == _us(20)]
        assert rows == [("post", "create", _us(20), _uri("a"), *NO_CONTENT),
                        ("post", "delete", _us(20), _uri("b"), *NO_CONTENT)]
        stored = repr(_rows(state))
        assert "expired" not in stored and "porn" not in stored and _fan(1) not in stored
        assert max(row[2] for row in _rows(state)) == _us(200 + US)
        assert _view(state) == {}

    # Markers expire too, and a replay does not bring them back.
    state = _store(spark, table, [tick(380)])
    assert [row[2] for row in _rows(state) if row[0] == "post"] == [_us(20), _us(20)]
    for events in ([tick(380 + US)], CONTENT_EVENTS):
        state = _store(spark, table, events)
        assert [row for row in _rows(state) if row[0] == "post"] == []


def test_marker_at_6_hours_decides_for_a_post_at_3_hours(spark):
    """The oldest marker that matters: both events are exactly at their limit."""
    events = [post(0), post(180, text="again"), tick(360)]
    for batches in ([events], [[event] for event in events], [[event] for event in events[::-1]]):
        state = _run(spark, *batches)
        assert _rows(state) == _retained(events, 360)
        assert _view(state) == {}
        separated = _merge(spark, state, [delete(90)])
        assert _rows(separated) == _retained([*events, delete(90)], 360)
        assert _summary(_view(separated)) == {_uri("post1"): _expected(180, "again")}


def test_exact_limits_of_what_is_kept(spark):
    at_limit = [post(40, "a"), delete(40, "b"), edit(220, "a"), repost(220, _fan(1), "a")]
    too_old = [post(40 - US, "c"), delete(40 - US, "d"), edit(220 - US, "c"),
               repost(220 - US, _fan(1), "c")]
    clock = tick(400)
    for batches in ([at_limit + too_old + [clock]], [at_limit + too_old, [clock]],
                    [[clock], too_old, at_limit]):
        state = _run(spark, *batches)
        [create, deletion, *recent] = at_limit
        assert _rows(state) == sorted(
            [_marker(create), _marker(deletion), *map(_full, recent), _full(clock)], key=repr)
        assert _view(state) == {}


def test_event_older_than_the_window_does_not_move_the_clock_back(spark):
    before = _run(spark, [post(100), tick(200)])
    late = [post(20 - US, "late"), post(20, "just-in-time")]
    after = _merge(spark, before, late)
    assert _rows(after) == sorted([*_rows(before), _marker(late[0]), _full(late[1])], key=repr)
    view = _view(after)
    assert set(view) == {_uri("post1"), _uri("just-in-time")}
    assert {row["snapshot_us"] for row in view.values()} == {_us(200)}


def test_state_survives_storage_in_delta(spark, tmp_path):
    """One batch is run twice, as after a restart."""
    for events in (MIXED[:6], MIXED[6:12], MIXED[6:12], MIXED[12:]):
        stored = _store(spark, str(tmp_path / "state"), events)
    assert _rows(stored) == _rows(_run(spark, MIXED))
    assert _summary(_view(stored)) == MIXED_VIEW


# --- Decisions of B, to compare with C later (B003-L02) --------------------------------------------

HIDDEN = None
# name: (events, expected state of post1, or HIDDEN if it must not appear)
SCENARIOS = {
    # Edits
    "edit-replaces-content-not-time": ([post(0), edit(10)], _expected(0, "edited")),
    "latest-edit-wins": ([post(0), edit(10, text="first"), edit(20, text="second")],
                         _expected(0, "second")),
    "edit-without-create": ([edit(10), repost(11, _fan(1))], HIDDEN),
    "edit-dated-before-create": ([edit(5), post(10)], _expected(10, "original")),
    "edit-at-the-time-of-create": ([post(0), edit(0)], _expected(0, "edited")),
    "edit-keeps-reposts": ([post(0), repost(5, _fan(1)), edit(10)],
                           _expected(0, "edited", [(_fan(1), 5)])),
    # Labels
    "labelled": ([post(0, **labels("porn"))], HIDDEN),
    "label-added": ([post(0), edit(10, **labels("porn"))], HIDDEN),
    "label-removed": ([post(0, **labels("porn")), repost(5, _fan(1)), edit(10)],
                      _expected(0, "edited", [(_fan(1), 5)])),
    "label-added-and-removed-together": ([post(0), edit(10, **labels("porn")), edit(10)], HIDDEN),
    "labels-null": ([post(0, labels=None)], _expected(0, "original")),
    "labels-no-value": ([post(0, **labels())], _expected(0, "original")),
    "labels-empty-text": ([post(0, **labels(""))], _expected(0, "original")),
    "labels-unreadable": ([post(0, labels="porn")], _expected(0, "original")),
    "label-one-value-among-empty": ([post(0, **labels("", "nudity"))], HIDDEN),
    "label-not-about-content": ([post(0, **labels("!no-unauthenticated"))], HIDDEN),
    # Deletes
    "deleted": ([post(0), repost(5, _fan(1)), delete(10)], HIDDEN),
    "delete-then-edit": ([post(0), delete(10), edit(20)], HIDDEN),
    "delete-at-the-time-of-create": ([post(0), delete(0)], HIDDEN),
    "delete-then-create": (
        [post(0), repost(5, _fan(1)), edit(6), delete(10), post(20, text="again"),
         repost(25, _fan(2))],
        _expected(20, "again", [(_fan(2), 25)])),
    # Expiry, measured from the first create
    "exactly-3-hours": ([post(0), tick(180)], _expected(0, "original")),
    "one-microsecond-more": ([post(0), tick(180 + US)], HIDDEN),
    "edit-does-not-extend": ([post(0), edit(170), repost(175, _fan(1)), tick(180 + US)], HIDDEN),
    "repeated-create-does-not-extend": ([post(0), post(60), tick(200)], HIDDEN),
    "repeated-create-keeps-the-first-time": ([post(0), post(60, text="again"), tick(100)],
                                             _expected(0, "again")),
    "create-repeated-after-exactly-3-hours": ([post(0), post(180), tick(200)], HIDDEN),
    "create-after-a-longer-silence-is-new": ([post(0), post(180 + US, text="again"), tick(200)],
                                             _expected(180 + US, "again")),
    # Reposts
    "one-account-counts-once": (
        [post(0), repost(5, _fan(1)), repost(9, _fan(1)), repost(7, _fan(2))],
        _expected(0, "original", [(_fan(1), 5), (_fan(2), 7)])),
    "author-reposts-themselves": ([post(0), repost(5, AUTHOR)], _expected(0, "original")),
    "repost-of-unseen-post": ([repost(5, _fan(1))], HIDDEN),
    "repost-at-the-time-of-create": ([post(0), repost(0, _fan(1))],
                                     _expected(0, "original", [(_fan(1), 0)])),
    "repost-dated-before-create": ([repost(5 - US, _fan(1)), post(5)], _expected(5, "original")),
    "repost-update-is-not-a-repost": ([post(0), repost(5, _fan(1), operation="update")],
                                      _expected(0, "original")),
    "more-than-9-reposts-are-kept": (
        [post(0), *[repost(n, _fan(n)) for n in range(1, 13)]],
        _expected(0, "original", [(_fan(n), n) for n in range(1, 13)])),
}


@pytest.mark.parametrize("events, expected", SCENARIOS.values(), ids=SCENARIOS)
def test_scenario(spark, events, expected):
    """Same result in one batch, and in two batches with the latest events first."""
    middle = len(events) // 2
    for batches in ([events], [events[middle:], events[:middle]]):
        observed = _summary(_view(_run(spark, *batches))).get(_uri("post1"), HIDDEN)
        print("expected:", expected, "observed:", observed)
        assert observed == expected


def test_repeated_create_stays_expired_as_batches_arrive(spark):
    """The second create never replaces the first, even once both have left the state."""
    state = _run(spark, [post(0), post(60)], [tick(200)])
    for events in ([], [post(60)], [post(0)], [tick(230)], [tick(240 + US)], [tick(360 + US)],
                   [post(0)], [post(60)], [tick(420 + US)], [post(0), post(60)]):
        state = _merge(spark, state, events)
        assert _view(state) == {}
    assert [key for key in _rows(state) if key[0] == "post"] == []


def test_new_post_is_the_same_before_and_after_the_old_create_leaves(spark):
    """A create after more than 3 hours of silence: forgetting the first one changes nothing."""
    state = _run(spark, [post(0), post(200, text="again"), tick(200)])
    for events in ([], [tick(360)], [tick(360 + US)], [post(0)], [tick(380)]):
        state = _merge(spark, state, events)
        assert _summary(_view(state)) == {_uri("post1"): _expected(200, "again")}
    assert _view(_merge(spark, state, [tick(380 + US)])) == {}


OLD = [post(0), repost(2, _fan(1)), edit(3), delete(5)]
NEW = [post(60, text="again"), repost(70, _fan(2))]


@pytest.mark.parametrize("arrivals", [
    pytest.param([OLD + NEW, [tick(200)]], id="new-post-seen-in-time"),
    # Between the last two batches, nothing about the post is recent any more.
    pytest.param([OLD, [tick(200)], NEW], id="new-post-seen-after-an-empty-interval"),
    pytest.param([[post(0), delete(5)], [tick(200)], NEW], id="only-create-and-delete-before"),
])
def test_replaying_expired_events_does_not_hide_the_new_post(spark, tmp_path, arrivals):
    """B005-L01: the first create comes back alone, long after its delete."""
    table = str(tmp_path / "state")
    for events in arrivals:
        state = _store(spark, table, events)
    keys, view = _rows(state), _view(state)
    assert keys == _retained(OLD + NEW + [tick(200)], 200)
    assert _summary(view) == {_uri("post1"): _expected(60, "again", [(_fan(2), 70)])}
    assert view[_uri("post1")]["snapshot_us"] == _us(200)

    # The first create alone, twice, then each other old event alone, then everything.
    for events in ([post(0)], [post(0)], *[[event] for event in OLD[1:]], OLD + NEW):
        state = _store(spark, table, events)
        assert _rows(state) == keys
        assert _view(state) == view


def test_late_delete_does_not_make_an_expired_post_recent(spark, tmp_path):
    """B005-L02: after the delete at 5, the post starts at 10. The create at 60 only repeats it."""
    creates = [post(0), post(10), post(60)]
    others = [repost(70, _fan(1)), tick(200)]
    together = _run(spark, creates + others + [delete(5)])
    assert _rows(together) == _retained(creates + others + [delete(5)], 200)
    assert _view(together) == {}

    table = str(tmp_path / "state")
    clock = 0
    for events in (creates, others, [delete(5)], [post(10)], [post(0)], [post(60)], [delete(5)]):
        state = _store(spark, table, events)
        previous, clock = clock, max(key[2] for key in _rows(state))
        assert clock >= previous
        if clock == _us(200):
            assert _view(state) == {}
    assert clock == _us(200)
    assert _rows(state) == _rows(together)


LIFECYCLES = {
    "recreated": (OLD + NEW + [tick(200)], _expected(60, "again", [(_fan(2), 70)])),
    "repeated-after-delete": (
        [post(0), delete(5), post(10), post(60), repost(70, _fan(1)), tick(200)], HIDDEN),
}


@pytest.mark.parametrize("seed", range(3))
@pytest.mark.parametrize("events, expected", LIFECYCLES.values(), ids=LIFECYCLES)
def test_one_event_per_batch_in_any_order_gives_the_same_result(spark, events, expected, seed):
    order = random.Random(seed).sample(events, len(events))
    state = _run(spark, *[[event] for event in order])
    assert _rows(state) == _retained(events, 200)
    assert _summary(_view(state)).get(_uri("post1"), HIDDEN) == expected


@pytest.mark.parametrize("batches", [
    pytest.param([[post(60), tick(200)], [post(0), delete(5)]], id="old-events-arrive-late"),
    pytest.param([[post(60), tick(200)], [post(0)], [delete(5)]], id="old-delete-arrives-last"),
    pytest.param([[post(60), tick(200)], [delete(5)], [post(0)]], id="old-create-arrives-last"),
    pytest.param([[post(0), delete(5)], [tick(200)], [post(60)], [post(0)]],
                 id="new-create-arrives-late"),
])
def test_expired_delete_still_separates_two_posts(spark, batches):
    state = _run(spark, *batches)
    assert _summary(_view(state)) == {_uri("post1"): _expected(60, "original")}
    assert _rows(state) == _retained([post(0), delete(5), post(60), tick(200)], 200)


def test_replayed_creates_do_not_revive_a_deleted_post(spark):
    state = _run(spark, [post(0), delete(5), post(60)], [tick(200)], [delete(100)])
    for events in ([post(0)], [post(60)], [tick(250)], [post(60)]):
        state = _merge(spark, state, events)
        assert _view(state) == {}


def test_same_account_counts_for_each_post(spark):
    view = _view(_run(spark, [post(0, "a"), post(1, "b"), repost(5, _fan(1), "a"),
                              repost(6, _fan(1), "b")]))
    assert _summary(view) == {
        _uri("a"): _expected(0, "original", [(_fan(1), 5)]),
        _uri("b"): _expected(1, "original", [(_fan(1), 6)])}


def test_via_did_comes_from_the_first_repost(spark):
    events = [post(0), repost(5, _fan(1)), repost(6, _fan(1), via=_fan(9)),
              repost(7, _fan(2)), repost(7, _fan(2), via=_fan(8))]
    for order in (events, events[::-1]):
        [row] = _view(_run(spark, order)).values()
        assert row["reposts"] == [(_fan(1), _us(5), None), (_fan(2), _us(7), _fan(8))]


def test_session_is_utc(spark):
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
