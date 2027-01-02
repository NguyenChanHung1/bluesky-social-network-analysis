"""Check batch/gold/training_examples.py on hand-built silver tables. Needs Spark, but no network.

Run inside the shared Spark image. Times are given in minutes after SNAPSHOT, a full hour.
"""
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession

from batch.gold.training_examples import build_training_examples

SNAPSHOT = datetime(2026, 12, 27, 12, tzinfo=timezone.utc)
HOUR = 60
US = 1 / 60_000_000  # one microsecond, in minutes
AUTHOR = "did:plc:author"
POSTS = ("post_uri string, author_did string, created_at timestamp, text string, lang string, "
         "reply_to_did string, quote_of_did string, is_adult boolean")
REPOSTS = "post_uri string, author_did string, did string, ts timestamp, via_did string"
SCHEMA = [
    ("snapshot_ts", "timestamp"), ("post_uri", "string"), ("author_did", "string"),
    ("created_at", "timestamp"), ("lang", "string"), ("text_length", "int"),
    ("is_reply", "boolean"), ("is_quote", "boolean"),
    ("reposts", "array<struct<did:string,ts:timestamp,via_did:string>>"),
    ("reposts_after", "int"), ("spread_widely", "boolean"),
]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("c-training-examples-check")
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


# --- Silver rows -----------------------------------------------------------------------------------

def at(minute):
    return SNAPSHOT + timedelta(microseconds=round(minute * 60_000_000))


def post(minute, uri, text="hello", reply_to=None, quote_of=None, adult=False):
    return (uri, AUTHOR, at(minute), text, "en", reply_to, quote_of, adult)


def repost(minute, uri, did, via=None):
    return (uri, AUTHOR, did, at(minute), via)


def fans(count, minute, uri, prefix="fan"):
    return [repost(minute, uri, f"{prefix}{number}") for number in range(count)]


# --- Running and observing -------------------------------------------------------------------------

def _build(spark, posts, reposts, snapshots=(SNAPSHOT,)):
    return build_training_examples(
        spark.createDataFrame(posts, POSTS), spark.createDataFrame(reposts, REPOSTS),
        None if snapshots is None else list(snapshots))


def _rows(examples):
    """Rows by (snapshot, post), times in minutes after SNAPSHOT: datetimes depend on the zone."""
    minutes = f"(unix_micros({{}}) - {round(SNAPSHOT.timestamp()) * 1_000_000}) / 60000000D"
    rows = examples.selectExpr(
        f"{minutes.format('snapshot_ts')} AS snapshot", "post_uri", "author_did",
        f"{minutes.format('created_at')} AS created", "lang", "text_length", "is_reply", "is_quote",
        f"transform(reposts, r -> struct(r.did, {minutes.format('r.ts')} AS ts, r.via_did)) "
        "AS reposts", "reposts_after", "spread_widely").collect()
    view = {(row.snapshot, row.post_uri):
            {**row.asDict(), "reposts": [tuple(r) for r in row.reposts]}
            for row in rows}
    assert len(view) == len(rows), "a post appears twice in a snapshot"
    return view


def _uris(view):
    return {uri for _, uri in view}


# --- Format ----------------------------------------------------------------------------------------

def test_output_has_exactly_the_columns_of_the_plan(spark):
    examples = _build(spark, [post(-10, "a")], [repost(-5, "a", "x")])
    assert examples.dtypes == SCHEMA


def test_every_field_of_an_example_is_filled(spark):
    view = _rows(_build(
        spark,
        [post(-60, "a", text="né 👇", reply_to="did:plc:other"),
         post(-60, "b", quote_of="q", text="")],
        [repost(-10, "a", "y", via="x"), repost(-50, "a", "x"), repost(5, "a", "z"),
         repost(-10, "b", "x")]))
    assert view[0, "a"] == {
        "snapshot": 0, "post_uri": "a", "author_did": AUTHOR, "created": -60, "lang": "en",
        "text_length": 4, "is_reply": True, "is_quote": False,
        "reposts": [("x", -50, None), ("y", -10, "x")], "reposts_after": 1, "spread_widely": True}
    assert (view[0, "b"]["text_length"], view[0, "b"]["is_reply"], view[0, "b"]["is_quote"]) == (
        0, False, True)


def test_reposts_of_the_same_moment_are_ordered_by_account(spark):
    view = _rows(_build(spark, [post(-60, "a")],
                        [repost(-10, "a", "c"), repost(-10, "a", "b"), repost(-20, "a", "d")]))
    assert [did for did, _, _ in view[0, "a"]["reposts"]] == ["d", "b", "c"]


# --- Time limits -----------------------------------------------------------------------------------

def test_reposts_stop_at_the_snapshot_and_the_outcome_starts_after_it(spark):
    times = {"now": 0, "next": US, "last": 6 * HOUR, "too_late": 6 * HOUR + US}
    view = _rows(_build(spark, [post(-60, "a")],
                        [repost(minute, "a", did) for did, minute in times.items()]))
    assert view[0, "a"]["reposts"] == [("now", 0, None)]
    assert view[0, "a"]["reposts_after"] == 2


def test_post_exactly_3_hours_old_is_included_and_one_microsecond_older_is_not(spark):
    view = _rows(_build(spark, [post(-3 * HOUR, "limit"), post(-3 * HOUR - US, "older")],
                        [repost(-5, "limit", "x"), repost(-5, "older", "x")]))
    assert _uris(view) == {"limit"}


def test_post_created_after_the_snapshot_is_not_in_it(spark):
    view = _rows(_build(spark, [post(0, "now"), post(US, "future")],
                        [repost(0, "now", "x"), repost(1, "future", "x")]))
    assert _uris(view) == {"now"}


def test_post_appears_in_each_hourly_snapshot_with_more_reposts(spark):
    snapshots = [at(hour * HOUR) for hour in range(-1, 5)]
    view = _rows(_build(spark, [post(0, "a")],
                        [repost(0, "a", "r0"), repost(30, "a", "r1"), repost(90, "a", "r2"),
                         repost(150, "a", "r3"), repost(200, "a", "r4")], snapshots))
    assert {snapshot / HOUR: (len(row["reposts"]), row["reposts_after"])
            for (snapshot, _), row in view.items()} == {0: (1, 4), 1: (2, 3), 2: (3, 2), 3: (4, 1)}
    assert all(ts <= snapshot for (snapshot, _), row in view.items() for _, ts, _ in row["reposts"])


def test_snapshots_outside_the_full_hour_are_used_as_given(spark):
    view = _rows(_build(spark, [post(-170, "a"), post(-149, "b")],
                        [repost(-100, "a", "x"), repost(-100, "b", "x")], [at(30)]))
    assert set(view) == {(30, "b")}


# --- What counts -----------------------------------------------------------------------------------

def test_adult_posts_self_reposts_early_reposts_and_unknown_posts_are_ignored(spark):
    view = _rows(_build(
        spark,
        [post(-60, "adult", adult=True), post(-60, "self"), post(-60, "early"), post(-60, "good")],
        [repost(-5, "adult", "x"), repost(-5, "self", AUTHOR), repost(-61, "early", "x"),
         repost(-5, "unknown", "x"),
         repost(-60, "good", "x"), repost(-61, "good", "y"), repost(5, "good", AUTHOR)]))
    assert _uris(view) == {"good"}
    assert view[0, "good"]["reposts"] == [("x", -60, None)]
    assert view[0, "good"]["reposts_after"] == 0


# --- Top 1% ----------------------------------------------------------------------------------------

def _crowd(count):
    """Posts with one repost before the snapshot and one after."""
    uris = [f"crowd{number}" for number in range(count)]
    return ([post(-60, uri) for uri in uris],
            [row for uri in uris for row in (repost(-5, uri, "x"), repost(5, uri, "y"))])


def test_posts_with_10_reposts_are_not_returned_but_count_in_the_top_1_percent(spark):
    posts, reposts = _crowd(99)
    posts += [post(-60, "small")]
    reposts += fans(9, -5, "small") + fans(20, 5, "small", "later")
    alone = _rows(_build(spark, posts, reposts))
    assert len(alone) == 100
    assert {uri for (_, uri), row in alone.items() if row["spread_widely"]} == {"small"}

    # Three bigger posts take the whole top 1%, and "small" is no longer in it.
    for big in ("big0", "big1", "big2"):
        posts.append(post(-60, big))
        reposts += fans(10, -5, big) + fans(30, 5, big, "later")
    with_big = _rows(_build(spark, posts, reposts))
    assert _uris(with_big) == _uris(alone)
    assert not any(row["spread_widely"] for row in with_big.values())


def test_top_1_percent_is_computed_for_each_snapshot(spark):
    posts, reposts = _crowd(99)
    posts.append(post(-60, "burst"))
    reposts += [repost(-5, "burst", "x")] + fans(5, 30, "burst")
    view = _rows(_build(spark, posts, reposts, [SNAPSHOT, at(HOUR)]))
    assert {key for key, row in view.items() if row["spread_widely"]} == {(0, "burst")}


def test_post_without_later_reposts_never_spreads_widely(spark):
    view = _rows(_build(spark, [post(-60, "a"), post(-60, "b")],
                        [repost(-5, "a", "x"), repost(-5, "b", "x")]))
    assert [row["spread_widely"] for row in view.values()] == [False, False]


# --- Default snapshots -----------------------------------------------------------------------------

def _default_snapshots(spark, start, end):
    """Snapshots chosen when the data goes from `start` to `end`, with a post in every one."""
    posts = [post(start, "first")] + [post(hour * HOUR, f"p{hour}") for hour in range(-2, 9)
                                      if start < hour * HOUR < end]
    reposts = [repost(created_at, uri, "x") for uri, created_at in
               [(f"p{hour}", hour * HOUR) for hour in range(-2, 9) if start < hour * HOUR < end]]
    return {snapshot / HOUR for snapshot, _ in
            _rows(_build(spark, posts, reposts + [repost(end, "unknown", "x")], None))}


def test_default_snapshots_need_3_hours_before_and_6_hours_after(spark):
    assert _default_snapshots(spark, -3 * HOUR, 8 * HOUR) == {0, 1, 2}
    assert _default_snapshots(spark, -3 * HOUR + US, 8 * HOUR - US) == {1}


def test_data_that_covers_no_snapshot_gives_an_empty_result_with_the_right_schema(spark):
    too_short = _build(spark, [post(-60, "a")], [repost(5, "a", "x")], None)
    no_data = _build(spark, [], [], None)
    none_asked = _build(spark, [post(-60, "a")], [repost(-5, "a", "x")], [])
    for examples in (too_short, no_data, none_asked):
        assert examples.dtypes == SCHEMA
        assert examples.collect() == []


# --- Determinism -----------------------------------------------------------------------------------

def test_result_does_not_depend_on_the_order_of_the_input_rows(spark):
    posts, reposts = _crowd(120)
    posts += [post(-60, "a"), post(-4 * HOUR, "old")]
    reposts += fans(5, -5, "a") + fans(7, 5, "a", "later") + [repost(7 * HOUR, "a", "end")]
    forward = _rows(_build(spark, posts, reposts, None))
    assert forward
    assert _rows(_build(spark, posts[::-1], reposts[::-1], None)) == forward
