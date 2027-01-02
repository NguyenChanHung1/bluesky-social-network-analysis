"""Check batch/silver on synthetic messages. Needs Spark, but no Kafka or network.

Run inside the shared Spark image. Times are given in microseconds after BASE_US.
"""
import json
import random
from itertools import count

import pytest
from pyspark.sql import SparkSession

from batch.silver.events import parse_events
from batch.silver.tables import build_posts, build_reposts

POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
AUTHOR = "did:plc:synthauthor"
FAN = "did:plc:synthfan"
OTHER = "did:plc:synthother"
BASE_US = 1798401600000000
OTHER_POST = f"at://{OTHER}/{POST}/other"
LIST = f"at://{OTHER}/app.bsky.graph.list/list1"
revs = count()


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("c-silver-check")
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

def _event(did, collection, at, operation="create", record=None, rkey="key1"):
    commit = {"operation": operation, "collection": collection, "rkey": rkey,
              "rev": f"rev{next(revs)}"}
    if record is not None:
        commit["record"] = record
    return {"did": did, "time_us": BASE_US + at, "kind": "commit", "commit": commit}


def _post(at, operation="create", rkey="key1", **record):
    return _event(AUTHOR, POST, at, operation, record, rkey)


def _post_delete(at, rkey="key1"):
    return _event(AUTHOR, POST, at, "delete", rkey=rkey)


def _repost(at, rkey="r1", did=FAN, uri=OTHER_POST, operation="create", via=None):
    record = {"subject": {"uri": uri}}
    if via:
        record["via"] = {"uri": f"at://{via}/{REPOST}/v1"}
    return _event(did, REPOST, at, operation, record, rkey)


def _repost_delete(at, rkey="r1", did=FAN):
    return _event(did, REPOST, at, "delete", rkey=rkey)


def _without(event, name):
    return {**event, "commit": {k: v for k, v in event["commit"].items() if k != name}}


def _parse(spark, messages):
    """A dict becomes JSON; bytes and None are sent as they are."""
    rows = [(json.dumps(m, ensure_ascii=False).encode() if isinstance(m, dict) else m,)
            for m in messages]
    return parse_events(spark.createDataFrame(rows, "value binary"))


def _collect(table, time, key):
    """Rows as dicts, with the time in microseconds after BASE_US."""
    rows = table.selectExpr("*", f"unix_micros({time}) - {BASE_US} AS at").drop(time).collect()
    return sorted((row.asDict() for row in rows), key=lambda row: [row[name] for name in key])


def _posts(spark, messages):
    return _collect(build_posts(_parse(spark, messages)), "created_at", ["post_uri"])


def _reposts(spark, messages):
    return _collect(build_reposts(_parse(spark, messages)), "ts", ["post_uri", "did"])


def _summary(rows):
    return [(row["at"], row["text"]) for row in rows]


# --- Parsing ---------------------------------------------------------------------------------------

def test_duplicate_events_collapse(spark):
    post, repost, delete = _post(0, text="a"), _repost(1), _repost_delete(2, "r2")
    assert _parse(spark, [post, repost, delete, delete, repost, post]).count() == 3


def test_a_create_delivered_again_with_a_later_time_does_not_undo_the_delete(spark):
    post = _post(0, text="a")
    again = {**post, "time_us": BASE_US + 9}
    assert _posts(spark, [again, _post_delete(5), post]) == []


def test_events_without_a_rev_are_duplicates_only_at_the_same_time(spark):
    post, delete = _without(_post(0), "rev"), _without(_post_delete(5), "rev")
    assert _parse(spark, [post, delete, post]).count() == 2
    assert _posts(spark, [post, delete]) == []


def test_malformed_and_irrelevant_messages_are_dropped(spark):
    valid = json.dumps(_post(0, text="kept")).encode()
    delete = json.dumps(_repost_delete(0)).encode()
    account = {"did": FAN, "time_us": BASE_US}
    events = _parse(spark, [
        valid, None, b"", b"not json", b"null", b"[]", b"{}", b"[" + valid + b"]",
        valid[:-1], delete[:-1], valid + b" x", valid + b"]}", valid + b"}]", delete + delete,
        _event(FAN, "app.bsky.feed.like", 0, record={"subject": {"uri": OTHER_POST}}),
        _event(FAN, "app.bsky.graph.follow", 0, record={"subject": AUTHOR}),
        {**account, "kind": "identity", "identity": {"did": FAN}},
        {**account, "kind": "account", "account": {"active": True}},
        {**_post(0), "did": "synthauthor"},
        {**_post(0), "time_us": None},
        _without(_post(0), "rkey"), _post(0, rkey=""), _post(0, rkey="a/b"),
        _without(_post(0), "record"), _post(0, "other"),
        _without(_repost(0), "rkey"), _without(_repost_delete(0), "rkey"),
        _without(_repost(0), "record"), _repost(0, uri=LIST), _repost(0, uri="not a uri"),
    ])
    assert [row.text for row in events.collect()] == ["kept"]


def test_text_values_are_read_like_binary_ones(spark):
    raw = spark.createDataFrame([(json.dumps(_post(0, text="a")),)], "value string")
    assert parse_events(raw).count() == 1


# --- Posts -----------------------------------------------------------------------------------------

def test_posts_schema(spark):
    assert build_posts(_parse(spark, [_post(0)])).schema.simpleString() == (
        "struct<post_uri:string,author_did:string,created_at:timestamp,text:string,lang:string,"
        "reply_to_did:string,quote_of_did:string,is_adult:boolean>")


def test_post_without_content_uses_the_defaults(spark):
    expected = {"post_uri": f"at://{AUTHOR}/{POST}/key1", "author_did": AUTHOR, "at": 0, "text": "",
                "lang": "?", "reply_to_did": None, "quote_of_did": None, "is_adult": False}
    assert _posts(spark, [_post(0)]) == [expected]
    # Wrong types only lose the field concerned.
    assert _posts(spark, [_post(0, langs="en", labels="x", reply=[], embed=3)]) == [expected]


def test_lang_is_the_first_value(spark):
    rows = _posts(spark, [_post(0, rkey="a", langs=["vi", "en"]), _post(0, rkey="b", langs=[]),
                          _post(0, rkey="c", langs=["", "en"])])
    assert [row["lang"] for row in rows] == ["vi", "?", "?"]


def test_update_replaces_the_content_but_not_created_at(spark):
    rows = _posts(spark, [
        _post(0, text="a", langs=["en"], labels={"values": [{"val": "porn"}]}),
        _post(5, "update", text="b"), _post(9, "update", text="c", langs=["vi"])])
    assert [(row["at"], row["text"], row["lang"], row["is_adult"]) for row in rows] == [
        (0, "c", "vi", False)]


def test_update_wins_over_a_create_at_the_same_microsecond(spark):
    assert _summary(_posts(spark, [_post(0, text="z"), _post(0, "update", text="a")])) == [(0, "a")]


def test_update_alone_or_before_the_create_publishes_nothing(spark):
    assert _posts(spark, [_post(0, "update", text="a")]) == []
    assert _summary(_posts(spark, [_post(0, "update", text="a"), _post(1, text="b")])) == [(1, "b")]


def test_repeated_create_keeps_the_first_time_and_the_last_content(spark):
    assert _summary(_posts(spark, [_post(0, text="a"), _post(5, text="b")])) == [(0, "b")]


def test_deleted_post_disappears_and_the_others_stay(spark):
    rows = _posts(spark, [_post(0, text="a"), _post(0, rkey="key2", text="b"), _post_delete(5)])
    assert _summary(rows) == [(0, "b")]


def test_delete_at_the_same_microsecond_as_the_create_wins(spark):
    assert _posts(spark, [_post(5), _post_delete(5)]) == []


def test_create_after_a_delete_publishes_the_post_again_at_its_new_time(spark):
    rows = _posts(spark, [_post(0, text="a"), _post(1, "update", text="b"), _post_delete(5),
                          _post(6, text="c")])
    assert _summary(rows) == [(6, "c")]


def test_update_after_a_delete_does_not_publish_the_post_again(spark):
    assert _posts(spark, [_post(0), _post_delete(5), _post(6, "update")]) == []


def test_delete_without_a_create_gives_nothing(spark):
    assert _posts(spark, [_post_delete(5)]) == []


def test_delete_of_a_repost_does_not_remove_the_post_with_the_same_rkey(spark):
    assert len(_posts(spark, [_post(0), _repost_delete(5, "key1", AUTHOR)])) == 1


@pytest.mark.parametrize("uri, expected", [(OTHER_POST, OTHER), (LIST, None), ("text", None)],
                         ids=["post", "list", "bad-uri"])
def test_reply_and_quote_give_the_author_of_the_other_post(spark, uri, expected):
    direct = {"$type": "app.bsky.embed.record", "record": {"uri": uri}}
    rows = _posts(spark, [
        _post(0, rkey="a", reply={"root": {"uri": OTHER_POST}, "parent": {"uri": uri}}),
        _post(0, rkey="b", embed=direct),
        _post(0, rkey="c", embed={"$type": "app.bsky.embed.recordWithMedia", "record": direct}),
    ])
    assert [(row["reply_to_did"], row["quote_of_did"]) for row in rows] == [
        (expected, None), (None, expected), (None, expected)]


def test_any_label_that_is_not_empty_makes_a_post_adult(spark):
    labels = [[{"val": "porn"}], [{"val": ""}, {"val": "!no-unauthenticated"}], [{"val": ""}],
              [{"val": None}, {}], []]
    rows = _posts(spark, [_post(0, rkey=str(i), labels={"values": values})
                          for i, values in enumerate(labels)])
    assert [row["is_adult"] for row in rows] == [True, True, False, False, False]


# --- Reposts ---------------------------------------------------------------------------------------

def test_reposts_schema(spark):
    assert build_reposts(_parse(spark, [_repost(0)])).schema.simpleString() == (
        "struct<post_uri:string,author_did:string,did:string,ts:timestamp,via_did:string>")


def test_repost_of_an_unknown_post_is_kept(spark):
    assert _reposts(spark, [_repost(3, via=AUTHOR)]) == [
        {"post_uri": OTHER_POST, "author_did": OTHER, "did": FAN, "at": 3, "via_did": AUTHOR}]


def test_repost_by_the_author_and_of_a_deleted_post_is_kept(spark):
    uri = f"at://{AUTHOR}/{POST}/key1"
    rows = _reposts(spark, [_post(0), _repost(1, did=AUTHOR, uri=uri), _post_delete(5)])
    assert [(row["author_did"], row["did"]) for row in rows] == [(AUTHOR, AUTHOR)]


def test_via_that_is_not_a_repost_is_ignored(spark):
    event = _repost(0)
    event["commit"]["record"]["via"] = {"uri": OTHER_POST}
    assert [row["via_did"] for row in _reposts(spark, [event])] == [None]


def test_deleted_repost_disappears(spark):
    assert _reposts(spark, [_repost(0), _repost_delete(5)]) == []
    assert _reposts(spark, [_repost(5), _repost_delete(5)]) == []


def test_delete_by_another_account_with_the_same_rkey_changes_nothing(spark):
    assert len(_reposts(spark, [_repost(0), _repost_delete(5, did=OTHER)])) == 1


def test_second_repost_by_the_same_account_keeps_the_earliest(spark):
    rows = _reposts(spark, [_repost(7, "r2", via=AUTHOR), _repost(0, "r1")])
    assert [(row["at"], row["via_did"]) for row in rows] == [(0, None)]


def test_delete_of_one_repost_leaves_the_other_repost_of_the_same_post(spark):
    rows = _reposts(spark, [_repost(0, "r1"), _repost(7, "r2"), _repost_delete(9, "r1")])
    assert [row["at"] for row in rows] == [7]


def test_repost_with_a_via_is_preferred_at_the_same_microsecond(spark):
    rows = _reposts(spark, [_repost(0, "r1"), _repost(0, "r2", via=AUTHOR)])
    assert [row["via_did"] for row in rows] == [AUTHOR]


def test_updates_of_reposts_are_ignored(spark):
    assert _reposts(spark, [_repost(0, operation="update")]) == []


# --- Whole history ---------------------------------------------------------------------------------

def test_result_does_not_depend_on_the_order_of_the_rows(spark):
    history = [
        _post(0, text="a"), _post(0, text="b", langs=["en"]), _post(4, "update", text="c"),
        _post(4, "update", text="d"), _post(0, rkey="key2"), _post_delete(3, "key2"),
        _post(6, rkey="key2", text="again"), _repost(1, "r1"), _repost(1, "r2", via=AUTHOR),
        _repost(1, "r3", via=OTHER), _repost(2, "r4", did=OTHER), _repost_delete(3, "r4", OTHER),
    ]
    history += [{**event, "time_us": event["time_us"] + 50} for event in history]
    expected = _posts(spark, history), _reposts(spark, history)
    assert _summary(expected[0]) == [(0, "d"), (6, "again")]
    assert [(row["at"], row["via_did"]) for row in expected[1]] == [(1, AUTHOR)]
    for seed in range(4):
        shuffled = random.Random(seed).sample(history, len(history))
        assert (_posts(spark, shuffled), _reposts(spark, shuffled)) == expected
