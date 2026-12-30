"""Check speed/event_parser.py on synthetic messages. Needs Spark, but no Kafka or network.

Run inside the shared Spark image (see speed/README.md).
"""
import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from speed.event_parser import parse_events

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "module_b"
POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
AUTHOR = "did:plc:synthauthor"
FAN = "did:plc:synthfan"
OTHER_POST = f"at://did:plc:synthother/{POST}/other"
# The time_us of the example event in PLAN.md section 3.
EVENT_US = 1798419600051376
COLUMNS = ["event_type", "operation", "event_us", "post_uri", "author_did", "did", "via_did",
           "lang", "text", "text_length", "is_reply", "is_quote", "labels"]
CONTENT = COLUMNS[7:]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-parser-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def _frame(spark, values, key=b""):
    """Messages as Kafka gives them. A dict becomes JSON; bytes and None are sent as they are."""
    rows = [(key, json.dumps(value, ensure_ascii=False).encode() if isinstance(value, dict)
             else value) for value in values]
    return spark.createDataFrame(rows, "key binary, value binary")


def _parse(spark, values, key=b""):
    # Microseconds instead of a Python datetime, which would depend on the local time zone.
    rows = parse_events(_frame(spark, values, key)).selectExpr(
        "event_type", "operation", "unix_micros(event_ts) AS event_us", *COLUMNS[3:]).collect()
    result = [row.asDict() for row in rows]
    print("observed:", json.dumps(result, ensure_ascii=False, indent=1))
    return result


def _event(did, collection, operation="create", record=None, rkey="key1"):
    commit = {"operation": operation, "collection": collection, "rkey": rkey}
    if record is not None:
        commit["record"] = record
    return {"did": did, "time_us": EVENT_US, "kind": "commit", "commit": commit}


def _post(operation="create", **record):
    return _event(AUTHOR, POST, operation, record)


def _repost(operation="create", **record):
    return _event(FAN, REPOST, operation, {"subject": {"uri": OTHER_POST}, **record})


def _content(row):
    return {name: row[name] for name in CONTENT}


NO_CONTENT = {"lang": "?", "text": "", "text_length": 0, "is_reply": False, "is_quote": False,
              "labels": []}


# --- Shared fixture --------------------------------------------------------------------------------

def _uri(number):
    return f"at://did:plc:synthauthor{number}/{POST}/synthpost{number}"


def _expected_post(us, number, lang, text, length, reply=False, quote=False, labels=()):
    did = f"did:plc:synthauthor{number}"
    return ("post", "create", us, _uri(number), did, did, None,
            lang, text, length, reply, quote, list(labels))


def _expected_repost(us, number, did, via=None):
    return ("repost", "create", us, _uri(number), f"did:plc:synthauthor{number}", did, via,
            *[None] * 6)


R = "did:plc:synthreposter"
FIXTURE_ROWS = [
    _expected_post(1798401600000000, 1, "vi", "Cà phê 💖", 8),
    _expected_repost(1798402200000000, 1, R + "1"),
    _expected_post(1798403400000000, 3, "en", "Synthetic quote", 15, quote=True),
    _expected_post(1798403800000000, 4, "en", "Synthetic labelled post", 23,
                   labels=["graphic-media"]),
    _expected_repost(1798403900000000, 4, R + "2"),
    _expected_post(1798404800000000, 5, "en", "Synthetic deleted post", 22),
    _expected_repost(1798404900000000, 5, R + "1"),
    ("post", "delete", 1798405000000000, _uri(5), "did:plc:synthauthor5", "did:plc:synthauthor5",
     *[None] * 7),
    _expected_post(1798405200000000, 2, "?", "", 0, reply=True),
    _expected_post(1798405300000000, 6, "en", "Synthetic post without a repost", 31),
    _expected_repost(1798406100000000, 3, R + "1"),
    _expected_repost(1798407800000000, 9, R + "3"),
    # Delivered twice: the parser keeps both, identical.
    _expected_repost(1798408200051376, 1, R + "2", via=R + "1"),
    _expected_repost(1798408200051376, 1, R + "2", via=R + "1"),
    # The author reposting themselves is excluded later, not here.
    _expected_repost(1798408300000000, 1, "did:plc:synthauthor1"),
    _expected_repost(1798408500000000, 1, R + "4"),
    _expected_repost(1798408800000000, 2, R + "3"),  # its Kafka key is empty
]


def test_fixture_events_give_the_expected_rows(spark):
    lines = (FIXTURES / "raw_events.tsv").read_text(encoding="utf-8").splitlines()
    values = [line.split("\t")[1].encode() for line in lines]
    observed = [tuple(row[name] for name in COLUMNS) for row in _parse(spark, values)]
    assert len(values) == 22
    assert observed == FIXTURE_ROWS


def test_output_schema(spark):
    schema = parse_events(_frame(spark, [_post()])).schema
    assert schema.simpleString() == (
        "struct<event_type:string,operation:string,event_ts:timestamp,post_uri:string,"
        "author_did:string,did:string,via_did:string,lang:string,text:string,text_length:int,"
        "is_reply:boolean,is_quote:boolean,labels:array<string>>")


# --- Filter ----------------------------------------------------------------------------------------

def test_unrelated_events_are_dropped(spark):
    assert _parse(spark, [
        _event(FAN, "app.bsky.feed.like", record={"subject": {"uri": OTHER_POST}}),
        _event(FAN, "app.bsky.graph.follow", record={"subject": AUTHOR}),
        _event(AUTHOR, "app.bsky.feed.postgate", record={"post": OTHER_POST}),
        {"did": FAN, "time_us": EVENT_US, "kind": "identity", "identity": {"did": FAN}},
        {"did": FAN, "time_us": EVENT_US, "kind": "account", "account": {"active": True}},
        _event(FAN, REPOST, "delete"),  # does not say which post it was about
        _event(AUTHOR, POST, "other", {"text": "unknown operation"}),
    ]) == []


@pytest.mark.parametrize("key", [None, b"", b"did:plc:someoneelse"], ids=["null", "empty", "other"])
def test_kafka_key_is_not_used(spark, key):
    rows = _parse(spark, [_post(text="a"), _repost(), _event(AUTHOR, POST, "delete")], key)
    assert [(row["event_type"], row["post_uri"], row["author_did"], row["did"]) for row in rows] == [
        ("post", f"at://{AUTHOR}/{POST}/key1", AUTHOR, AUTHOR),
        ("repost", OTHER_POST, "did:plc:synthother", FAN),
        ("post", f"at://{AUTHOR}/{POST}/key1", AUTHOR, AUTHOR),
    ]


def test_malformed_messages_are_dropped_without_losing_the_others(spark):
    valid = json.dumps(_post(text="kept")).encode()
    delete = json.dumps(_event(AUTHOR, POST, "delete")).encode()
    malformed = [None, b"", b"not json", b"null", b"[]", b'"text"', b"{}", b"[" + valid + b"]",
                 valid[:-1], valid[:-3], valid[:len(valid) // 2], delete[:-1], delete[:-2]]
    rows = _parse(spark, [valid, *malformed, valid])
    assert [row["text"] for row in rows] == ["kept", "kept"]


@pytest.mark.parametrize("event", [_post(text="a"), _repost(), _event(AUTHOR, POST, "delete")],
                         ids=["create", "repost", "delete"])
def test_messages_with_anything_after_the_object_are_dropped(spark, event):
    """B003-L01, B003-QA-01."""
    message = json.dumps(event).encode()
    first = json.dumps(_post(text="first")).encode()
    last = json.dumps(_post(text="last")).encode()
    # The endings with brackets try to close the wrappers used by the parser.
    endings = [b" trailing-garbage", b"x", b"}", b"]", b",", b":", b" 1", b" null", b"{}",
               message, b"\n" + message, b"," + message, b"]}", b"}]", b"] x", b"} x",
               b",1]", b',"b":1', b',"b":1}', b"][", b"}{"]
    rows = _parse(spark, [first, *[message + ending for ending in endings], last])
    assert [row["text"] for row in rows] == ["first", "last"]


def test_spaces_around_the_object_are_accepted(spark):
    message = json.dumps(_post(text="kept")).encode()
    delete = json.dumps(_event(AUTHOR, POST, "delete")).encode()
    rows = _parse(spark, [message + b" \r\n\t", b"\n " + message, delete + b"\n"])
    assert [(row["operation"], row["text"]) for row in rows] == [
        ("create", "kept"), ("create", "kept"), ("delete", None)]


def _without(event, *path):
    event = json.loads(json.dumps(event))
    target = event
    for name in path[:-1]:
        target = target[name]
    del target[path[-1]]
    return event


@pytest.mark.parametrize("event", [
    _without(_post(), "did"),
    _without(_post(), "time_us"),
    _without(_post(), "commit"),
    _without(_post(), "commit", "rkey"),
    _without(_post(), "commit", "operation"),
    _without(_post(), "commit", "record"),
    _without(_repost(), "commit", "record", "subject"),
    {**_post(), "time_us": str(EVENT_US)},
    {**_post(), "did": "synthauthor"},
    _event(AUTHOR, POST, record={}, rkey=""),
    _repost(subject="text"),
    _repost(subject={"uri": "at://did:plc:synthother/app.bsky.feed.generator/feed"}),
    _repost(subject={"uri": "not a uri"}),
], ids=["no-did", "no-time", "no-commit", "no-rkey", "no-operation", "no-record", "no-subject",
        "text-time", "bad-did", "empty-rkey", "text-subject", "feed-subject", "bad-subject"])
def test_event_without_a_usable_identity_is_dropped(spark, event):
    assert _parse(spark, [event]) == []


# --- Posts -----------------------------------------------------------------------------------------

def test_absent_and_null_fields_use_the_defaults(spark):
    names = ("text", "langs", "labels", "reply", "embed")
    rows = _parse(spark, [_post(), _post(**dict.fromkeys(names)), _post(langs=[])])
    assert [_content(row) for row in rows] == [NO_CONTENT] * 3


def test_wrong_types_only_lose_the_field_concerned(spark):
    rows = _parse(spark, [
        _post(langs="en", labels="x", reply="y", embed=[1], text="kept"),
        _post(langs={"a": 1}, labels={"values": "x"}, reply=[], embed={"record": 3}, text="kept"),
    ])
    assert [_content(row) for row in rows] == [{**NO_CONTENT, "text": "kept", "text_length": 4}] * 2


def test_image_only_post(spark):
    embed = {"$type": "app.bsky.embed.images", "images": [{"alt": "synthetic"}]}
    [row] = _parse(spark, [_post(text="", embed=embed)])
    assert _content(row) == NO_CONTENT


def test_text_length_counts_characters_not_bytes(spark):
    texts = ["abc", "Cà phê 💖", "日本", " a\n"]
    rows = _parse(spark, [_post(text=text) for text in texts])
    assert [(row["text"], row["text_length"]) for row in rows] == [
        ("abc", 3), ("Cà phê 💖", 8), ("日本", 2), (" a\n", 3)]


def test_lang_is_the_first_value(spark):
    rows = _parse(spark, [_post(langs=["vi", "en"]), _post(langs=["pt-BR"]), _post()])
    assert [row["lang"] for row in rows] == ["vi", "pt-BR", "?"]


def test_empty_first_lang_is_unknown(spark):
    """B003-QA-02. Only the first value counts, so a later one does not replace it."""
    rows = _parse(spark, [_post(langs=[""]), _post(langs=["", "en"]), _post(langs=[None]),
                          _post(langs=["en", ""])])
    assert [row["lang"] for row in rows] == ["?", "?", "?", "en"]


def test_reply(spark):
    ref = {"uri": OTHER_POST}
    rows = _parse(spark, [_post(reply={"root": ref, "parent": ref}), _post()])
    assert [(row["is_reply"], row["is_quote"]) for row in rows] == [(True, False), (False, False)]


@pytest.mark.parametrize("embed, expected", [
    ({"$type": "app.bsky.embed.record", "record": {"uri": OTHER_POST}}, True),
    ({"$type": "app.bsky.embed.recordWithMedia",
      "record": {"$type": "app.bsky.embed.record", "record": {"uri": OTHER_POST}},
      "media": {"$type": "app.bsky.embed.images", "images": []}}, True),
    ({"$type": "app.bsky.embed.record",
      "record": {"uri": "at://did:plc:synthother/app.bsky.graph.list/list1"}}, False),
    ({"$type": "app.bsky.embed.external", "external": {"uri": "https://example.com"}}, False),
], ids=["quote", "quote-with-media", "list", "link"])
def test_quote(spark, embed, expected):
    [row] = _parse(spark, [_post(embed=embed)])
    assert (row["is_quote"], row["is_reply"]) == (expected, False)


def test_labels_keep_every_value(spark):
    kind = "com.atproto.label.defs#selfLabels"
    rows = _parse(spark, [
        _post(labels={"$type": kind, "values": [{"val": "porn"}, {"val": "!no-unauthenticated"}]}),
        _post(labels={"$type": kind, "values": []}),
        _post(labels={"$type": kind, "values": [{}, {"val": "nudity"}]}),
    ])
    assert [row["labels"] for row in rows] == [["porn", "!no-unauthenticated"], [], ["nudity"]]


def test_empty_labels_are_removed(spark):
    """B003-QA-03."""
    rows = _parse(spark, [
        _post(labels={"values": [{"val": ""}]}),
        _post(labels={"values": [{"val": ""}, {"val": "porn"}, {"val": None}, {"val": "nudity"}]}),
    ])
    assert [row["labels"] for row in rows] == [[], ["porn", "nudity"]]


def test_post_delete_keeps_the_key_of_the_post(spark):
    created, deleted = _parse(spark, [_post(text="a"), _event(AUTHOR, POST, "delete")])
    assert deleted == {
        "event_type": "post", "operation": "delete", "event_us": EVENT_US,
        "post_uri": created["post_uri"], "author_did": AUTHOR, "did": AUTHOR, "via_did": None,
        **dict.fromkeys(CONTENT)}


def test_updates_stay_distinct_from_creates(spark):
    rows = _parse(spark, [_post("update", text="edited"), _repost("update")])
    assert [(row["event_type"], row["operation"], row["text"]) for row in rows] == [
        ("post", "update", "edited"), ("repost", "update", None)]


def test_update_does_not_replace_the_creation_time(spark):
    """B003-L02, B's side only: the next step can still take created_at from the create event."""
    edited = {**_post("update", text="edited"), "time_us": EVENT_US + 60_000_000}
    rows = _parse(spark, [_post(text="a"), edited])
    uri = f"at://{AUTHOR}/{POST}/key1"
    assert [(row["operation"], row["post_uri"], row["event_us"]) for row in rows] == [
        ("create", uri, EVENT_US), ("update", uri, EVENT_US + 60_000_000)]


# --- Reposts and time ------------------------------------------------------------------------------

@pytest.mark.parametrize("record, expected", [
    ({"via": {"uri": f"at://did:plc:synthvia/{REPOST}/r1"}}, "did:plc:synthvia"),
    ({}, None),
    ({"via": None}, None),
    ({"via": {}}, None),
    ({"via": "text"}, None),
    ({"via": {"uri": "not a uri"}}, None),
], ids=["set", "absent", "null", "no-uri", "text", "bad-uri"])
def test_via_did(spark, record, expected):
    [row] = _parse(spark, [_repost(**record)])
    assert row == {
        "event_type": "repost", "operation": "create", "event_us": EVENT_US,
        "post_uri": OTHER_POST, "author_did": "did:plc:synthother", "did": FAN,
        "via_did": expected, **dict.fromkeys(CONTENT)}


def test_event_time_is_time_us_in_utc_with_microseconds(spark):
    event = _post(createdAt="2001-01-01T00:00:00Z")
    [row] = parse_events(_frame(spark, [event])).selectExpr(
        "CAST(event_ts AS STRING) AS utc", "unix_micros(event_ts) AS us").collect()
    print("observed:", row)
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert (row.utc, row.us) == ("2026-12-28 01:00:00.051376", EVENT_US)
