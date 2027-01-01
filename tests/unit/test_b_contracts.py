"""Check the synthetic Module B fixtures against PLAN.md and the Elasticsearch mapping.

Only pytest is needed: no Spark, Kafka or Elasticsearch. The expected names, types and nullable
fields are read from PLAN.md, so a change of the shared contract fails here.

Fixtures, in tests/fixtures/module_b (every value is invented):
  raw_events.tsv     bluesky.raw records from A: key, tab, original JSON value. One key is empty
                     and one record is repeated.
  live_posts.jsonl   the snapshot those events give.
  accounts.jsonl     two versions of D's table. synthreposter3 is missing on purpose.
  scores.jsonl       what score() returns; here the reposts_30m used when there is no model.
  radar_posts.jsonl  the resulting Elasticsearch documents, with their _id.
  schemas.json       each table in Spark's JSON schema format, for StructType.fromJson().

The fixtures avoid cases PLAN.md leaves open: an event exactly 30 minutes or 3 hours before the
snapshot, equal scores, and one account reposting a post at two different times.
"""
import copy
import json
import math
import re
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "module_b"
PLAN = (ROOT / "PLAN.md").read_text(encoding="utf-8")
MAPPING = json.loads((ROOT / "serving/mappings/radar_posts.json").read_text(encoding="utf-8"))
SCHEMAS = json.loads((FIXTURES / "schemas.json").read_text(encoding="utf-8"))

POST = "app.bsky.feed.post"
REPOST = "app.bsky.feed.repost"
LIKE = "app.bsky.feed.like"
TIMESTAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?Z")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# 2020 to 2100 in microseconds: seconds, milliseconds and nanoseconds all fall outside.
MIN_US, MAX_US = 1_577_836_800_000_000, 4_102_444_800_000_000


def _rows(name):
    return [json.loads(line) for line in
            (FIXTURES / name).read_text(encoding="utf-8").splitlines()]


RAW = [tuple(line.split("\t")) for line in
       (FIXTURES / "raw_events.tsv").read_text(encoding="utf-8").splitlines()]
EVENTS = [json.loads(value) for _, value in RAW]
LIVE = _rows("live_posts.jsonl")
ACCOUNTS = _rows("accounts.jsonl")
SCORES = _rows("scores.jsonl")
DOCS = _rows("radar_posts.jsonl")
RADAR = [doc["_source"] for doc in DOCS]
TABLES = {"live_posts": LIVE, "accounts": ACCOUNTS, "scores": SCORES, "radar_posts": RADAR}


# --- Validators: each returns a list of mismatches, empty when the value is valid ---------------

def _time(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _from_us(time_us):
    return EPOCH + timedelta(microseconds=time_us)


def _value_errors(value, kind, path):
    if isinstance(kind, dict):
        if kind["type"] == "struct":
            return _row_errors(value, kind, path + ".")
        if not isinstance(value, list):
            return [f"{path}: expected array"]
        return [error for i, item in enumerate(value)
                for error in _value_errors(item, kind["elementType"], f"{path}[{i}]")]
    if kind == "timestamp":
        if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
            return [f"{path}: expected UTC timestamp"]
        try:
            _time(value)
        except ValueError:
            return [f"{path}: expected UTC timestamp"]
        return []
    # type() and not isinstance(): in Python a bool is also an int.
    if kind in ("integer", "long"):
        bits = 31 if kind == "integer" else 63
        valid = type(value) is int and -(2 ** bits) <= value < 2 ** bits
    elif kind == "double":
        valid = type(value) is float and math.isfinite(value)
    else:
        valid = type(value) is {"string": str, "boolean": bool}[kind]
    return [] if valid else [f"{path}: expected {kind}"]


def _row_errors(row, schema, prefix=""):
    if not isinstance(row, dict):
        return [f"{prefix.rstrip('.') or 'row'}: expected struct"]
    fields = {field["name"]: field for field in schema["fields"]}
    errors = [f"{prefix}{name}: unknown field" for name in row if name not in fields]
    for name, field in fields.items():
        if name not in row:
            errors.append(f"{prefix}{name}: missing")
        elif row[name] is None:
            if not field["nullable"]:
                errors.append(f"{prefix}{name}: null not allowed")
        else:
            errors += _value_errors(row[name], field["type"], prefix + name)
    return errors


def _live_errors(row):
    """Types first; the rules between fields only make sense once the types are right."""
    errors = _row_errors(row, SCHEMAS["live_posts"])
    if errors:
        return errors
    snapshot, created = _time(row["snapshot_ts"]), _time(row["created_at"])
    times = [_time(repost["ts"]) for repost in row["reposts"]]
    dids = [repost["did"] for repost in row["reposts"]]
    rules = {
        "post_uri: not a post of author_did":
            row["post_uri"].startswith(f"at://{row['author_did']}/{POST}/"),
        "created_at: outside the 3 hours before snapshot_ts":
            timedelta(0) <= snapshot - created <= timedelta(hours=3),
        "text_length: differs from text": row["text_length"] == len(row["text"]),
        "reposts: not 1 to 9": 1 <= len(times) <= 9,
        "reposts: not oldest first": times == sorted(times),
        "reposts: later than snapshot_ts": all(ts <= snapshot for ts in times),
        "reposts: account counted twice": len(dids) == len(set(dids)),
        "reposts: author reposting themselves": row["author_did"] not in dids,
        "reposts_now: differs from reposts": row["reposts_now"] == len(times),
        "reposts_30m: differs from reposts": row["reposts_30m"] == sum(
            snapshot - ts < timedelta(minutes=30) for ts in times),
    }
    return [error for error, valid in rules.items() if not valid]


def _account_errors(row):
    errors = _row_errors(row, SCHEMAS["accounts"])
    if not errors and not 0 <= row["pagerank_pct"] <= 100:
        errors.append("pagerank_pct: not 0 to 100")
    return errors


def _score_errors(row):
    return _row_errors(row, SCHEMAS["scores"])


def _radar_errors(doc):
    row = doc["_source"]
    errors = _row_errors(row, SCHEMAS["radar_posts"])
    # What "dynamic": "strict" does in Elasticsearch.
    errors += [f"{name}: not in the strict mapping" for name in row
               if name not in MAPPING["mappings"]["properties"]]
    if errors:
        return errors
    rkey = row["post_uri"].rsplit("/", 1)[-1]
    rules = {
        "rank: not 1 to 100": 1 <= row["rank"] <= 100,
        "_id: differs from rank": doc["_id"] == str(row["rank"]),
        "post_url: differs from post_uri":
            row["post_url"] == f"https://bsky.app/profile/{row['author_did']}/post/{rkey}",
        "reposts_now: not 1 to 9": 1 <= row["reposts_now"] <= 9,
        "top_reposters: more than 3": len(row["top_reposters"]) <= 3,
    }
    return [error for error, valid in rules.items() if not valid]


def _raw_errors(event):
    """Shape of a well-formed event. Not a runtime filter: users can write anything in a record."""
    errors = []

    def need(container, name, kind, path):
        value = container.get(name)
        if type(value) is not kind:
            errors.append(f"{path}{name}: expected {kind.__name__}")
            return kind()
        return value

    need(event, "did", str, "")
    if not MIN_US <= need(event, "time_us", int, "") < MAX_US:
        errors.append("time_us: not in microseconds")
    kind = need(event, "kind", str, "")
    if kind not in ("commit", "identity", "account"):
        errors.append("kind: unknown value")
    if kind != "commit":
        return errors

    commit = need(event, "commit", dict, "")
    operation = need(commit, "operation", str, "commit.")
    collection = need(commit, "collection", str, "commit.")
    need(commit, "rkey", str, "commit.")
    if operation not in ("create", "update", "delete"):
        errors.append("commit.operation: unknown value")
    if operation == "delete":
        if "record" in commit:
            errors.append("commit.record: present in a delete")
        return errors
    record = need(commit, "record", dict, "commit.")
    if collection == POST:
        need(record, "text", str, "record.")
        if "langs" in record:
            need(record, "langs", list, "record.")
        for name in ("labels", "reply", "embed"):
            if name in record:
                need(record, name, dict, "record.")
    if collection in (REPOST, LIKE):
        need(need(record, "subject", dict, "record."), "uri", str, "record.subject.")
        if "via" in record:
            need(need(record, "via", dict, "record."), "uri", str, "record.via.")
    return errors


CHECKS = {"raw_events": _raw_errors, "live_posts": _live_errors, "accounts": _account_errors,
          "scores": _score_errors, "radar_posts": _radar_errors}
VALID = {"raw_events": EVENTS, "live_posts": LIVE, "accounts": ACCOUNTS, "scores": SCORES,
         "radar_posts": DOCS}


# --- Contract: schemas.json against PLAN.md and the mapping --------------------------------------

PLAN_TYPES = {"timestamp": "timestamp", "string": "string", "int": "integer", "long": "long",
              "double": "double", "boolean": "boolean"}


def _field(name, kind, nullable):
    return {"name": name, "type": kind, "nullable": nullable, "metadata": {}}


def _plan_type(text):
    """Turn a cell of PLAN.md such as "string, can be null" into (Spark type, nullable)."""
    if text.startswith("array of struct"):
        inner = re.findall(r"`(\w+)` (\w+)(, can be null)?", text)
        struct = {"type": "struct",
                  "fields": [_field(name, PLAN_TYPES[kind], bool(null))
                             for name, kind, null in inner]}
        return {"type": "array", "elementType": struct, "containsNull": False}, False
    if text == "array of string":
        return {"type": "array", "elementType": "string", "containsNull": False}, False
    kind, _, rest = text.partition(", ")
    assert rest in ("", "can be null"), f"unexpected type in PLAN.md: {text}"
    return PLAN_TYPES[kind], bool(rest)


def _plan_fields(table):
    """Fields of the "Field | Type | Meaning" table that describes a table in PLAN.md."""
    header = "| Field | Type | Meaning |\n"
    # Readers also have a section with the same title, but only the producer's has this header.
    sections = [part for part in re.split(r"\n(?=\*\*`|#)", PLAN)
                if part.startswith(f"**`{table}`**:") and header in part]
    assert len(sections) == 1, f"{table}: {len(sections)} definitions in PLAN.md"
    fields = []
    for line in sections[0].split(header)[1].splitlines()[1:]:  # after the |---| line
        if not line.startswith("|"):
            break
        names, kind = [cell.strip() for cell in line.split("|")[1:3]]
        fields += [_field(name, *_plan_type(kind)) for name in re.findall(r"`(\w+)`", names)]
    return fields


@pytest.mark.parametrize("table", ["live_posts", "accounts", "radar_posts"])
def test_schema_matches_plan(table):
    expected = _plan_fields(table)
    print(table, "PLAN.md:", [field["name"] for field in expected])
    assert SCHEMAS[table]["fields"] == expected


def test_score_schema_matches_plan():
    returns = re.search(r"^\| Returns \| (.*)$", PLAN, re.MULTILINE).group(1)
    assert "never null" in returns
    expected = [_field(name, PLAN_TYPES[kind], False)
                for name, kind in re.findall(r"`(\w+)` \((\w+)\)", returns)]
    assert SCHEMAS["scores"]["fields"] == expected


def test_first_nine_columns_are_shared_with_training_examples():
    live, training = SCHEMAS["live_posts"]["fields"], _plan_fields("training_examples")
    assert live[:9] == training[:9]
    assert [field["name"] for field in live[:9]] == [
        "snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length",
        "is_reply", "is_quote", "reposts"]
    assert [field["name"] for field in training[9:]] == ["reposts_after", "spread_widely"]
    for row in LIVE:
        assert list(row) == [field["name"] for field in live]


def test_radar_schema_matches_the_strict_mapping():
    es_types = {"string": "keyword", "integer": "integer", "double": "double", "timestamp": "date"}
    expected = {}
    for field in SCHEMAS["radar_posts"]["fields"]:
        kind = field["type"]
        # Elasticsearch has no array type: an array uses the type of its elements.
        expected[field["name"]] = es_types[kind["elementType"] if isinstance(kind, dict) else kind]
    expected["text"] = "text"
    assert MAPPING["mappings"]["dynamic"] == "strict"
    assert {name: spec["type"] for name, spec in MAPPING["mappings"]["properties"].items()} \
        == expected


# --- Fixtures ------------------------------------------------------------------------------------

def test_fixture_counts():
    observed = {"raw_events": len(RAW), "distinct_raw_events": len(set(RAW)),
                "empty_keys": sum(not key for key, _ in RAW),
                **{name: len(rows) for name, rows in TABLES.items()}}
    collections = Counter((event.get("commit") or {}).get("collection", event["kind"])
                          for event in EVENTS)
    print("observed:", observed, dict(collections))
    assert observed == {"raw_events": 22, "distinct_raw_events": 21, "empty_keys": 1,
                        "live_posts": 3, "accounts": 4, "scores": 3, "radar_posts": 3}
    assert collections == {POST: 7, REPOST: 11, LIKE: 1, "app.bsky.graph.follow": 1,
                           "identity": 1, "account": 1}


@pytest.mark.parametrize("contract", CHECKS)
def test_valid_fixtures_have_no_mismatch(contract):
    mismatches = {i: errors for i, row in enumerate(VALID[contract])
                  if (errors := CHECKS[contract](row))}
    print(contract, "rows:", len(VALID[contract]), "mismatches:", mismatches)
    assert VALID[contract]
    assert mismatches == {}


def test_raw_events_cover_every_field_b_reads():
    section = PLAN.split("#### Input of B", 1)[1]
    line = re.search(r"^\| Fields used \| (.*) \|$", section, re.MULTILINE).group(1)
    paths = re.findall(r"`([\w.]+)`", line)
    assert len(paths) == 12

    def find(event, path):
        if path not in ("did", "time_us") and not path.startswith("commit."):
            path = "commit.record." + path.removeprefix("record.")
        for name in path.split("."):
            event = event.get(name) if isinstance(event, dict) else None
        return event is not None

    assert [path for path in paths if not any(find(event, path) for event in EVENTS)] == []


def test_raw_keys_are_the_author_of_the_post_or_empty():
    for (key, _), event in zip(RAW, EVENTS):
        commit = event.get("commit", {})
        expected = event["did"]
        if commit.get("collection") in (LIKE, REPOST) and "record" in commit:
            expected = commit["record"]["subject"]["uri"].split("/")[2]
        assert key in ("", expected)


@pytest.mark.parametrize("table", TABLES)
def test_nullable_fields_accept_null(table):
    """Each nullable field is null in one row and set in another, and no other field is null."""
    rows, fields = TABLES[table], SCHEMAS[table]["fields"]
    if table == "live_posts":
        rows = [repost for row in rows for repost in row["reposts"]]
        fields = next(f for f in fields if f["name"] == "reposts")["type"]["elementType"]["fields"]
    for field in fields:
        nulls = {row[field["name"]] is None for row in rows}
        assert nulls == ({True, False} if field["nullable"] else {False}), field["name"]


def test_live_posts_follow_from_the_raw_events():
    posts, reposts, deleted, labelled = {}, {}, set(), set()
    for event in EVENTS:
        commit = event.get("commit", {})
        if commit.get("collection") == POST:
            uri = f"at://{event['did']}/{POST}/{commit['rkey']}"
            if commit["operation"] == "delete":
                deleted.add(uri)
                continue
            posts[uri] = event
            if commit["record"].get("labels"):
                labelled.add(uri)
        elif commit.get("collection") == REPOST and commit["operation"] == "create":
            record = commit["record"]
            via = record["via"]["uri"].split("/")[2] if "via" in record else None
            uri = record["subject"]["uri"]
            if event["did"] != uri.split("/")[2]:
                reposts.setdefault(uri, set()).add((_from_us(event["time_us"]), event["did"], via))

    # One example of each reason to leave a post out.
    assert len(deleted) == len(labelled) == 1
    assert len(set(posts) - set(reposts)) == 1  # never reposted
    assert len(set(reposts) - set(posts)) == 1  # creation not seen
    kept = (set(posts) & set(reposts)) - deleted - labelled
    assert sorted(row["post_uri"] for row in LIVE) == sorted(kept)

    assert {_time(row["snapshot_ts"]) for row in LIVE} \
        == {_from_us(max(event["time_us"] for event in EVENTS))}
    for row in LIVE:
        record = posts[row["post_uri"]]["commit"]["record"]
        embed = record.get("embed", {}).get("$type", "")
        assert _time(row["created_at"]) == _from_us(posts[row["post_uri"]]["time_us"])
        assert row["text"] == record["text"]
        assert row["lang"] == record.get("langs", ["?"])[0]
        assert row["is_reply"] == ("reply" in record)
        assert row["is_quote"] == embed.startswith("app.bsky.embed.record")
        assert [(_time(r["ts"]), r["did"], r["via_did"]) for r in row["reposts"]] \
            == sorted(reposts[row["post_uri"]])


def test_radar_posts_follow_from_live_posts_accounts_and_scores():
    latest = max(row["computed_at"] for row in ACCOUNTS)
    accounts = {row["did"]: row for row in ACCOUNTS if row["computed_at"] == latest}
    assert len({(row["did"], row["computed_at"]) for row in ACCOUNTS}) == len(ACCOUNTS)
    live = {row["post_uri"]: row for row in LIVE}
    scores = {row["post_uri"]: row["score"] for row in SCORES}
    assert set(scores) == set(live) and len(SCORES) == len(LIVE)
    # Without a model the score is reposts_30m.
    assert scores == {uri: float(row["reposts_30m"]) for uri, row in live.items()}

    assert [row["post_uri"] for row in RADAR] == sorted(scores, key=scores.get, reverse=True)
    assert [row["rank"] for row in RADAR] == list(range(1, len(RADAR) + 1))
    for row in RADAR:
        source = live[row["post_uri"]]
        for name in ("text", "author_did", "created_at", "reposts_now", "reposts_30m",
                     "snapshot_ts"):
            assert row[name] == source[name], name
        assert row["score"] == scores[row["post_uri"]]
        dids = [repost["did"] for repost in source["reposts"]]
        names = Counter(accounts[did]["community_name"] for did in dids
                        if did in accounts and accounts[did]["community_name"])
        assert row["community_name"] == (names.most_common(1)[0][0] if names else None)
        assert row["top_reposters"] == sorted(
            dids, key=lambda did: accounts.get(did, {}).get("pagerank_pct", -1), reverse=True)[:3]
        assert _time(row["updated_at"]) >= _time(row["snapshot_ts"])


# --- Negative cases ------------------------------------------------------------------------------

REMOVE = object()


def _changed(row, path, value):
    row = copy.deepcopy(row)
    target = row
    for step in path[:-1]:
        target = target[step]
    if value is REMOVE:
        del target[path[-1]]
    else:
        target[path[-1]] = value
    return row


SNAPSHOT_US = 1798408800000000
SRC = "_source"
# (contract, path to change in its first valid row, new value, mismatches expected)
INVALID = [
    ("raw_events", ["time_us"], SNAPSHOT_US // 1_000_000, ["time_us: not in microseconds"]),
    ("raw_events", ["time_us"], SNAPSHOT_US // 1_000, ["time_us: not in microseconds"]),
    ("raw_events", ["time_us"], SNAPSHOT_US * 1_000, ["time_us: not in microseconds"]),
    ("raw_events", ["time_us"], str(SNAPSHOT_US),
     ["time_us: expected int", "time_us: not in microseconds"]),
    ("raw_events", ["did"], REMOVE, ["did: expected str"]),
    ("raw_events", ["kind"], "other", ["kind: unknown value"]),
    ("raw_events", ["commit", "operation"], "upsert", ["commit.operation: unknown value"]),
    ("raw_events", ["commit", "operation"], "delete", ["commit.record: present in a delete"]),
    ("raw_events", ["commit", "rkey"], REMOVE, ["commit.rkey: expected str"]),
    ("raw_events", ["commit", "record", "text"], None, ["record.text: expected str"]),
    ("raw_events", ["commit", "record", "langs"], "en", ["record.langs: expected list"]),
    ("live_posts", ["snapshot_ts"], SNAPSHOT_US, ["snapshot_ts: expected UTC timestamp"]),
    ("live_posts", ["snapshot_ts"], "2026-12-27T22:00:00", ["snapshot_ts: expected UTC timestamp"]),
    ("live_posts", ["snapshot_ts"], "2026-12-28T05:00:00+07:00",
     ["snapshot_ts: expected UTC timestamp"]),
    ("live_posts", ["snapshot_ts"], "2026-02-30T22:00:00Z",
     ["snapshot_ts: expected UTC timestamp"]),
    ("live_posts", ["lang"], REMOVE, ["lang: missing"]),
    ("live_posts", ["lang"], None, ["lang: null not allowed"]),
    ("live_posts", ["reposts_after"], 4, ["reposts_after: unknown field"]),
    ("live_posts", ["text_length"], "8", ["text_length: expected integer"]),
    ("live_posts", ["text_length"], 2 ** 31, ["text_length: expected integer"]),
    ("live_posts", ["text_length"], 9, ["text_length: differs from text"]),
    ("live_posts", ["is_reply"], 0, ["is_reply: expected boolean"]),
    ("live_posts", ["reposts"], None, ["reposts: null not allowed"]),
    ("live_posts", ["reposts", 0], None, ["reposts[0]: expected struct"]),
    ("live_posts", ["reposts", 0, "did"], None, ["reposts[0].did: null not allowed"]),
    ("live_posts", ["reposts", 0, "via_did"], REMOVE, ["reposts[0].via_did: missing"]),
    ("live_posts", ["reposts", 0, "ts"], SNAPSHOT_US // 1_000,
     ["reposts[0].ts: expected UTC timestamp"]),
    ("live_posts", ["reposts", 0, "did"], "did:plc:synthreposter2",
     ["reposts: account counted twice"]),
    ("live_posts", ["reposts", 0, "did"], "did:plc:synthauthor1",
     ["reposts: author reposting themselves"]),
    ("live_posts", ["reposts", 0, "ts"], "2026-12-27T21:52:00Z",
     ["reposts: not oldest first", "reposts_30m: differs from reposts"]),
    ("live_posts", ["reposts", 2, "ts"], "2026-12-27T22:00:01Z",
     ["reposts: later than snapshot_ts"]),
    ("live_posts", ["reposts"], [],
     ["reposts: not 1 to 9", "reposts_now: differs from reposts",
      "reposts_30m: differs from reposts"]),
    ("live_posts", ["reposts"],
     [{"did": f"did:plc:synthreposter{i}", "ts": "2026-12-27T21:50:00Z", "via_did": None}
      for i in range(10)],
     ["reposts: not 1 to 9", "reposts_now: differs from reposts",
      "reposts_30m: differs from reposts"]),
    ("live_posts", ["created_at"], "2026-12-27T18:59:59Z",
     ["created_at: outside the 3 hours before snapshot_ts"]),
    ("live_posts", ["reposts_now"], 4, ["reposts_now: differs from reposts"]),
    ("live_posts", ["reposts_30m"], 3, ["reposts_30m: differs from reposts"]),
    ("accounts", ["computed_at"], REMOVE, ["computed_at: missing"]),
    ("accounts", ["community_id"], None, ["community_id: null not allowed"]),
    ("accounts", ["community_id"], 37, ["community_id: expected string"]),
    ("accounts", ["spread_count"], 2.0, ["spread_count: expected long"]),
    ("accounts", ["pagerank_pct"], 100.5, ["pagerank_pct: not 0 to 100"]),
    ("scores", ["score"], None, ["score: null not allowed"]),
    ("scores", ["score"], 2, ["score: expected double"]),
    ("scores", ["score"], float("nan"), ["score: expected double"]),
    ("scores", ["post_uri"], REMOVE, ["post_uri: missing"]),
    ("radar_posts", [SRC, "lang"], "vi",
     ["lang: unknown field", "lang: not in the strict mapping"]),
    ("radar_posts", [SRC, "reposts"], [],
     ["reposts: unknown field", "reposts: not in the strict mapping"]),
    # Elasticsearch would read this number as milliseconds, without any error.
    ("radar_posts", [SRC, "created_at"], SNAPSHOT_US, ["created_at: expected UTC timestamp"]),
    ("radar_posts", [SRC, "updated_at"], REMOVE, ["updated_at: missing"]),
    ("radar_posts", [SRC, "score"], None, ["score: null not allowed"]),
    ("radar_posts", [SRC, "top_reposters"], "did:plc:synthreposter1",
     ["top_reposters: expected array"]),
    ("radar_posts", [SRC, "top_reposters"], [f"did:plc:synthreposter{i}" for i in range(4)],
     ["top_reposters: more than 3"]),
    ("radar_posts", [SRC, "rank"], 101, ["rank: not 1 to 100", "_id: differs from rank"]),
    ("radar_posts", [SRC, "reposts_now"], 10, ["reposts_now: not 1 to 9"]),
    ("radar_posts", ["_id"], "synthpost1", ["_id: differs from rank"]),
    ("radar_posts", [SRC, "post_url"], "https://bsky.app/profile/synth/post/synthpost1",
     ["post_url: differs from post_uri"]),
]


@pytest.mark.parametrize(
    "contract, path, value, expected", INVALID,
    ids=[f"{i}-{case[0]}-{case[1][-1]}" for i, case in enumerate(INVALID)])
def test_invalid_value_is_rejected(contract, path, value, expected):
    row = VALID[contract][0]
    assert CHECKS[contract](row) == []
    observed = CHECKS[contract](_changed(row, path, value))
    print("expected:", expected, "observed:", observed)
    assert observed == expected
