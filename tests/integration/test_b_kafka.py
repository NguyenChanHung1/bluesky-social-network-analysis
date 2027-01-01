"""Check the Kafka source of speed/live_posts_job.py against a real broker.

Run inside the shared Spark image, with KAFKA_BOOTSTRAP_SERVERS set to a disposable broker whose
bluesky.raw topic is empty, and with confluent_kafka installed. Without them the tests fail instead
of being skipped. The tests write synthetic events, so they refuse a topic that holds anything: use a
new broker for each run.

The replay, all through streaming queries that stop at the end of the topic:
  first     the 22 fixture messages, with a new checkpoint
  idle      nothing new, same checkpoint
  restart   3 more messages, same checkpoint
  separate  the job started from its command line in another process, with its own checkpoint
"""
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

from speed.live_posts_job import (TOPIC, batch_counts, create_session, parse_and_count, read_raw,
                                  start_query)

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = [
    tuple(part.encode() for part in line.split("\t")) for line in
    (ROOT / "tests/fixtures/module_b/raw_events.tsv").read_text(encoding="utf-8").splitlines()
]
PARTITIONS = 6
# Fixture events that are neither a post nor a usable repost, by time_us: like, follow, identity,
# account, and the delete of a repost.
FILTERED_US = {1798405800000000, 1798405900000000, 1798406000000000, 1798406050000000,
               1798407900000000}

AUTHOR = "did:plc:synthrestart"
TEXT = "Phát lại 💖 日本"
LATER_US = 1798409000000001
LATER = [
    (AUTHOR.encode(), json.dumps({
        "did": AUTHOR, "time_us": LATER_US, "kind": "commit",
        "commit": {"operation": "create", "collection": "app.bsky.feed.post", "rkey": "later",
                   "record": {"text": TEXT, "langs": ["vi"]}},
    }, ensure_ascii=False).encode()),
    (b"", b"not json"),
    (b"", None),
]


def _empty_topic_offsets(servers):
    consumer = Consumer({"bootstrap.servers": servers, "group.id": "b-kafka-check",
                         "enable.auto.commit": False})
    try:
        topic = consumer.list_topics(TOPIC, timeout=20).topics[TOPIC]
        assert topic.error is None, topic.error
        assert len(topic.partitions) == PARTITIONS
        marks = {str(p): consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=20)
                 for p in topic.partitions}
    finally:
        consumer.close()
    assert all(low == high for low, high in marks.values()), \
        f"{TOPIC} is not empty, refusing to write synthetic events to it: {marks}"
    return {partition: high for partition, (_, high) in marks.items()}


def _produce(servers, messages, start):
    """Store the messages and return the end offset of each partition, as the broker reports it."""
    stored, errors = [], []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            stored.append((str(message.partition()), message.offset()))

    producer = Producer({"bootstrap.servers": servers, "enable.idempotence": True,
                         "compression.type": "zstd", "message.timeout.ms": 30_000})
    for key, value in messages:
        producer.produce(TOPIC, value=value, key=key, on_delivery=delivered)
    assert producer.flush(60) == 0
    assert errors == []
    assert len(stored) == len(messages)
    end = dict(start)
    for partition, offset in stored:
        end[partition] = max(end[partition], offset + 1)
    return end


def _stream(spark, servers, checkpoint):
    """Run the source to the current end of the topic."""
    rows = []

    def keep(batch, _batch_id):
        rows.extend(row.asDict() for row in batch.selectExpr(
            "event_type", "operation", "unix_micros(event_ts) AS us", "did", "text").collect())

    events = parse_and_count(read_raw(spark, servers))
    assert events.isStreaming
    query = start_query(events, str(checkpoint), keep, available_now=True)
    try:
        assert query.awaitTermination(180), "the query did not finish"
        return {"rows": rows, "batches": batch_counts(query)}
    finally:
        query.stop()


def _command(servers, checkpoint, tmp):
    env = {name: value for name, value in os.environ.items()
           if name not in ("PYSPARK_GATEWAY_PORT", "PYSPARK_GATEWAY_SECRET")}
    env.update(KAFKA_BOOTSTRAP_SERVERS=servers, TMPDIR=str(tmp))
    command = [sys.executable, "-m", "speed.live_posts_job", "--available-now",
               "--checkpoint", str(checkpoint)]
    done = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
    print("command:", " ".join(command), "exit:", done.returncode)
    assert done.returncode == 0, done.stderr[-6000:]
    return {"batches": [json.loads(line) for line in done.stdout.splitlines()
                        if line.startswith("{")]}


@pytest.fixture(scope="module")
def replay(tmp_path_factory):
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    root = tmp_path_factory.mktemp("b-kafka")
    (root / "tmp").mkdir()
    offsets = {"empty": _empty_topic_offsets(servers)}
    spark = create_session(str(root / "warehouse"))
    try:
        checkpoint = root / "checkpoint"
        offsets["first"] = _produce(servers, FIXTURE, offsets["empty"])
        runs = {"first": _stream(spark, servers, checkpoint),
                "idle": _stream(spark, servers, checkpoint)}
        offsets["restart"] = _produce(servers, LATER, offsets["first"])
        runs["restart"] = _stream(spark, servers, checkpoint)
        timezone = spark.conf.get("spark.sql.session.timeZone")
    finally:
        spark.stop()
    runs["separate"] = _command(servers, root / "separate-checkpoint", root / "tmp")
    print("broker offsets:", json.dumps(offsets))
    for name, run in runs.items():
        print(name, "batches:", json.dumps(run["batches"]))
    return {"offsets": offsets, "runs": runs, "timezone": timezone}


def _totals(run):
    return tuple(sum(batch[name] for batch in run["batches"])
                 for name in ("received", "accepted", "filtered"))


@pytest.mark.parametrize("name, expected", [
    ("first", (22, 17, 5)),
    ("idle", (0, 0, 0)),
    ("restart", (3, 1, 2)),
    ("separate", (25, 18, 7)),
])
def test_accepted_and_filtered_counts(replay, name, expected):
    observed = _totals(replay["runs"][name])
    print(name, "received, accepted, filtered: expected", expected, "observed", observed)
    assert observed == expected


@pytest.mark.parametrize("name, start, end", [
    ("first", "empty", "first"),
    ("restart", "first", "restart"),
    ("separate", "empty", "restart"),
])
def test_offsets_match_the_broker(replay, name, start, end):
    """The end offsets come from the broker's delivery reports, not from Spark."""
    start, end = replay["offsets"][start], replay["offsets"][end]
    batches = replay["runs"][name]["batches"]
    assert batches
    # Spark may give no start for a new checkpoint; the total below still shows where it began.
    allowed = [start] if name == "restart" else [start, None]
    assert batches[0]["start_offsets"] in allowed
    assert batches[-1]["end_offsets"] == end
    for previous, batch in zip(batches, batches[1:]):
        assert batch["start_offsets"] == previous["end_offsets"]
    assert sum(end.values()) - sum(start.values()) == _totals(replay["runs"][name])[0]


def test_every_accepted_event_reaches_the_batch_function(replay):
    rows = replay["runs"]["first"]["rows"]
    events = [json.loads(value) for _, value in FIXTURE]
    # Sorted, because Kafka only keeps the order inside a partition. The repeated event stays twice.
    assert sorted((row["us"], row["did"]) for row in rows) == sorted(
        (event["time_us"], event["did"]) for event in events
        if event["time_us"] not in FILTERED_US)
    assert Counter((row["event_type"], row["operation"]) for row in rows) == {
        ("post", "create"): 6, ("post", "delete"): 1, ("repost", "create"): 10}


def test_restart_reads_only_the_new_messages(replay):
    assert replay["runs"]["idle"]["rows"] == []
    assert replay["runs"]["restart"]["rows"] == [
        {"event_type": "post", "operation": "create", "us": LATER_US, "did": AUTHOR, "text": TEXT}]


def test_text_is_read_as_utf8(replay):
    texts = {row["us"]: row["text"] for row in replay["runs"]["first"]["rows"]}
    assert texts[1798401600000000] == "Cà phê 💖"


def test_session_is_utc(replay):
    assert replay["timezone"] == "UTC"
