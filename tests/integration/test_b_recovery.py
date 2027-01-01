"""Check that speed/live_posts_job.py publishes every 5 minutes and recovers from real crashes.

Run inside the shared Spark image, with KAFKA_BOOTSTRAP_SERVERS set to a disposable broker whose
bluesky.raw topic is empty, and with confluent_kafka installed. Without them the tests fail instead
of being skipped. Every table and checkpoint is in a temporary folder.

Recovery: the same six waves of messages go through two pipelines, each with its own checkpoint and
lake. One wave is one micro-batch.

  reference    never interrupted
  interrupted  the command line, started again for every wave. In the first three waves, a first
               process is killed with its JVM (SIGKILL) at a chosen point of the micro-batch

Cadence: the command line with its normal 5-minute trigger, two intervals with input and one without.
This part alone takes 11 to 18 minutes, because it waits for the real trigger.

This file is also the script of the killed process: it runs the normal command line, with one
function replaced by a version that kills the process before or after its work.
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition

import speed.live_posts_job as job
from speed.event_parser import parse_events

ROOT = Path(__file__).resolve().parents[2]
PARTITIONS = 6
TRIGGER_S = 300
KILLED = 137
COLUMNS = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length", "is_reply",
           "is_quote", "reposts", "text", "reposts_now", "reposts_30m"]


# --- The killed process ----------------------------------------------------------------------------

# Point of the micro-batch: function to replace, and whether it does its work before the kill.
STAGES = {
    "before_append": ("append_events", False),
    "after_append": ("append_events", True),
    "after_publication": ("write_live_posts", True),
}


def _run_and_die(stage, arguments):
    from pyspark import SparkContext

    name, works_first = STAGES[stage]
    original = getattr(job, name)

    def interrupted(*args, **kwargs):
        if works_first:
            original(*args, **kwargs)
        os.kill(SparkContext._gateway.proc.pid, signal.SIGKILL)
        os._exit(KILLED)

    setattr(job, name, interrupted)
    sys.argv = [job.__file__, *arguments]
    job.main()


# --- Messages --------------------------------------------------------------------------------------

START_US = 1798401600000000  # 2026-12-27T20:00:00Z. Times below are minutes after it.


def _uri(name):
    return f"at://did:plc:author{name}/app.bsky.feed.post/{name}"


def _message(did, minute, commit):
    return json.dumps({"did": did, "time_us": START_US + minute * 60_000_000, "kind": "commit",
                       "commit": commit}, ensure_ascii=False).encode()


def _post(name, minute, operation="create", text=None):
    commit = {"operation": operation, "collection": "app.bsky.feed.post", "rkey": name}
    if operation != "delete":
        commit["record"] = {"text": text or f"post {name} 💖", "langs": ["vi"]}
    return _message(f"did:plc:author{name}", minute, commit)


def _repost(name, minute, reposter):
    return _message(f"did:plc:reposter{reposter}", minute, {
        "operation": "create", "collection": "app.bsky.feed.repost", "rkey": "r",
        "record": {"subject": {"uri": _uri(name)}}})


def _like(minute):
    return _message("did:plc:liker", minute, {
        "operation": "create", "collection": "app.bsky.feed.like", "rkey": "l",
        "record": {"subject": {"uri": _uri("p1")}}})


# Messages, how many are accepted, and the expected live_posts written by hand:
# post -> (minute of creation, text, [(reposter, minute)]).
P1 = (0, "post p1 💖", [(1, 12), (4, 30)])
P4 = (50, "post p4 💖", [(1, 55)])
P5 = (190, "post p5 💖", [(6, 200)])
WAVES = [
    # A repost arrives twice in one wave.
    ([_post("p1", 0), _post("p2", 5), _post("p3", 10), _repost("p1", 12, 1), _repost("p2", 13, 2),
      _repost("p3", 14, 3), _repost("p1", 12, 1), _repost("p1", 30, 4), _like(31)], 8,
     {"p1": P1, "p2": (5, "post p2 💖", [(2, 13)]), "p3": (10, "post p3 💖", [(3, 14)])}),
    # Repeated from the first wave: a create and a repost. Late: an edit and a delete.
    ([_post("p1", 0), _repost("p1", 12, 1), _post("p2", 20, "update", "edited"),
      _post("p3", 25, "delete"), _post("p4", 50), _repost("p4", 55, 1), _repost("p2", 60, 5),
      _like(61)], 7,
     {"p1": P1, "p2": (5, "edited", [(2, 13), (5, 60)]), "p4": P4}),
    # p1 and p2 expire. The create of p1 at 170 only repeats the one at 0, known from its marker.
    ([_post("p1", 170), _repost("p1", 180, 6), _post("p5", 190), _repost("p5", 200, 6)], 4,
     {"p4": P4, "p5": P5}),
    # Nothing is accepted.
    ([_like(201), b"not json", None], 0, {"p4": P4, "p5": P5}),
    # 5 h 45 after its first create, p1 is still kept out by the marker alone.
    ([_repost("p5", 345, 7), _like(346)], 1, {"p5": (190, "post p5 💖", [(6, 200), (7, 345)])}),
    # Only the clock moves: nothing is left to publish, and the old hours can be removed.
    ([_repost("unseen", 1000, 1)], 1, {}),
]
CRASHES = {0: "after_append", 1: "before_append", 2: "after_publication"}
CADENCE_WAVES = [
    ([_post("p6", 1005), _repost("p6", 1010, 1), _like(1011)], 2,
     {"p6": (1005, "post p6 💖", [(1, 1010)])}),
    ([_repost("p6", 1020, 2), _post("p6", 1005)], 2,
     {"p6": (1005, "post p6 💖", [(1, 1010), (2, 1020)])}),
]


def _empty_topic_offsets(servers):
    consumer = Consumer({"bootstrap.servers": servers, "group.id": "b-recovery-check",
                         "enable.auto.commit": False})
    try:
        topic = consumer.list_topics(job.TOPIC, timeout=20).topics[job.TOPIC]
        assert topic.error is None, topic.error
        assert len(topic.partitions) == PARTITIONS
        marks = {str(p): consumer.get_watermark_offsets(TopicPartition(job.TOPIC, p), timeout=20)
                 for p in topic.partitions}
    finally:
        consumer.close()
    assert all(low == high for low, high in marks.values()), \
        f"{job.TOPIC} is not empty, refusing to write synthetic events to it: {marks}"
    return {partition: high for partition, (_, high) in marks.items()}


def _produce(servers, messages, start):
    """Spread the messages over the partitions. Return the end offsets reported by the broker."""
    end, errors, stored = dict(start), [], []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            stored.append(message.offset())
            partition = str(message.partition())
            end[partition] = max(end[partition], message.offset() + 1)

    producer = Producer({"bootstrap.servers": servers, "enable.idempotence": True,
                         "message.timeout.ms": 30_000})
    for number, value in enumerate(messages):
        producer.produce(job.TOPIC, value=value, partition=number % PARTITIONS,
                         on_delivery=delivered)
    assert producer.flush(60) == 0
    assert errors == []
    assert len(stored) == len(messages)
    return end


# --- Running and observing -------------------------------------------------------------------------

def _environment(servers, tmp):
    env = {name: value for name, value in os.environ.items()
           if name not in ("PYSPARK_GATEWAY_PORT", "PYSPARK_GATEWAY_SECRET")}
    env.update(KAFKA_BOOTSTRAP_SERVERS=servers, TMPDIR=str(tmp), PYTHONPATH=str(ROOT))
    return env


def _json_lines(text):
    """Complete lines only: the file of a running process may end in the middle of one."""
    return [json.loads(line) for line in text.split("\n")[:-1] if line.startswith("{")]


class Pipeline:
    """A checkpoint, its lake, and the command line that uses them."""

    def __init__(self, root, name, servers):
        self.lake, self.checkpoint = root / name / "lake", root / name / "checkpoint"
        self.tmp = root / name / "tmp"
        self.tmp.mkdir(parents=True)
        self.env = _environment(servers, self.tmp)
        self.arguments = ["--lake", str(self.lake), "--checkpoint", str(self.checkpoint)]

    def run(self, stage=None):
        """Read to the current end of the topic. With `stage`, die there. Return the JSON lines."""
        program = ["-m", "speed.live_posts_job"] if stage is None else [__file__, stage]
        command = [sys.executable, *program, *self.arguments, "--available-now"]
        done = subprocess.run(command, cwd=ROOT, env=self.env, capture_output=True, text=True,
                              timeout=300)
        print("command:", " ".join(command), "exit:", done.returncode)
        assert done.returncode == (0 if stage is None else KILLED), done.stderr[-6000:]
        return _json_lines(done.stdout)

    def committed(self, batch_id):
        """Whether Spark has recorded the start and the end of a micro-batch."""
        return tuple((self.checkpoint / folder / str(batch_id)).exists()
                     for folder in ("offsets", "commits"))


def _exact(frame):
    """Rows as sorted JSON text, with microseconds."""
    rows = frame.selectExpr(
        "to_json(struct(*), map('timestampFormat', \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\")) AS row")
    return sorted(row.row for row in rows.collect())


def _publications(spark, lake):
    """Time of each version of live_posts, in seconds."""
    table = lake / "speed" / "live_posts"
    if not (table / "_delta_log").exists():
        return []
    history = spark.sql(f"DESCRIBE HISTORY delta.`{table}`").selectExpr(
        "version", "operation", "unix_millis(timestamp) / 1000D AS at").orderBy("version").collect()
    assert [(row.version, row.operation) for row in history] == [
        (version, "WRITE") for version in range(len(history))]
    return [row.at for row in history]


def _stored(spark, lake):
    """Number of stored events, repetitions included."""
    table = lake / "speed" / "recent_events"
    if not (table / "_delta_log").exists():
        return 0
    return spark.read.format("delta").load(str(table)).count()


def _snapshot(spark, lake, version=None):
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    posts = reader.load(str(lake / "speed" / "live_posts"))
    assert posts.columns == COLUMNS
    return posts


def _view(posts):
    """The snapshot in the form of the expected values of WAVES."""
    rows = posts.selectExpr(
        "post_uri", "text", "reposts_now", f"(unix_micros(created_at) - {START_US}) AS created",
        f"transform(reposts, r -> struct(r.did, unix_micros(r.ts) - {START_US} AS us)) AS reposts",
    ).collect()
    view = {row.post_uri.split("/")[-1]: (
        row.created / 60_000_000, row.text,
        [(int(r.did.removeprefix("did:plc:reposter")), r.us / 60_000_000) for r in row.reposts])
        for row in rows}
    assert len(view) == len(rows), "a post appears twice"
    assert all(row.reposts_now == len(row.reposts) for row in rows)
    return view


def _observe(spark, lake):
    return {"rows": _exact(_snapshot(spark, lake)), "view": _view(_snapshot(spark, lake)),
            "state": _exact(job.read_state(spark, str(lake))), "stored": _stored(spark, lake),
            "publications": len(_publications(spark, lake))}


def _counts(batches):
    return [(b["received"], b["accepted"], b["filtered"]) for b in batches]


def _run_reference(spark, servers, pipeline):
    checkpoint = str(pipeline.checkpoint)
    query = job.start_query(
        job.parse_and_count(job.read_raw(spark, servers)), checkpoint,
        job.store_and_publish(spark, str(pipeline.lake), checkpoint), available_now=True)
    try:
        assert query.awaitTermination(300), "the query did not finish"
        return job.batch_counts(query)
    finally:
        query.stop()


@pytest.fixture(scope="module")
def servers():
    return os.environ["KAFKA_BOOTSTRAP_SERVERS"]


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    return tmp_path_factory.mktemp("b-recovery")


@pytest.fixture(scope="module")
def spark(root):
    session = job.create_session(str(root / "warehouse"))
    yield session
    session.stop()


@pytest.fixture(scope="module")
def recovery(spark, servers, root):
    reference = Pipeline(root, "reference", servers)
    interrupted = Pipeline(root, "interrupted", servers)
    offsets = [_empty_topic_offsets(servers)]
    waves = []
    for number, (messages, _, _) in enumerate(WAVES):
        offsets.append(_produce(servers, messages, offsets[-1]))
        wave = {"reference": {"batches": _run_reference(spark, servers, reference)}}
        wave["reference"].update(_observe(spark, reference.lake))
        if number in CRASHES:
            wave["crash"] = {
                "batches": interrupted.run(CRASHES[number]),
                "committed": interrupted.committed(number),
                "stored": _stored(spark, interrupted.lake),
                "publications": len(_publications(spark, interrupted.lake))}
            print("wave", number, CRASHES[number], json.dumps(wave["crash"]))
        wave["interrupted"] = {"batches": interrupted.run(),
                               "committed": interrupted.committed(number)}
        wave["interrupted"].update(_observe(spark, interrupted.lake))
        for name in ("reference", "interrupted"):
            print("wave", number, name, json.dumps(wave[name], ensure_ascii=False))
        waves.append(wave)
    return {"waves": waves, "offsets": offsets, "reference": reference, "interrupted": interrupted}


# --- Recovery --------------------------------------------------------------------------------------

@pytest.mark.parametrize("number", CRASHES)
def test_the_process_died_at_the_chosen_point(recovery, number):
    """Otherwise the recovery tests would prove nothing."""
    crash = recovery["waves"][number]["crash"]
    accepted = [wave[1] for wave in WAVES]
    before, after = sum(accepted[:number]), sum(accepted[:number + 1])
    expected = {"before_append": (before, number), "after_append": (after, number),
                "after_publication": (after, number + 1)}[CRASHES[number]]
    assert (crash["stored"], crash["publications"]) == expected
    assert crash["committed"] == (True, False)
    assert crash["batches"] == []


@pytest.mark.parametrize("number", range(len(WAVES)))
@pytest.mark.parametrize("name", ["reference", "interrupted"])
def test_each_wave_publishes_the_expected_posts_once(recovery, name, number):
    observed = recovery["waves"][number][name]
    assert observed["view"] == WAVES[number][2]
    assert observed["publications"] == number + 1


@pytest.mark.parametrize("number", range(len(WAVES)))
def test_recovery_matches_the_reference(recovery, number):
    """All 12 columns of live_posts, the state, and the stored events including repetitions."""
    reference, interrupted = (recovery["waves"][number][n] for n in ("reference", "interrupted"))
    for part in ("rows", "state", "stored", "publications"):
        assert interrupted[part] == reference[part], part


@pytest.mark.parametrize("number", range(len(WAVES)))
@pytest.mark.parametrize("name", ["reference", "interrupted"])
def test_offsets_and_counts_of_each_batch(recovery, name, number):
    messages, accepted, _ = WAVES[number]
    batches = recovery["waves"][number][name]["batches"]
    assert [batch["batch_id"] for batch in batches] == [number]
    assert _counts(batches) == [(len(messages), accepted, len(messages) - accepted)]
    # The expected offsets come from the delivery reports of the broker, for all six partitions.
    start, end = recovery["offsets"][number], recovery["offsets"][number + 1]
    assert batches[0]["end_offsets"] == end
    # Spark may give no start for the first micro-batch of a checkpoint.
    assert batches[0]["start_offsets"] in ([start, None] if number == 0 else [start])


def test_every_batch_ends_committed(recovery):
    for wave in recovery["waves"]:
        assert wave["interrupted"]["committed"] == (True, True)


def test_every_published_version_matches_the_reference(spark, recovery):
    for version, (_, _, expected) in enumerate(WAVES):
        reference, interrupted = (_snapshot(spark, recovery[name].lake, version)
                                  for name in ("reference", "interrupted"))
        assert _exact(interrupted) == _exact(reference)
        assert _view(interrupted) == expected


def test_old_events_are_removed_and_both_tables_keep_files_one_day(spark, recovery):
    lake = recovery["interrupted"].lake
    accepted = [wave[1] for wave in WAVES]
    assert [wave["interrupted"]["stored"] for wave in recovery["waves"]] == [
        *(sum(accepted[:n + 1]) for n in range(len(WAVES) - 1)), 1]
    for table in ("recent_events", "live_posts"):
        path = lake / "speed" / table
        properties = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
        assert properties == {"delta.deletedFileRetentionDuration": "interval 1 days"}
        print(table, "bytes on disk:", sum(p.stat().st_size for p in path.rglob("*") if p.is_file()))


@pytest.mark.parametrize("lake, checkpoint, batch_id", [
    ("missing", "reference", len(WAVES)),  # the stored events are gone
    ("reference", "reference", len(WAVES) + 2),  # some micro-batches were never stored
    ("reference", "interrupted", 0),  # the events belong to another checkpoint
])
def test_incomplete_history_stops_the_job(spark, recovery, tmp_path, lake, checkpoint, batch_id):
    lake = tmp_path if lake == "missing" else recovery[lake].lake
    before = _stored(spark, lake), len(_publications(spark, lake))
    write_batch = job.store_and_publish(spark, str(lake), str(recovery[checkpoint].checkpoint))
    batch = parse_events(spark.createDataFrame([(_post("p9", 1001),)], "value binary"))
    with pytest.raises(RuntimeError, match="incomplete history"):
        write_batch(batch, batch_id)
    assert (_stored(spark, lake), len(_publications(spark, lake))) == before


# --- Cadence ---------------------------------------------------------------------------------------

def _to_next_trigger():
    """Spark starts processing-time triggers at multiples of the interval since 1970."""
    return TRIGGER_S - time.time() % TRIGGER_S


def _wait_for_batches(process, output, errors, count):
    deadline = time.time() + TRIGGER_S + 120
    while time.time() < deadline:
        batches = _json_lines(output.read_text(encoding="utf-8"))
        if len(batches) >= count:
            return batches
        assert process.poll() is None, errors.read_text(encoding="utf-8")[-6000:]
        time.sleep(1)
    raise AssertionError(f"{len(batches)} batches instead of {count}")


@pytest.fixture(scope="module")
def cadence(spark, servers, root, recovery):
    pipeline = Pipeline(root, "cadence", servers)
    output, errors = pipeline.tmp / "stdout", pipeline.tmp / "stderr"
    if _to_next_trigger() < 150:  # the first micro-batch must end before the next trigger
        time.sleep(_to_next_trigger() + 1)
    command = [sys.executable, "-m", "speed.live_posts_job", *pipeline.arguments]
    offsets, due = [recovery["offsets"][-1]], []
    with output.open("w") as out, errors.open("w") as err:
        process = subprocess.Popen(command, cwd=ROOT, env=pipeline.env, stdout=out, stderr=err,
                                   start_new_session=True)
        try:
            # The first trigger is immediate and reads all the waves of the recovery part at once.
            _wait_for_batches(process, output, errors, 1)
            for number, (messages, _, _) in enumerate(CADENCE_WAVES):
                assert _to_next_trigger() > 10, "too late to send a whole wave before the trigger"
                due.append(time.time() + _to_next_trigger())
                offsets.append(_produce(servers, messages, offsets[-1]))
                _wait_for_batches(process, output, errors, number + 2)
            published = _publications(spark, pipeline.lake)
            # One trigger without input.
            time.sleep(max(0, due[-1] + TRIGGER_S + 45 - time.time()))
            after_idle = _publications(spark, pipeline.lake)
            alive = process.poll() is None
        finally:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            process.wait(60)
    batches = _json_lines(output.read_text(encoding="utf-8"))
    print("command:", " ".join(command), "running after the idle trigger:", alive)
    print("triggers due:", due, "published:", published, "after idle:", after_idle)
    print("batches:", json.dumps(batches))
    return {"lake": pipeline.lake, "batches": batches, "offsets": offsets, "due": due,
            "published": published, "after_idle": after_idle, "alive": alive}


def test_publishes_at_each_five_minute_trigger_with_input(cadence):
    assert job.TRIGGER == "5 minutes"
    first, second = cadence["due"]
    assert second - first == pytest.approx(TRIGGER_S, abs=1)
    assert len(cadence["published"]) == 3
    for due, published in zip(cadence["due"], cadence["published"][1:]):
        assert -1 <= published - due < 120


def test_idle_trigger_does_not_publish(cadence):
    assert cadence["alive"]
    assert cadence["after_idle"] == cadence["published"]
    assert len(cadence["batches"]) == 3


def test_cadence_offsets_counts_and_posts(spark, cadence):
    received = [sum(len(wave[0]) for wave in WAVES)] + [len(wave[0]) for wave in CADENCE_WAVES]
    accepted = [sum(wave[1] for wave in WAVES)] + [wave[1] for wave in CADENCE_WAVES]
    assert _counts(cadence["batches"]) == [(r, a, r - a) for r, a in zip(received, accepted)]
    assert [batch["end_offsets"] for batch in cadence["batches"]] == cadence["offsets"]
    for version, expected in enumerate([{}, *(wave[2] for wave in CADENCE_WAVES)]):
        assert _view(_snapshot(spark, cadence["lake"], version)) == expected


def test_recovered_pipeline_catches_up_with_the_running_one(spark, recovery, cadence):
    """Other micro-batches, and old events already removed, but the same state and posts."""
    interrupted = recovery["interrupted"]
    batches = interrupted.run()
    assert [batch["end_offsets"] for batch in batches] == [cadence["offsets"][-1]]
    recovered, running = _observe(spark, interrupted.lake), _observe(spark, cadence["lake"])
    assert recovered["publications"] == len(WAVES) + 1
    assert recovered["rows"] == running["rows"]
    assert recovered["state"] == running["state"]


if __name__ == "__main__":
    _run_and_die(sys.argv[1], sys.argv[2:])
