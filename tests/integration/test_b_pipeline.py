"""Check the whole of Module B without D or E: Kafka, then live_posts in Delta, then radar_posts.

Run inside the shared Spark image, with confluent_kafka installed, KAFKA_BOOTSTRAP_SERVERS set to a
disposable broker whose bluesky.raw topic is empty, and ELASTICSEARCH_URL set to a disposable
instance. Without them the tests fail instead of being skipped. The lake and the checkpoint are in a
temporary folder. The index has its own name and is deleted afterwards.

The two real command lines run side by side, with their normal 5-minute trigger and 10-second poll.
One batch of the speed job is one version of live_posts:

  start     the radar job starts alone, without live_posts, accounts or model: it must wait
  version 0 the first wave of events, already in Kafka when the speed job starts
  version 1 the second wave, at the next trigger
  version 2 the third wave, at the trigger after that
  version 3 all the events so far, sent again
  stop      both jobs are stopped, and the fourth wave is sent while they are down
  restart   the radar job first: it publishes version 3 again. Then the speed job
  version 4 the fourth wave

This takes 16 to 22 minutes, because it waits for the real triggers. To save memory, no third JVM
runs beside the jobs: the Delta versions are read after both have stopped. For the same reason, the
jobs run with the Spark options of SMALL: they change the memory and the number of tasks, not the
code or its results. So this run does not measure the speed of the jobs with their normal options.

Expected values come from POSTS, which says by hand in which waves each post is listed. Event times
are fixed and far from the time of the run, so using the computer's clock would give other results.
"""
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from elasticsearch import Elasticsearch

ROOT = Path(__file__).resolve().parents[2]
MAPPING = json.loads((ROOT / "serving/mappings/radar_posts.json").read_text(encoding="utf-8"))
TOPIC = "bluesky.raw"
PARTITIONS = 6
TRIGGER_S = 300
# Two JVMs share 2 CPUs and 4 GB with the temporary folder. By default, each may use 1 GB of heap,
# and a shuffle of our few thousand events makes 200 tasks. Without progress bars, stderr is readable.
SMALL = ("--driver-memory 768m "
         "--driver-java-options '-XX:+UseSerialGC -XX:TieredStopAtLevel=1' "
         "--conf spark.sql.shuffle.partitions=4 "
         "--conf spark.databricks.delta.snapshotPartitions=2 "
         "--conf spark.ui.showConsoleProgress=false")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
LIVE_TYPES = [
    ("snapshot_ts", "timestamp"), ("post_uri", "string"), ("author_did", "string"),
    ("created_at", "timestamp"), ("lang", "string"), ("text_length", "int"),
    ("is_reply", "boolean"), ("is_quote", "boolean"),
    ("reposts", "array<struct<did:string,ts:timestamp,via_did:string>>"), ("text", "string"),
    ("reposts_now", "int"), ("reposts_30m", "int")]


# --- Events ----------------------------------------------------------------------------------------

START_US = 1798401600000000  # 2026-12-27T20:00:00Z. Times below are minutes after it.
CLOCKS = [180, 185, 190, 195]  # the latest event of each wave: the expected snapshot_ts
NEVER = len(CLOCKS)


@dataclass(frozen=True)
class Post:
    """A post that is listed from wave `wave`, when its create arrives, until before wave `gone`."""
    name: str
    created: float
    reposts: tuple  # (number of the reposter, minute, wave in which the repost arrives)
    wave: int = 0
    gone: int = NEVER
    text: str = "Cà phê 💖"
    langs: tuple = ("vi", "en")
    is_reply: bool = False
    is_quote: bool = False
    edit: tuple = (NEVER, 0, "")  # wave, minute, new text


def _burst(count, minute, wave=0):
    """`count` accounts, one after the other within the same minute."""
    return tuple((number, minute + number / 100, wave) for number in range(1, count + 1))


def _ordinary(number):
    """One of 120 posts with 1 to 7 reposts. In each wave some get a repost, and others slow down.

    The reposts at 155 and 160 are exactly 30 minutes before the second and third snapshots.
    """
    reposts = [(1, 170, 0), (2, 160, 0), (3, 155, 0), (4, 140, 0)][:1 + number % 4]
    reposts += [(4 + wave, 178 + 5 * wave, wave)
                for wave, every in ((1, 3), (2, 5), (3, 7)) if number % every == 0]
    return Post(f"m{number:03d}", 100 + number / 4 + number / 60_000_000, tuple(reposts),
                text="" if number == 6 else f"post {number} 💖",
                langs=("vi", "en") if number % 2 else (),
                is_reply=number % 10 == 1, is_quote=number % 10 == 2,
                edit=(2, 187, "edited 日本") if number == 3 else (NEVER, 0, ""))


POSTS = [
    *map(_ordinary, range(120)),
    Post("full", 110, (*_burst(9, 170), (10, 183, 1)), gone=1),  # a tenth repost
    Post("gone", 111, _burst(8, 170), gone=1),  # deleted in the second wave
    Post("old", 2, _burst(7, 171), gone=1),  # more than 3 hours old at the second snapshot
    Post("late", 120, _burst(6, 172), wave=1),  # its create arrives one wave after its reposts
    Post("twice", 112, ((1, 170, 0), (2, 171, 0))),  # reposted again by the first account
    *(Post(f"new{n}", 182, _burst(5, 184, 1), wave=1) for n in range(10)),
    *(Post(f"last{n}", 191, _burst(7, 194, 3), wave=3) for n in range(5)),
]


def _us(minute):
    return START_US + round(minute * 60_000_000)


def _author(name):
    return f"did:plc:author{name}"


def _uri(name):
    return f"at://{_author(name)}/app.bsky.feed.post/{name}"


def _reposter(number):
    return f"did:plc:reposter{number}"


def _message(did, minute, commit):
    return json.dumps({"did": did, "time_us": _us(minute), "kind": "commit", "commit": commit},
                      ensure_ascii=False).encode()


def _write(name, minute, operation="create", text="", langs=(), is_reply=False, is_quote=False,
           label=None):
    record = {"text": text}
    if langs:
        record["langs"] = list(langs)
    if is_reply:
        record["reply"] = {"parent": {"uri": _uri("parent")}}
    if is_quote:
        record["embed"] = {"record": {"uri": _uri("quoted")}}
    if label:
        record["labels"] = {"values": [{"val": label}]}
    return _message(_author(name), minute, {
        "operation": operation, "collection": "app.bsky.feed.post", "rkey": name, "record": record})


def _delete(name, minute):
    return _message(_author(name), minute, {
        "operation": "delete", "collection": "app.bsky.feed.post", "rkey": name})


def _repost(name, minute, did):
    record = {"subject": {"uri": _uri(name)}}
    if did == _reposter(2):
        record["via"] = {"uri": f"at://{_reposter(1)}/app.bsky.feed.repost/r"}
    return _message(did, minute, {
        "operation": "create", "collection": "app.bsky.feed.repost", "rkey": "r", "record": record})


def _reposts(name, count, minute=170):
    return [_repost(name, at, _reposter(number)) for number, at, _ in _burst(count, minute)]


# Posts that must never be listed, and changes to those of POSTS.
OTHERS = [
    [
        _write("none", 105),  # no repost
        _write("self", 105), _repost("self", 170, _author("self")),
        _write("adult", 105, label="porn"), *_reposts("adult", 9),
        _write("big", 105), *_reposts("big", 10),
        _write("older", -1), *_reposts("older", 8),  # 3 hours and 1 minute old
        *_reposts("unseen", 8),  # no create
        _repost("twice", 175, _reposter(1)),
    ],
    [_delete("gone", 184)],
    [],
    [],
]
FILTERED = 3  # messages of each wave that are neither a post nor a repost


def _messages(wave):
    """All the messages of a wave. The filtered like is later than the clock, and must not move it."""
    messages = []
    for post in POSTS:
        if post.wave == wave:
            messages.append(_write(post.name, post.created, "create", post.text, post.langs,
                                   post.is_reply, post.is_quote))
        messages += [_repost(post.name, minute, _reposter(number))
                     for number, minute, arrival in post.reposts if arrival == wave]
        if post.edit[0] == wave:
            messages.append(_write(post.name, post.edit[1], "update", post.edit[2], post.langs,
                                   post.is_reply, post.is_quote))
    like = _message("did:plc:liker", CLOCKS[wave] + 30, {
        "operation": "create", "collection": "app.bsky.feed.like", "rkey": "l",
        "record": {"subject": {"uri": _uri("none")}}})
    return [*messages, *OTHERS[wave], _write(f"clock{wave}", CLOCKS[wave]), like, b"not json", None]


WAVES = [_messages(wave) for wave in range(len(CLOCKS))]
REPLAY = [message for wave in WAVES[:3] for message in wave]
# For each version of live_posts: its messages, and the wave whose posts it must hold.
BATCHES = [(WAVES[0], 0), (WAVES[1], 1), (WAVES[2], 2), (REPLAY, 2), (WAVES[3], 3)]


# --- Expected results ------------------------------------------------------------------------------

def _expected_posts(wave):
    """The rows of live_posts by address, with times in microseconds."""
    snapshot, rows = _us(CLOCKS[wave]), {}
    for post in POSTS:
        if not post.wave <= wave < post.gone:
            continue
        reposts = sorted(
            ({"did": _reposter(number), "ts": _us(minute),
              "via_did": _reposter(1) if number == 2 else None}
             for number, minute, arrival in post.reposts if arrival <= wave),
            key=lambda repost: repost["ts"])
        text = post.edit[2] if post.edit[0] <= wave else post.text
        rows[_uri(post.name)] = {
            "snapshot_ts": snapshot, "post_uri": _uri(post.name), "author_did": _author(post.name),
            "created_at": _us(post.created), "lang": post.langs[0] if post.langs else "?",
            "text_length": len(text), "is_reply": post.is_reply, "is_quote": post.is_quote,
            "reposts": reposts, "text": text, "reposts_now": len(reposts),
            "reposts_30m": sum(repost["ts"] > snapshot - 30 * 60_000_000 for repost in reposts)}
    return rows


def _best_first(wave):
    return sorted(_expected_posts(wave).values(),
                  key=lambda row: (-row["reposts_30m"], row["post_uri"]))


def _expected_list(wave):
    """The documents of radar_posts by ID, without updated_at, with times in microseconds."""
    return {str(rank): {
        "rank": rank, "post_uri": row["post_uri"],
        "post_url": f"https://bsky.app/profile/{row['author_did']}/post/"
                    f"{row['author_did'].removeprefix('did:plc:author')}",
        "text": row["text"], "author_did": row["author_did"], "created_at": row["created_at"],
        "score": float(row["reposts_30m"]), "reposts_now": row["reposts_now"],
        "reposts_30m": row["reposts_30m"], "community_name": None,
        "top_reposters": [repost["did"] for repost in row["reposts"][:3]],
        "snapshot_ts": row["snapshot_ts"],
    } for rank, row in enumerate(_best_first(wave)[:100], 1)}


# --- Kafka and Elasticsearch -----------------------------------------------------------------------

def _empty_topic_offsets(servers):
    consumer = Consumer({"bootstrap.servers": servers, "group.id": "b-pipeline-check",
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
        producer.produce(TOPIC, value=value, partition=number % PARTITIONS, on_delivery=delivered)
    assert producer.flush(60) == 0
    assert errors == []
    assert len(stored) == len(messages)
    return end


def _read_list(es, index):
    """The documents of the index by ID. The search does not refresh the index."""
    hits = es.search(index=index, size=1000, query={"match_all": {}})["hits"]["hits"]
    documents = {hit["_id"]: hit["_source"] for hit in hits}
    assert len(documents) == len(hits)
    return documents


def _moment(text):
    assert text.endswith("Z"), text
    return datetime.fromisoformat(text)


def _without_update_time(documents):
    """The documents in the form of _expected_list."""
    comparable = {}
    for rank, source in documents.items():
        row = {name: value for name, value in source.items() if name != "updated_at"}
        for name in ("created_at", "snapshot_ts"):
            row[name] = (_moment(row[name]) - EPOCH) // timedelta(microseconds=1)
        comparable[rank] = row
    return comparable


def _updated_at(documents):
    """The time of publication, in seconds: the same for the whole list."""
    [text] = {source["updated_at"] for source in documents.values()}
    return _moment(text).timestamp()


# --- The two jobs ----------------------------------------------------------------------------------

def _processes(group):
    """Names of the processes of the group, by ID. Without zombies: nothing may be reaping them."""
    found = {}
    for stat in Path("/proc").glob("[0-9]*/stat"):
        try:
            name, rest = stat.read_text().rsplit(")", 1)
        except (FileNotFoundError, ProcessLookupError):
            continue
        state, _parent, its_group = rest.split()[:3]
        if int(its_group) == group and state not in "ZX":
            found[int(stat.parent.name)] = name.split("(", 1)[1]
    return found


def _usage():
    """Memory and CPU of the container so far. Files that this kernel does not have are left out."""
    usage = {}
    for name in ("memory.current", "memory.peak", "memory.swap.current", "memory.pressure",
                 "cpu.pressure", "io.pressure"):
        try:
            usage[name] = " ".join(Path("/sys/fs/cgroup", name).read_text().split())
        except OSError:
            pass
    return json.dumps(usage)


class Job:
    """One of the two command lines, running with its JVM in its own process group."""

    def __init__(self, root, name, *arguments):
        folder = root / name
        (folder / "tmp").mkdir(parents=True)
        self.name, self.output, self.errors = name, folder / "stdout", folder / "stderr"
        env = {key: value for key, value in os.environ.items()
               if key not in ("PYSPARK_GATEWAY_PORT", "PYSPARK_GATEWAY_SECRET")}
        # Another time zone than UTC, to show that the results do not depend on it.
        env.update(TMPDIR=str(folder / "tmp"), TZ="Asia/Ho_Chi_Minh")
        # The options of the image come first, and pyspark-shell must stay last.
        options = env.get("PYSPARK_SUBMIT_ARGS", "").strip().removesuffix("pyspark-shell")
        env["PYSPARK_SUBMIT_ARGS"] = f"{options} {SMALL} pyspark-shell".strip()
        self.command = [sys.executable, "-m", *arguments]
        with self.output.open("w") as out, self.errors.open("w") as err:
            self.process = subprocess.Popen(self.command, cwd=ROOT, env=env, stdout=out, stderr=err,
                                            start_new_session=True)
        print(name, "command:", " ".join(self.command))
        print(name, "PYSPARK_SUBMIT_ARGS:", env["PYSPARK_SUBMIT_ARGS"])

    def wait_for(self, find, what, seconds):
        """Return the first true value of find()."""
        deadline = time.time() + seconds
        while time.time() < deadline:
            found = find()
            if found:
                return found
            assert self.process.poll() is None, self.explain("stopped")
            time.sleep(1)
        raise AssertionError(self.explain(f"no {what} after {seconds:.0f} s"))

    def explain(self, problem):
        """Add what tells a slow machine from a stuck job: resources, busy threads and errors."""
        for process, name in _processes(self.process.pid).items():
            if name == "java":
                try:
                    os.kill(process, signal.SIGQUIT)  # the JVM prints its threads and goes on
                except ProcessLookupError:
                    pass
        time.sleep(3)
        output = self.output.read_text(encoding="utf-8", errors="replace")
        threads = [part[:900] for part in output.split("\n\n")
                   if part.lstrip().startswith(('"Executor task', '"stream execution'))]
        errors = self.errors.read_text(encoding="utf-8", errors="replace")[-3000:]
        return "\n".join([f"{self.name}: {problem}", _usage(), *threads[-4:], errors])

    def line(self, key, value, seconds):
        """Wait for the JSON line with this value."""
        def find():
            # Complete lines only: the last one may still be being written.
            lines = self.output.read_text(encoding="utf-8").split("\n")[:-1]
            reports = [json.loads(line) for line in lines if line.startswith("{")]
            return next((report for report in reports if report[key] == value), None)
        return self.wait_for(find, f"{key} {value}", seconds)

    def stop(self):
        """Stop the process and its JVM. Return the exit status."""
        for number in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(self.process.pid, number)
            except ProcessLookupError:
                pass
            status = self.process.wait(60)
            deadline = time.time() + 60
            while _processes(self.process.pid) and time.time() < deadline:
                time.sleep(0.5)
            if not _processes(self.process.pid):
                print(self.name, "exit status:", status)
                return status
        raise AssertionError(f"{self.name} is still running")


def _to_next_trigger():
    """Spark starts processing-time triggers at multiples of the interval since 1970."""
    return TRIGGER_S - time.time() % TRIGGER_S


def _utc(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


@pytest.fixture(scope="module")
def es():
    client = Elasticsearch(os.environ["ELASTICSEARCH_URL"], request_timeout=30)
    print("Elasticsearch", client.info()["version"]["number"])
    yield client
    client.close()


@pytest.fixture(scope="module")
def index(es):
    name = f"b-pipeline-{uuid.uuid4().hex}"
    es.indices.create(index=name, **MAPPING)
    yield name
    es.indices.delete(index=name)


@pytest.fixture(scope="module")
def run(es, index, tmp_path_factory):
    """Run the whole scenario. The tests below only look at what it recorded."""
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    root = tmp_path_factory.mktemp("b-pipeline")
    lake, checkpoint = root / "lake", root / "checkpoint"
    offsets, versions, jobs = [_empty_topic_offsets(servers)], [], []

    def start(name, *arguments):
        jobs.append(Job(root, name, *arguments, "--lake", str(lake)))
        return jobs[-1]

    def start_radar(name):
        return start(name, "serving.radar_job", "--index", index)

    def start_speed(name):
        return start(name, "speed.live_posts_job", "--checkpoint", str(checkpoint))

    def produce(messages):
        offsets.append(_produce(servers, messages, offsets[-1]))

    def observe(due):
        """Wait until both jobs have finished with the next version."""
        number = len(versions)
        batch = speed.line("batch_id", number, max(0, due - time.time()) + 240)
        report = radar.line("live_posts_version", number, 120)
        done = time.time()
        documents = _read_list(es, index)
        versions.append({"due": due, "done": done, "batch": batch, "report": report,
                         "list": documents})
        print(f"version {number}: due {_utc(due)}, done after {done - due:.0f} s, "
              f"batch {json.dumps(batch)}, radar {json.dumps(report)}, {len(documents)} documents, "
              f"best {[documents[str(rank)]['post_uri'].split('/')[-1] for rank in range(1, 6)]}")
        print("resources:", _usage())

    began = time.time()
    try:
        radar = start_radar("radar")
        radar.wait_for(lambda: f"waiting for {lake}" in radar.errors.read_text(encoding="utf-8"),
                       "message about the missing table", 180)
        time.sleep(15)  # at least one more poll
        missing = {"lake": lake.exists(), "alive": radar.process.poll() is None,
                   "output": radar.output.read_text(encoding="utf-8"),
                   "documents": len(_read_list(es, index))}
        print("without any input:", missing)

        produce(WAVES[0])
        if _to_next_trigger() < 150:  # the first batch must end before the next trigger
            time.sleep(_to_next_trigger() + 1)
        speed = start_speed("speed")
        observe(time.time())  # the first trigger is immediate
        for number in (1, 2, 3):
            if number == 1 and _to_next_trigger() < 20:
                time.sleep(_to_next_trigger() + 5)
            assert _to_next_trigger() > 10, "too late to send a whole wave before the trigger"
            due = time.time() + _to_next_trigger()
            produce(BATCHES[number][0])
            observe(due)

        committed = (checkpoint / "commits" / "3").exists()
        statuses = [speed.stop(), radar.stop()]
        stopped = time.time()
        produce(WAVES[3])
        down = _read_list(es, index)

        radar = start_radar("radar-restarted")
        report = radar.line("live_posts_version", 3, 180)
        again = {"report": report, "list": _read_list(es, index)}
        print("radar restarted:", json.dumps(report))
        speed = start_speed("speed-restarted")
        observe(time.time())
        statuses += [speed.stop(), radar.stop()]
    finally:
        for job in jobs:
            if _processes(job.process.pid):
                job.stop()
    print("broker offsets:", json.dumps(offsets))
    print(f"scenario: {time.time() - began:.0f} s, exit statuses {statuses}")
    return {"lake": lake, "offsets": offsets, "versions": versions, "missing": missing,
            "committed": committed, "statuses": statuses, "stopped": stopped, "down": down,
            "again": again}


@pytest.fixture(scope="module")
def tables(run, tmp_path_factory):
    """Each version of live_posts, read once both jobs have stopped."""
    from speed.live_posts_job import create_session

    spark = create_session(str(tmp_path_factory.mktemp("warehouse")))
    try:
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        path = str(run["lake"] / "speed" / "live_posts")
        commits = {row.version: row.at for row in spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
                   .selectExpr("version", "unix_millis(timestamp) / 1000D AS at").collect()}
        rows = []
        for version in sorted(commits):
            frame = spark.read.format("delta").option("versionAsOf", version).load(path)
            assert frame.dtypes == LIVE_TYPES
            found = [row.asDict(recursive=True) for row in frame.selectExpr(
                "post_uri", "author_did", "lang", "text_length", "is_reply", "is_quote", "text",
                "reposts_now", "reposts_30m",
                "unix_micros(snapshot_ts) AS snapshot_ts", "unix_micros(created_at) AS created_at",
                "transform(reposts, r -> named_struct('did', r.did, 'ts', unix_micros(r.ts), "
                "'via_did', r.via_did)) AS reposts").collect()]
            rows.append({row["post_uri"]: row for row in found})
            assert len(rows[-1]) == len(found), "a post appears twice"
            print(f"live_posts version {version}: {len(found)} posts, "
                  f"committed {_utc(commits[version])}")
        return {"commits": commits, "rows": rows}
    finally:
        spark.stop()


# --- Tests -----------------------------------------------------------------------------------------

def test_the_scenario_covers_the_rules():
    """Otherwise the comparisons below would prove less than they seem to."""
    orders = [_best_first(wave) for wave in range(len(CLOCKS))]
    print("eligible posts of each wave:", [len(order) for order in orders])
    for order in orders:
        assert len(order) > 100
        # The address decides who gets rank 100, and the rate is not simply the number of reposts.
        assert order[99]["reposts_30m"] == order[100]["reposts_30m"]
        assert any(row["reposts_30m"] < row["reposts_now"] for row in order[:100])
    lists = [[row["post_uri"] for row in order[:100]] for order in orders]
    assert all(before != after for before, after in zip(lists, lists[1:]))
    # What leaves the list in the second wave was in it, and what enters it was not.
    assert {_uri(name) for name in ("full", "gone", "old")} <= set(lists[0]) - set(lists[1])
    assert _uri("late") in set(lists[1]) - set(lists[0])
    assert "edited 日本" in [row["text"] for row in orders[2][:100]]


def test_radar_waits_while_live_posts_is_missing(run):
    assert run["missing"] == {"lake": False, "alive": True, "output": "", "documents": 0}


def test_accounts_and_model_were_missing_all_along(run):
    assert [path.name for path in run["lake"].iterdir()] == ["speed"]


@pytest.mark.parametrize("version", range(len(BATCHES)))
def test_live_posts_holds_the_expected_posts(tables, version):
    expected, observed = _expected_posts(BATCHES[version][1]), tables["rows"][version]
    print("posts: expected", len(expected), "observed", len(observed))
    assert observed == expected


@pytest.mark.parametrize("version", range(len(BATCHES)))
def test_radar_posts_holds_exactly_the_best_100(run, version):
    observed = _without_update_time(run["versions"][version]["list"])
    assert sorted(observed, key=int) == [str(rank) for rank in range(1, 101)]
    assert observed == _expected_list(BATCHES[version][1])


def test_a_new_list_at_each_active_five_minute_trigger(run, tables):
    first, second = run["versions"][1:3]
    assert second["due"] - first["due"] == pytest.approx(TRIGGER_S, abs=1)
    for number, version in ((1, first), (2, second)):
        committed, updated = tables["commits"][number], _updated_at(version["list"])
        print(f"version {number}: due {_utc(version['due'])}, committed {_utc(committed)}, "
              f"published {_utc(updated)}")
        assert version["due"] - 1 <= committed <= updated < version["due"] + TRIGGER_S
        assert version["report"]["published"] == 100
        assert _moment(version["report"]["updated_at"]).timestamp() == updated


@pytest.mark.parametrize("version", range(len(BATCHES)))
def test_both_jobs_finish_a_version_within_one_interval(run, version):
    """Otherwise the lists fall behind the triggers. For 0 and 4, the start of Spark is included."""
    observed = run["versions"][version]
    print(f"version {version}: done after {observed['done'] - observed['due']:.0f} s")
    assert observed["done"] - observed["due"] < TRIGGER_S


def test_replay_changes_nothing(run, tables):
    """The same events at new offsets: a new version with the same rows, and no new publication."""
    before, after = run["versions"][2:4]
    assert after["batch"]["received"] == len(REPLAY)
    assert tables["rows"][3] == tables["rows"][2]
    assert after["report"] == {"live_posts_version": 3, "published": None, "snapshot_ts": None,
                               "updated_at": None}
    assert after["list"] == before["list"]  # updated_at included


@pytest.mark.parametrize("version", range(len(BATCHES)))
def test_offsets_and_counts_of_each_batch(run, version):
    """The expected offsets come from the delivery reports of the broker, for all six partitions."""
    messages, batch = BATCHES[version][0], run["versions"][version]["batch"]
    start, end = run["offsets"][version:version + 2]
    filtered = FILTERED * (3 if messages is REPLAY else 1)
    assert (batch["received"], batch["accepted"], batch["filtered"]) == (
        len(messages), len(messages) - filtered, filtered)
    assert all(end[partition] > start[partition] for partition in start)
    assert batch["end_offsets"] == end
    # Spark may give no start for the first batch of a checkpoint.
    assert batch["start_offsets"] in ([start, None] if version == 0 else [start])


def test_both_jobs_ran_until_they_were_stopped(run):
    assert run["committed"]
    assert run["statuses"] == [-signal.SIGTERM] * 4


def test_the_list_stays_while_the_jobs_are_down(run):
    assert run["down"] == run["versions"][3]["list"]


def test_restarted_radar_publishes_the_same_ranks_again(run):
    again = run["again"]
    assert again["report"]["published"] == 100
    assert _without_update_time(again["list"]) == _expected_list(2)
    assert _updated_at(again["list"]) > run["stopped"]


def test_restarted_speed_job_continues_from_its_last_offsets(run, tables):
    """The events sent while it was down are read once, and give one new version and one new list."""
    before, after = run["versions"][3:5]
    assert after["batch"]["start_offsets"] == before["batch"]["end_offsets"]
    assert sorted(tables["commits"]) == list(range(len(BATCHES)))
    assert after["report"]["published"] == 100
    assert _updated_at(after["list"]) > _updated_at(run["again"]["list"])
