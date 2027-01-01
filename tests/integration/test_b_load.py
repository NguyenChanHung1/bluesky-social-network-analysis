"""Measure the speed job on recorded real events: throughput, processing time and retained state
(PLAN.md section 6).

Run inside the shared Spark image, with confluent_kafka installed, KAFKA_BOOTSTRAP_SERVERS set to a
disposable broker whose bluesky.raw topic is empty, and BSKY_LIVE set to the output folder of a crawler,
which may be stopped. Without them the tests fail instead of being skipped. BSKY_LIVE is only read, and
every table and checkpoint is in a temporary folder.

  select    the latest 3 h 30 min of event time that closed files cover without an empty minute
  replay    the first 3 h 10 min are sent to Kafka, then four steps of 5 minutes of event time
  job       after each of the five, the normal command line with --available-now, always with the same
            checkpoint and lake. Each run must add one micro-batch and one version of live_posts
  audit     after the last run, Python reads the same Kafka offsets again and classifies every message
            with its own rules. Spark then measures each version of the Delta tables

A replay does not prove the 5-minute cadence or the delay of the live stream. The report cites earlier
live runs for the cadence (EARLIER_LIVE_RUNS) and says that this run did not measure it.

The volumes of PLAN.md are estimates: they are reported next to the observed values, never asserted.
Designed for 10 to 15 minutes with 2 CPUs and 4 GB. The computer's clock only measures processing time.
"""
import gzip
import io
import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import time
import zlib
from array import array
from bisect import bisect_right
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from hashlib import blake2b
from itertools import pairwise
from pathlib import Path
from urllib.parse import unquote, urlparse

import numpy as np
import pytest
from confluent_kafka import Consumer, TopicPartition

import speed.live_posts_job as job
from crawler.kafka_producer import EventProducer
from speed.post_state import merge_events, recent_posts
from speed.snapshot import TABLE

ROOT = Path(__file__).resolve().parents[2]
PARTITIONS = 6
MINUTE_US = 60_000_000
RECENT_US = 180 * MINUTE_US
CUTS_MIN = (0, 190, 195, 200, 205, 210)  # each run reads the events between two cuts, end excluded
INTERVAL_US = CUTS_MIN[-1] * MINUTE_US
RUNS = len(CUTS_MIN) - 1
SNAPSHOTS_PER_DAY = 288  # one every 5 minutes, as in PLAN.md
JOBS_DEADLINE_S = 2_400  # leaves 20 minutes of the 3,600 s for the audit

NOT_MEASURED = "not measured by this run"
EARLIER_LIVE_RUNS = {
    "status": NOT_MEASURED,
    "source": "two runs on the live stream on 2026-12-31, with the same speed job",
    "run": "B-014-e7e6824cf0ce",
    "logs": ["r1-runtime-1-B-014-ed9942911d", "r1-runtime-1-B-014-e1bb1dd5af"],
    "seconds_between_snapshots": "297 to 303",
    "live_batch_seconds": "44 to 53, with 2 CPUs",
    "plan": "a snapshot every 300 s",
    "real_trigger_tested_by": ["B-008", "B-012"],
}
LIMITS = [
    "A replay does not prove the 5-minute cadence or the live delay.",
    "3 h 30 min of events cannot show the removal of hours older than 6 hours, nor a daily VACUUM.",
    "The volumes of PLAN.md are estimates, not limits.",
]


# --- Rules of the audit, written without speed/event_parser.py ---------------------------------------

DID = re.compile(r"did:[^/]+")
RKEY = re.compile(r"[^/]+")
POST_URI = re.compile(r"at://did:[^/]+/app\.bsky\.feed\.post/[^/]+")
NAMES = {"app.bsky.feed.like": "like", "app.bsky.graph.follow": "follow"}


def classify(value):
    """Return the category of a message and its event, None if the message is malformed.

    accepted_*    what the job must keep
    irrelevant_*  valid, but not used by B: likes, follows, account events, deletes of reposts
    invalid_*     a post or a repost that lacks what B needs
    malformed     not a JSON event with an account and a time
    """
    try:
        event = json.loads(value)
    except (TypeError, ValueError):
        return "malformed", None
    if (not isinstance(event, dict) or not isinstance(event.get("did"), str)
            or not DID.fullmatch(event["did"]) or type(event.get("time_us")) is not int):
        return "malformed", None
    commit = event.get("commit")
    if not isinstance(commit, dict):
        return "irrelevant_account", event
    collection, operation, record = (commit.get(k) for k in ("collection", "operation", "record"))
    is_write = operation in ("create", "update") and isinstance(record, dict)
    if collection == "app.bsky.feed.post":
        rkey = commit.get("rkey")
        valid = (isinstance(rkey, str) and RKEY.fullmatch(rkey)
                 and (operation == "delete" or is_write))
        return (f"accepted_post_{operation}" if valid else "invalid_post"), event
    if collection == "app.bsky.feed.repost":
        if operation == "delete":
            return "irrelevant_repost_delete", event
        subject = record.get("subject") if is_write else None
        uri = subject.get("uri") if isinstance(subject, dict) else None
        valid = isinstance(uri, str) and POST_URI.fullmatch(uri)
        return (f"accepted_repost_{operation}" if valid else "invalid_repost"), event
    return f"irrelevant_{NAMES.get(collection, 'other')}", event


def identity(event):
    """64-bit hash of what makes an event the same when it is delivered again.

    For a commit this is the identity given in README.md. time_us is left out, because it can differ
    between two Jetstream servers. Account events have a sequence number instead of a revision.
    """
    commit = event.get("commit")
    if isinstance(commit, dict):
        parts = [event["did"], *(commit.get(k) for k in ("rev", "collection", "rkey"))]
    else:
        body = event.get(event.get("kind"))
        parts = [event["did"], event.get("kind"),
                 body.get("seq") if isinstance(body, dict) else event["time_us"]]
    text = "\x1f".join(map(str, parts)).encode("utf-8", "surrogatepass")
    return int.from_bytes(blake2b(text, digest_size=8).digest(), "little")


@dataclass
class Tally:
    """Size and checksum of messages, in any order: equal if the same values were sent and read."""
    messages: int = 0
    bytes: int = 0
    crc_sum: int = 0

    def add(self, value):
        self.messages += 1
        self.bytes += len(value)
        self.crc_sum += zlib.crc32(value)


class Audit:
    """Counts, times and duplicates of each micro-batch."""

    def __init__(self, batches):
        self.counts = [Counter() for _ in range(batches)]
        self.tallies = [Tally() for _ in range(batches)]
        self.event_us = [array("q") for _ in range(batches)]
        self.accepted_max_us = [0] * batches
        self.minutes = Counter()
        self.hashes, self.hash_batch, self.hash_accepted = array("Q"), array("H"), array("B")

    def add(self, batch, value):
        category, event = classify(value)
        self.counts[batch][category] += 1
        if event is None:
            return
        time_us, accepted = event["time_us"], category.startswith("accepted")
        if accepted and time_us > self.accepted_max_us[batch]:
            self.accepted_max_us[batch] = time_us
        self.event_us[batch].append(time_us)
        self.minutes[time_us // MINUTE_US] += 1
        self.hashes.append(identity(event))
        self.hash_batch.append(batch)
        self.hash_accepted.append(accepted)

    def total(self, batch, prefix=""):
        return sum(n for name, n in self.counts[batch].items() if name.startswith(prefix))

    def posts_and_reposts(self, batch):
        return sum(n for name, n in self.counts[batch].items() if "post" in name)

    def duplicates(self):
        """For each batch: events already delivered in it or before, and those that are accepted."""
        batch = np.array(self.hash_batch, dtype=np.int64)
        order = np.lexsort((batch, np.array(self.hashes, dtype=np.uint64)))
        ordered = np.array(self.hashes, dtype=np.uint64)[order]
        again = order[1:][ordered[1:] == ordered[:-1]]
        accepted = again[np.array(self.hash_accepted, dtype=bool)[again]]
        return [np.bincount(batch[found], minlength=len(self.counts)).tolist()
                for found in (again, accepted)]


# --- The recorded events ---------------------------------------------------------------------------

HEAD = re.compile(rb'\{"did":"[^"\\]*","time_us":(\d+)[,}]')  # how Jetstream starts every event


def _time_us(line):
    """Event time of a recorded line, or None if it has none."""
    if match := HEAD.match(line):
        return int(match[1])
    try:
        event = json.loads(line)
    except ValueError:
        return None
    time_us = event.get("time_us") if isinstance(event, dict) else None
    return time_us if type(time_us) is int else None


def _lines(path):
    with gzip.open(path, "rb") as file, io.BufferedReader(file, 1 << 20) as lines:
        for line in lines:
            yield line.removesuffix(b"\n")


def _closed_files(folder):
    """The closed files in the order of recording: (time of creation, first time_us, path).

    README.md says to skip .part files: they are still being written, or were left by a crash.
    """
    found = []
    for path in folder.rglob("*.jsonl.gz"):
        if match := re.fullmatch(r"(\d+)-(\d+)\.jsonl\.gz", path.name):
            found.append((int(match[2]), int(match[1]), path))
    return sorted(found)


def _scan(path):
    """For each UTC minute of a file: events, first and last time. Also its lines without a time."""
    minutes, without_time = {}, 0
    for line in _lines(path):
        time_us = _time_us(line)
        if time_us is None:
            without_time += 1
            continue
        found = minutes.get(time_us // MINUTE_US)
        if found is None:
            minutes[time_us // MINUTE_US] = [1, time_us, time_us]
            continue
        found[0] += 1
        if time_us > found[2]:
            found[2] = time_us
        elif time_us < found[1]:
            found[1] = time_us
    return minutes, without_time


def _stretches(minutes):
    """First and last event time of each series of minutes that all have events, latest first."""
    series = []
    for minute in sorted(minutes, reverse=True):
        if series and minute == series[-1][0] - 1:
            series[-1][0] = minute
        else:
            series.append([minute, minute])
    return [(minutes[first][1], minutes[last][2]) for first, last in series]


def _latest_start(minutes):
    """Start of the latest interval that the events cover, or None.

    The times of the first and last events decide, not the number of minutes: 210 minutes with events
    can last only 208 minutes and a bit. The interval ends just after the last event.
    """
    for first, last in _stretches(minutes):
        if last + 1 - first >= INTERVAL_US:
            return last + 1 - INTERVAL_US
    return None


def _select(folder):
    """Choose the interval and its files, reading the files from the latest hour backwards.

    The crawler starts a new file at each hour of event time. So once an hour is read, nothing is
    missing after its start, and only the earliest stretch can still become longer.
    """
    files = _closed_files(folder)
    assert files, f"no closed file in {folder}"
    minutes, scanned, without_time = {}, [], 0
    for hour in sorted({first // job.HOUR_US for _, first, _ in files}, reverse=True):
        for created, first, path in files:
            if first // job.HOUR_US != hour:
                continue
            found, lines = _scan(path)
            without_time += lines
            for minute, (count, low, high) in found.items():
                assert minute // 60 == hour, f"{path} holds events of another hour than its name"
                before = minutes.get(minute, (0, low, high))
                minutes[minute] = (before[0] + count, min(before[1], low), max(before[2], high))
            if found:
                scanned.append((created, first, path, min(low for _, low, _ in found.values()),
                                max(high for _, _, high in found.values())))
        start = _latest_start(minutes)
        if start is not None:
            return {"start": start, "minutes": minutes, "without_time": without_time,
                    "scanned": len(scanned),
                    "files": [(path, low, high) for _, _, path, low, high in sorted(scanned)
                              if high >= start and low < start + INTERVAL_US]}
    longest = max((last + 1 - first for first, last in _stretches(minutes)), default=0)
    raise AssertionError(
        f"no stretch of {CUTS_MIN[-1]} minutes without an empty minute in the {len(files)} closed "
        f"files of {folder}: the longest lasts {longest / MINUTE_US:.1f} minutes")


def _recorded(files, low, high):
    """The lines whose event time is in [low, high), unchanged, repetitions included.

    Files are chosen by the times they hold. After a reconnection the crawler reads a few seconds
    again, so events on both sides of a cut can be in the same file, or in two files.
    """
    for path, first, last in files:
        if last >= low and first < high:
            for line in _lines(path):
                time_us = _time_us(line)
                if time_us is not None and low <= time_us < high:
                    yield line


def _send(servers, lines):
    """Send lines with the producer of the crawler, and wait until Kafka has stored them."""
    producer, sent = EventProducer(servers), Tally()
    for line in lines:
        event = json.loads(line)
        # The event is only used for the key: the line is sent unchanged.
        producer.send(line, event if isinstance(event.get("did"), str) else {"did": ""})
        sent.add(line)
    producer.flush()
    return sent


def _watermarks(servers):
    consumer = Consumer({"bootstrap.servers": servers, "group.id": "b-load-check",
                         "enable.auto.commit": False})
    try:
        topic = consumer.list_topics(job.TOPIC, timeout=20).topics[job.TOPIC]
        assert topic.error is None, topic.error
        assert len(topic.partitions) == PARTITIONS
        return {str(p): consumer.get_watermark_offsets(TopicPartition(job.TOPIC, p), timeout=20)
                for p in topic.partitions}
    finally:
        consumer.close()


def _audit(servers, start, ends):
    """Read again the offsets of each micro-batch, whose exclusive ends are `ends`."""
    audit = Audit(len(ends))
    bounds = {int(p): [end[p] for end in ends] for p in start}
    left = {p for p in bounds if bounds[p][-1] > start[str(p)]}
    consumer = Consumer({"bootstrap.servers": servers, "group.id": "b-load-audit",
                         "enable.auto.commit": False, "queued.max.messages.kbytes": 16_384})
    try:
        consumer.assign([TopicPartition(job.TOPIC, p, start[str(p)]) for p in left])
        answered = time.monotonic()
        while left:
            messages = consumer.consume(10_000, timeout=2)  # waits for all 10,000, or 2 seconds
            if messages:
                answered = time.monotonic()
            assert time.monotonic() - answered < 60, f"no answer from Kafka, partitions left: {left}"
            for message in messages:
                assert message.error() is None, message.error()
                partition, offset = message.partition(), message.offset()
                if offset < bounds[partition][-1]:
                    batch = bisect_right(bounds[partition], offset)
                    audit.add(batch, message.value())
                    audit.tallies[batch].add(message.value() or b"")
                if offset >= bounds[partition][-1] - 1 and partition in left:
                    left.discard(partition)
                    consumer.pause([TopicPartition(job.TOPIC, partition)])
    finally:
        consumer.close()
    return audit


# --- The job and the machine -----------------------------------------------------------------------

def _processes(group):
    """Names of the processes of the group, by ID, without zombies."""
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


def _stop(process):
    """Stop what is left of the process and its JVM."""
    for number in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, number)
        except ProcessLookupError:
            pass
        process.wait(60)
        deadline = time.time() + 60
        while _processes(process.pid) and time.time() < deadline:
            time.sleep(0.5)
        if not _processes(process.pid):
            return
    raise AssertionError("the speed job is still running")


def _java_peak_mb(group):
    for process, name in _processes(group).items():
        if name == "java":
            match = re.search(r"VmHWM:\s+(\d+) kB", _read(f"/proc/{process}/status") or "")
            return round(int(match[1]) / 1024) if match else None
    return None


def _read(path):
    """A file of the system, or None if this kernel does not have it."""
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def _usage():
    """CPU seconds and memory of the container: the job and this test, not Kafka."""
    cpu = re.search(r"usage_usec (\d+)", _read("/sys/fs/cgroup/cpu.stat") or "")
    anon = re.search(r"^anon (\d+)", _read("/sys/fs/cgroup/memory.stat") or "", re.MULTILINE)
    return {"at": time.time(), "cpu_s": int(cpu[1]) / 1e6 if cpu else None,
            "anon_mb": round(int(anon[1]) / 1e6) if anon else None}


def _hardware(folder):
    model = re.search(r"model name\s*:\s*(.+)", _read("/proc/cpuinfo") or "")
    memory = re.search(r"MemTotal:\s+(\d+) kB", _read("/proc/meminfo") or "")
    return {"cpu": model[1] if model else platform.machine(), "host_cpus": os.cpu_count(),
            "cgroup_cpu_max": _read("/sys/fs/cgroup/cpu.max"),
            "cgroup_memory_max": _read("/sys/fs/cgroup/memory.max"),
            "host_memory_gb": round(int(memory[1]) / 1e6, 1) if memory else None,
            "kernel": platform.release(), "free_disk_gb": round(shutil.disk_usage(folder).free / 1e9),
            "PYSPARK_SUBMIT_ARGS": os.environ.get("PYSPARK_SUBMIT_ARGS")}


def _spans(checkpoint):
    """Start and end of each finished micro-batch, in seconds, as Spark recorded them."""
    spans = []
    while (commit := checkpoint / "commits" / str(len(spans))).exists():
        metadata = (checkpoint / "offsets" / str(len(spans))).read_text().split("\n")[1]
        spans.append((json.loads(metadata)["batchTimestampMs"] / 1000, commit.stat().st_mtime))
    return spans


def _versions(lake):
    """Number of commits of live_posts, counted in its Delta log."""
    return len(list((lake / TABLE / "_delta_log").glob("?" * 20 + ".json")))


def _json_lines(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.startswith("{")]


def _utc(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="milliseconds")


def _run_job(servers, folder, number, deadline):
    """Run the command line once, until it ends by itself. Return what was seen meanwhile."""
    lake, checkpoint = folder / "lake", folder / "checkpoint"
    output, errors = folder / f"stdout-{number}", folder / f"stderr-{number}"
    env = {name: value for name, value in os.environ.items()
           if name not in ("PYSPARK_GATEWAY_PORT", "PYSPARK_GATEWAY_SECRET")}
    env.update(KAFKA_BOOTSTRAP_SERVERS=servers, TMPDIR=str(folder / "tmp"),
               SPARK_LOCAL_DIRS=str(folder / "spark"))
    command = [sys.executable, "-m", "speed.live_posts_job", "--lake", str(lake),
               "--checkpoint", str(checkpoint), "--available-now"]
    before = len(_spans(checkpoint)), _versions(lake)
    samples, peak = [_usage()], None
    launched = time.time()
    with output.open("w") as out, errors.open("w") as err:
        process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=out, stderr=err,
                                   start_new_session=True)
    try:
        while True:
            try:
                status = process.wait(1)
                break
            except subprocess.TimeoutExpired:
                samples.append(_usage())
                peak = _java_peak_mb(process.pid) or peak
            assert time.time() < deadline, (
                f"run {number} is not over in time\n{errors.read_text(errors='replace')[-3000:]}")
        exited = time.time()
        samples.append(_usage())
    finally:
        _stop(process)
    result = {"command": " ".join(command), "exit_status": status, "launched": launched,
              "exited": exited, "samples": samples, "java_peak_mb": peak,
              "batches": _json_lines(output), "before": before,
              "after": (len(_spans(checkpoint)), _versions(lake))}
    print(f"run {number}:", json.dumps({k: v for k, v in result.items() if k != "samples"}),
          flush=True)
    assert status == 0, errors.read_text(errors="replace")[-6000:]
    return result


# --- The Delta tables ------------------------------------------------------------------------------

COLUMNS = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length", "is_reply",
           "is_quote", "reposts", "text", "reposts_now", "reposts_30m"]
VALID_ROW = """
    created_at BETWEEN snapshot_ts - INTERVAL 3 HOURS AND snapshot_ts
    AND reposts_now BETWEEN 1 AND 9 AND reposts_now = size(reposts)
    AND size(array_distinct(transform(reposts, r -> r.did))) = reposts_now
    AND NOT exists(reposts, r -> r.did = author_did OR r.ts < created_at OR r.ts > snapshot_ts)
    AND transform(reposts, r -> r.ts) = sort_array(transform(reposts, r -> r.ts))
    AND reposts_30m = size(filter(reposts, r -> r.ts > snapshot_ts - INTERVAL 30 MINUTES))"""

# The expected rows of live_posts, computed from the stored events without speed/post_state.py. Only
# for the posts with a single create and no edit or delete, which are nearly all of them.
COMPARISON = """
WITH clock AS (SELECT max(event_ts) AS latest FROM stored),
simple AS (
    SELECT post_uri, min(event_ts) AS created_at, max(size(labels)) > 0 AS labelled
    FROM stored WHERE event_type = 'post' GROUP BY post_uri
    HAVING count_if(operation <> 'create') = 0 AND count(DISTINCT event_ts) = 1),
firsts AS (
    SELECT r.post_uri, r.did, min(r.event_ts) AS ts
    FROM stored r JOIN simple p ON r.post_uri = p.post_uri
    WHERE r.event_type = 'repost' AND r.operation = 'create' AND r.did <> r.author_did
        AND r.event_ts >= p.created_at
    GROUP BY r.post_uri, r.did),
counted AS (
    SELECT f.post_uri, count(*) AS total,
        count_if(f.ts > c.latest - INTERVAL 30 MINUTES) AS total_30m
    FROM firsts f CROSS JOIN clock c GROUP BY f.post_uri),
wanted AS (
    SELECT p.post_uri, p.created_at, n.total, n.total_30m,
        p.created_at >= c.latest - INTERVAL 3 HOURS AS is_recent
    FROM simple p JOIN counted n ON p.post_uri = n.post_uri CROSS JOIN clock c
    WHERE NOT p.labelled AND n.total BETWEEN 1 AND 9),
listed AS (SELECT s.* FROM published s LEFT SEMI JOIN simple p ON s.post_uri = p.post_uri)
SELECT count_if(w.is_recent) AS expected, count(o.post_uri) AS observed,
    count_if(w.is_recent AND o.created_at = w.created_at AND o.reposts_now = w.total
             AND o.reposts_30m = w.total_30m) AS equal_rows,
    count_if(NOT w.is_recent) AS too_old, count_if(NOT w.is_recent AND o.post_uri IS NOT NULL)
        AS too_old_but_listed
FROM wanted w FULL OUTER JOIN listed o ON w.post_uri = o.post_uri"""


def _load(spark, path, version=None):
    reader = spark.read.format("delta")
    return (reader if version is None else reader.option("versionAsOf", version)).load(str(path))


def _file_bytes(frame):
    return sum(Path(unquote(urlparse(name).path)).stat().st_size for name in frame.inputFiles())


def _history(spark, path):
    return spark.sql(f"DESCRIBE HISTORY delta.`{path}`").selectExpr(
        "version", "operation", "operationMetrics", "userMetadata",
        "unix_millis(timestamp) / 1000D AS at").orderBy("version").collect()


def _measure_version(spark, events, posts):
    """Size and content of live_posts, and of the state it came from."""
    assert posts.columns == COLUMNS
    row = posts.selectExpr("*", f"coalesce({VALID_ROW}, false) AS is_valid").selectExpr(
        "count(*) AS rows", "count(DISTINCT post_uri) AS posts",
        "count(DISTINCT snapshot_ts) AS snapshots", "count_if(NOT is_valid) AS invalid_rows",
        "unix_micros(max(snapshot_ts)) AS snapshot_us",
        "unix_micros(max(snapshot_ts)) - unix_micros(min(created_at)) AS oldest_post_us").first()
    found = row.asDict()
    found["bytes"] = _file_bytes(posts)
    found.update(recent_events_rows=events.count(), recent_events_bytes=_file_bytes(events))

    state = merge_events(None, events.drop(job.HOUR)).persist()
    try:
        limit = f"timestamp_micros({row.snapshot_us}L) - INTERVAL 3 HOURS"
        found.update(state.selectExpr(
            "count(*) AS state_rows",
            f"count_if(event_ts < {limit}) AS state_markers_over_3h").first().asDict())
        found.update(recent_posts(state).selectExpr(
            "count(*) AS recent_posts", "count_if(size(reposts) = 0) AS recent_without_repost",
            "count_if(size(reposts) > 9) AS recent_over_9_reposts").first().asDict())
    finally:
        state.unpersist()

    events.createOrReplaceTempView("stored")
    posts.createOrReplaceTempView("published")
    found["comparison"] = spark.sql(COMPARISON).first().asDict()
    return found


def _expiry(before, after, snapshot_us):
    """What happened to the posts of a snapshot in the next one, whose time is `snapshot_us`."""
    limit = f"timestamp_micros({snapshot_us}L) - INTERVAL 3 HOURS"
    old = before.select("post_uri", "created_at")
    new = after.selectExpr("post_uri AS new_uri")
    return old.join(new, old.post_uri == new.new_uri, "left").selectExpr(
        f"count_if(created_at < {limit}) AS expired",
        f"count_if(created_at < {limit} AND new_uri IS NOT NULL) AS expired_but_listed",
        f"count_if(created_at >= {limit} AND new_uri IS NULL) AS left_for_another_reason",
        "count(new_uri) AS kept").first().asDict()


def _retained(spark, path, frame):
    """Files that the current version uses, and those of replaced versions that wait for VACUUM."""
    files = [p for p in path.rglob("*") if p.is_file()]
    data = sum(p.stat().st_size for p in files
               if p.suffix == ".parquet" and "_delta_log" not in p.parts)
    current = _file_bytes(frame)
    properties = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
    return {"rows": frame.count(), "current_bytes": current, "obsolete_bytes": data - current,
            "log_bytes": sum(p.stat().st_size for p in files if "_delta_log" in p.parts),
            "properties": properties}


def _measure_tables(spark, lake):
    spark.conf.set("spark.sql.shuffle.partitions", 16)  # only for the audit: the job has stopped
    events_path, posts_path = lake / job.EVENTS, lake / TABLE
    events_history, posts_history = _history(spark, events_path), _history(spark, posts_path)
    appends = {int(json.loads(row.userMetadata)["txnVersion"]): row for row in events_history
               if row.operation == "WRITE" and row.userMetadata}

    versions = {}
    for number in range(RUNS):
        versions[number] = _measure_version(
            spark, _load(spark, events_path, appends[number].version),
            _load(spark, posts_path, number))
        print("live_posts version", number, json.dumps(versions[number]), flush=True)
    expiry = {f"{number}-{number + 1}": _expiry(
        _load(spark, posts_path, number), _load(spark, posts_path, number + 1),
        versions[number + 1]["snapshot_us"]) for number in range(RUNS - 1)}

    events = _load(spark, events_path)
    stored = _retained(spark, events_path, events)
    stored["exact_duplicate_rows"] = stored["rows"] - events.distinct().count()
    limits = events.selectExpr(
        f"min({job.HOUR}) AS oldest_hour",
        f"unix_micros(max(event_ts) - INTERVAL 6 HOURS) div {job.HOUR_US} AS keep_from_hour",
        "(unix_micros(max(event_ts)) - unix_micros(min(event_ts))) / 3.6e9D AS hours").first()
    stored.update(limits.asDict(), prunings=sum(r.operation == "DELETE" for r in events_history))
    return {
        "appends": {n: {"at": row.at, "rows": int(row.operationMetrics["numOutputRows"]),
                        "bytes": int(row.operationMetrics["numOutputBytes"])}
                    for n, row in appends.items()},
        "publications": [(row.version, row.operation, row.at) for row in posts_history],
        "versions": versions, "expiry": expiry, "recent_events": stored,
        "live_posts": _retained(spark, posts_path, _load(spark, posts_path)),
        "timezone": spark.conf.get("spark.sql.session.timeZone")}


# --- The run ---------------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def run(tmp_path_factory):
    """Run the whole scenario. The tests below only look at what it recorded."""
    servers, source = os.environ["KAFKA_BOOTSTRAP_SERVERS"], Path(os.environ["BSKY_LIVE"])
    folder = tmp_path_factory.mktemp("b-load")
    began = time.time()
    marks = _watermarks(servers)
    assert all(low == high for low, high in marks.values()), \
        f"{job.TOPIC} is not empty, refusing to write to it: {marks}"
    start = {partition: high for partition, (_, high) in marks.items()}

    selection = _select(source)  # fails here, before anything is sent, if there is no such stretch
    cuts = [selection["start"] + minute * MINUTE_US for minute in CUTS_MIN]
    seconds = {"select": round(time.time() - began, 1), "send": 0.0}
    print("selected:", _utc(cuts[0] / 1e6), "to", _utc(cuts[-1] / 1e6), "from",
          len(selection["files"]), "files", flush=True)

    for name in ("tmp", "spark"):
        (folder / name).mkdir()
    assert not (folder / "lake").exists() and not (folder / "checkpoint").exists()
    runs = []
    for number, (low, high) in enumerate(pairwise(cuts)):
        sending = time.time()
        sent = _send(servers, _recorded(selection["files"], low, high))
        seconds["send"] = round(seconds["send"] + time.time() - sending, 1)
        ends = {partition: end for partition, (_, end) in _watermarks(servers).items()}
        runs.append({**_run_job(servers, folder, number, began + JOBS_DEADLINE_S),
                     "sent": sent, "end_offsets": ends})
        assert runs[-1]["after"] == (number + 1, number + 1), \
            f"run {number} must add one micro-batch and one version: {runs[-1]['before']} before, " \
            f"{runs[-1]['after']} after"

    auditing = time.time()
    audit = _audit(servers, start, [one["end_offsets"] for one in runs])
    seconds["audit_kafka"] = round(time.time() - auditing, 1)
    print("audit:", json.dumps(audit.counts), flush=True)

    measuring = time.time()
    spark = job.create_session(str(folder / "warehouse"))
    try:
        tables = _measure_tables(spark, folder / "lake")
    finally:
        spark.stop()
    seconds.update(audit_delta=round(time.time() - measuring, 1), total=round(time.time() - began, 1))
    return {"start": start, "selection": selection, "cuts": cuts, "runs": runs,
            "spans": _spans(folder / "checkpoint"), "audit": audit, "tables": tables,
            "hardware": _hardware(folder), "seconds": seconds}


# --- The report ------------------------------------------------------------------------------------

PHASES = ("read_and_append_s", "rebuild_and_publish_s", "prune_and_commit_s")
KINDS = {  # categories of the audit, and share of a day in PLAN.md section 3
    "posts": (("accepted_post", "invalid_post"), "11%"),
    "reposts": (("accepted_repost", "invalid_repost", "irrelevant_repost"), "9%"),
    "likes": (("irrelevant_like",), "65%"),
    "follows": (("irrelevant_follow",), "8%"),
    "account events": (("irrelevant_account",), "7%"),
}


def _cpu_share(samples, start, end):
    """CPUs used on average between two times, by the job and this test."""
    inside = [s for s in samples if start - 1 <= s["at"] <= end + 1 and s["cpu_s"] is not None]
    if len(inside) < 2:
        return None
    return round((inside[-1]["cpu_s"] - inside[0]["cpu_s"]) / (inside[-1]["at"] - inside[0]["at"]), 2)


def _whole_minutes(cuts):
    """The UTC minutes that are completely inside the interval."""
    return range(-(-cuts[0] // MINUTE_US), cuts[-1] // MINUTE_US)


def _describe_batches(run):
    """One line per run. Nothing here compares two runs in computer time: see EARLIER_LIVE_RUNS."""
    audit, tables = run["audit"], run["tables"]
    duplicates, accepted_duplicates = audit.duplicates()
    rows = []
    for number, (one, (start, end)) in enumerate(zip(run["runs"], run["spans"])):
        appended, published = tables["appends"][number]["at"], tables["publications"][number][2]
        low, high = run["cuts"][number:number + 2]
        event_s, received = (high - low) / 1e6, audit.total(number)
        rows.append({
            "batch": number, "exit_status": one["exit_status"],
            "events_from": _utc(low / 1e6), "events_to": _utc(high / 1e6), "event_time_s": event_s,
            "input_per_event_s": round(received / event_s, 1),
            "posts_and_reposts_per_event_s": round(audit.posts_and_reposts(number) / event_s, 1),
            "spark_start_s": round(start - one["launched"], 1),
            "duration_s": round(end - start, 1),
            "read_and_append_s": round(appended - start, 1),
            "rebuild_and_publish_s": round(published - appended, 1),
            "prune_and_commit_s": round(end - published, 1),
            "spark_stop_s": round(one["exited"] - end, 1),
            "processed_per_s": round(received / (end - start)),
            "cpus_used": _cpu_share(one["samples"], start, end),
            "java_peak_mb": one["java_peak_mb"],
            "received": received, "accepted": audit.total(number, "accepted"),
            "irrelevant": audit.total(number, "irrelevant"),
            "invalid": audit.total(number, "invalid"), "malformed": audit.total(number, "malformed"),
            "duplicates": duplicates[number], "accepted_duplicates": accepted_duplicates[number],
        })
    return rows


def _compare_with_plan(run, batches):
    audit, versions = run["audit"], list(run["tables"]["versions"].values())
    counts = sum(audit.counts, Counter())
    received = sum(row["received"] for row in batches)
    per_minute = [audit.minutes[minute] / 60 for minute in _whole_minutes(run["cuts"])]

    def span(values):
        return f"{min(values):,} to {max(values):,}"

    def total(name):
        return f"{sum(row[name] for row in batches):,} of {received:,}"

    size = sum(v["bytes"] for v in versions) / len(versions)
    return [
        ("raw events per second of event time", span([r["input_per_event_s"] for r in batches]),
         "about 350"),
        ("the same, minute by minute", f"{min(per_minute):.0f} to {max(per_minute):.0f}",
         "250 to 500"),
        ("posts and reposts per second of event time",
         span([r["posts_and_reposts_per_event_s"] for r in batches]), "about 70"),
        ("average message, bytes", round(sum(one["sent"].bytes for one in run["runs"]) / received),
         "550"),
        *((f"share of {kind}",
           f"{sum(n for name, n in counts.items() if name.startswith(prefixes)) / received:.1%}", plan)
          for kind, (prefixes, plan) in KINDS.items()),
        ("duplicates", total("duplicates"), "some events may arrive twice, no number given"),
        ("invalid posts and reposts", total("invalid"), "no number given"),
        ("malformed messages", total("malformed"), "no number given"),
        ("posts of the last 3 hours", span([v["recent_posts"] for v in versions]),
         "290,000 to 440,000"),
        ("rows of live_posts", span([v["rows"] for v in versions]), "13,000 to 28,000"),
        ("MB of live_posts", span([round(v["bytes"] / 1e6, 2) for v in versions]), "about 3"),
        (f"GB per day of replaced snapshots, if {SNAPSHOTS_PER_DAY} per day",
         round(size * SNAPSHOTS_PER_DAY / 1e9, 2), "about 1"),
        ("seconds between snapshots", NOT_MEASURED, "300"),
    ]


def _bottlenecks(batches):
    """Where the time goes: the large first batch apart, then the mean of the 5-minute steps."""
    def mean(rows):
        phases = {name: round(sum(row[name] for row in rows) / len(rows), 1) for name in PHASES}
        others = {name: round(sum(row[name] for row in rows) / len(rows), 1)
                  for name in ("spark_start_s", "duration_s", "spark_stop_s")}
        return {**others, **phases, "slowest_phase": max(phases, key=phases.get)}
    return {"first_batch": mean(batches[:1]), "mean_of_steps": mean(batches[1:])}


@pytest.fixture(scope="module")
def report(run):
    batches, audit = _describe_batches(run), run["audit"]
    minutes = [audit.minutes[minute] for minute in _whole_minutes(run["cuts"])]
    times = np.sort(np.concatenate([np.array(batch) for batch in audit.event_us]))
    anon = [s["anon_mb"] for one in run["runs"] for s in one["samples"] if s["anon_mb"] is not None]
    return {
        "input": "Jetstream events recorded by the crawler, replayed",
        "snapshot_frequency": EARLIER_LIVE_RUNS, "limits": LIMITS,
        "command": run["runs"][0]["command"],
        "exit_statuses": [one["exit_status"] for one in run["runs"]],
        "seconds": run["seconds"], "hardware": run["hardware"],
        "interval": {"from": _utc(run["cuts"][0] / 1e6), "to": _utc(run["cuts"][-1] / 1e6),
                     "files_used": len(run["selection"]["files"]),
                     "files_read": run["selection"]["scanned"],
                     "lines_without_time_not_sent": run["selection"]["without_time"],
                     "whole_minutes": len(minutes), "empty_minutes": minutes.count(0),
                     "longest_silence_s": round(float(np.diff(times).max()) / 1e6, 1)},
        "sent": [asdict(one["sent"]) for one in run["runs"]],
        "batches": batches, "categories": dict(sorted(sum(audit.counts, Counter()).items())),
        "duplicate_identity": "commits: did, rev, collection, rkey. Others: did, kind, seq. "
                              "Compared by 64-bit hash",
        "expected_hash_collisions": len(audit.hashes) ** 2 / 2 ** 65,
        "versions": run["tables"]["versions"], "expiry": run["tables"]["expiry"],
        "recent_events": run["tables"]["recent_events"], "live_posts": run["tables"]["live_posts"],
        "container_anon_peak_mb": max(anon, default=None), "bottlenecks": _bottlenecks(batches),
        "plan": [dict(zip(("quantity", "observed", "plan"), line))
                 for line in _compare_with_plan(run, batches)],
    }


# --- Tests of the measuring tools, without services --------------------------------------------------

ZERO_US = 1798401600000000  # 2026-12-27T20:00:00Z
STEP_US = 20_000_000


def _event(time_us, rkey="p"):
    return json.dumps({"did": "did:plc:a", "time_us": time_us, "kind": "commit", "commit": {
        "collection": "app.bsky.feed.post", "operation": "create", "rkey": rkey, "rev": rkey,
        "record": {}}}, separators=(",", ":")).encode()


def _times(first, last):
    """An event every 20 seconds, and one at `last`."""
    return [*range(first, last, STEP_US), last]


def _record(folder, times, created=1, suffix=""):
    """Write events as the crawler does: a new file when the hour changes."""
    hours = {}
    for time_us in times:
        hours.setdefault(time_us // job.HOUR_US, []).append(time_us)
    for its_times in hours.values():
        path = folder / f"{its_times[0]}-{created}.jsonl.gz{suffix}"
        with gzip.open(path, "wb") as file:
            file.writelines(_event(time_us) + b"\n" for time_us in its_times)


def test_the_audit_classifies_known_events():
    """The fixture holds 17 posts and reposts, one of them twice, and 5 events that B does not use."""
    lines = (ROOT / "tests/fixtures/module_b/raw_events.tsv").read_text(encoding="utf-8").splitlines()
    bad = {"did": "did:plc:a", "time_us": ZERO_US, "kind": "commit"}
    audit = Audit(2)
    for line in lines:
        audit.add(0, line.split("\t")[1].encode())
    for value in (
        None, b"not json", b"[]", b'{"did": "did:plc:a"}',
        json.dumps({**bad, "commit": {"collection": "app.bsky.feed.post", "operation": "create",
                                      "rkey": "p", "rev": "1"}}),
        json.dumps({**bad, "commit": {"collection": "app.bsky.feed.repost", "operation": "create",
                                      "rkey": "r", "rev": "2",
                                      "record": {"subject": {"uri": "at://did:plc:b/other/p"}}}}),
    ):
        audit.add(1, value)
    audit.add(1, lines[0].split("\t")[1].encode())
    assert audit.counts == [
        {"accepted_post_create": 6, "accepted_post_delete": 1, "accepted_repost_create": 10,
         "irrelevant_like": 1, "irrelevant_follow": 1, "irrelevant_account": 2,
         "irrelevant_repost_delete": 1},
        {"malformed": 4, "invalid_post": 1, "invalid_repost": 1, "accepted_post_create": 1}]
    assert audit.duplicates() == [[1, 1], [1, 1]]


@pytest.mark.parametrize("line, expected", [
    (_event(ZERO_US), ZERO_US),
    (b'{"kind": "commit", "time_us": 7, "did": "did:plc:a"}', 7),  # another order, with spaces
    (b'{"did":"did:plc:a","commit":{"record":{"time_us":5}},"time_us":7}', 7),  # not the nested one
    (b'{"did":"did:plc:a","time_us":7.5}', None),
    (b'{"did":"did:plc:a","time_us":"7"}', None),
    (b'{"did":"did:plc:a"}', None),
    (b"[7]", None),
    (b"", None),
])
def test_the_time_of_a_line_is_that_of_the_event(line, expected):
    assert _time_us(line) == expected


@pytest.mark.parametrize("missing_us, found", [(0, True), (1, False), (30_000_000, False)])
def test_the_first_and_last_events_must_cover_the_interval(tmp_path, missing_us, found):
    """In all three cases, at least 210 different minutes have an event."""
    first = ZERO_US + 40_000_000
    times = _times(first, first + INTERVAL_US - 1 - missing_us)
    assert len({time_us // MINUTE_US for time_us in times}) >= CUTS_MIN[-1]
    _record(tmp_path, times)
    if found:
        assert _select(tmp_path)["start"] == first  # no spare minute is needed on either side
    else:
        with pytest.raises(AssertionError, match="no stretch of 210 minutes"):
            _select(tmp_path)


def test_the_latest_stretch_without_an_empty_minute_is_used(tmp_path):
    early_end = ZERO_US + INTERVAL_US + 7 * MINUTE_US
    late_start = early_end + 2 * MINUTE_US
    late_end = late_start + INTERVAL_US + 3 * MINUTE_US
    _record(tmp_path, _times(ZERO_US, early_end), created=1)
    _record(tmp_path, _times(late_start, late_end - 10 * MINUTE_US), created=2)
    # The latest stretch is too short, so the one before the empty minute is used.
    assert _select(tmp_path)["start"] == early_end + 1 - INTERVAL_US
    # An unfinished file does not make it longer, a closed one does.
    rest = _times(late_end - 10 * MINUTE_US, late_end)
    _record(tmp_path, rest, created=3, suffix=".part")
    assert _select(tmp_path)["start"] == early_end + 1 - INTERVAL_US
    _record(tmp_path, rest, created=3)
    selection = _select(tmp_path)
    assert selection["start"] == late_end + 1 - INTERVAL_US
    assert all(path.suffix == ".gz" and high >= selection["start"]
               for path, _, high in selection["files"])


def test_without_closed_files_nothing_is_selected(tmp_path):
    _record(tmp_path, _times(ZERO_US, ZERO_US + INTERVAL_US), suffix=".part")
    with pytest.raises(AssertionError, match="no closed file"):
        _select(tmp_path)


def test_each_recorded_line_is_in_one_step(tmp_path):
    """Also next to the cuts, and when a reconnection repeats events from before a cut."""
    _record(tmp_path, _times(ZERO_US, ZERO_US + INTERVAL_US - 1), created=1)
    cuts = [ZERO_US + minute * MINUTE_US for minute in CUTS_MIN]
    near = [cut + shift for cut in cuts[1:-1] for shift in (1, 0, -1, -1)]
    for created, time_us in enumerate(near, 2):
        _record(tmp_path, [time_us], created=created)
    # One file that goes back in time across a cut, as after a reconnection.
    _record(tmp_path, [cuts[2] + 3, cuts[2] - 3, cuts[2] + 3], created=99)

    selection = _select(tmp_path)
    assert selection["start"] == ZERO_US
    steps = [list(_recorded(selection["files"], low, high)) for low, high in pairwise(cuts)]
    for lines, (low, high) in zip(steps, pairwise(cuts)):
        assert all(low <= json.loads(line)["time_us"] < high for line in lines)
    written = [line for _, _, path in _closed_files(tmp_path) for line in _lines(path)]
    assert Counter(line for lines in steps for line in lines) == Counter(written)
    assert Counter(steps[1])[_event(cuts[2] - 1)] == 2  # repetitions stay
    assert Counter(steps[2])[_event(cuts[2])] == 2


def _invented_run():
    """Five runs that start every 1,234.5 s: 12 s for Spark, 24 s for the batch, 3 s to stop."""
    cuts = [ZERO_US + minute * MINUTE_US for minute in CUTS_MIN]
    audit, runs, spans, appends, publications = Audit(RUNS), [], [], {}, []
    for number in range(RUNS):
        launched = ZERO_US / 1e6 + number * 1234.5
        start = launched + 12
        audit.add(number, _event(cuts[number], f"p{number}"))
        runs.append({"launched": launched, "exited": start + 27, "exit_status": 0, "samples": [],
                     "java_peak_mb": None, "sent": Tally(1, 550, 0)})
        spans.append((start, start + 24))
        appends[number] = {"at": start + 5}
        publications.append((number, "WRITE", start + 20))
    size = {"recent_posts": 1, "rows": 1, "bytes": 1}
    return {"audit": audit, "cuts": cuts, "runs": runs, "spans": spans, "tables": {
        "appends": appends, "publications": publications,
        "versions": dict.fromkeys(range(RUNS), size)}}


def test_processing_time_does_not_include_the_start_of_spark():
    batches = _describe_batches(_invented_run())
    for row in batches:
        assert (row["spark_start_s"], row["duration_s"], row["spark_stop_s"]) == (12, 24, 3)
        assert [row[name] for name in PHASES] == [5, 15, 4]
    assert [row["event_time_s"] for row in batches] == [11_400, 300, 300, 300, 300]
    assert batches[1]["input_per_event_s"] == round(1 / 300, 1)
    assert _bottlenecks(batches)["mean_of_steps"]["slowest_phase"] == "rebuild_and_publish_s"


def test_the_time_between_replayed_snapshots_is_not_reported_as_the_cadence():
    """B014-001: the runs of a replay follow each other as fast as they can, without a trigger."""
    run = _invented_run()
    batches = _describe_batches(run)
    plan = _compare_with_plan(run, batches)
    assert [line for line in plan if "between" in line[0]] == [
        ("seconds between snapshots", "not measured by this run", "300")]
    names = " ".join([*batches[0], *_bottlenecks(batches)["mean_of_steps"]])
    assert not re.search("interval|trigger|cadence|publication|delay", names)
    text = json.dumps([batches, plan, _bottlenecks(batches)])
    assert "1234.5" not in text and "1,234.5" not in text


# --- Tests of the run ------------------------------------------------------------------------------

def test_report(report, capsys):
    """The evidence. It is printed whatever the options of pytest."""
    with capsys.disabled():
        print("\nB-014 report:", json.dumps(report, indent=1, ensure_ascii=False))
    for line in report["plan"]:
        assert line["observed"] not in (None, ""), line


def test_the_report_cites_the_cadence_and_does_not_claim_it(report):
    """B014-001, on the real report."""
    cited = report["snapshot_frequency"]
    assert cited["status"] == "not measured by this run"
    assert cited["run"] == "B-014-e7e6824cf0ce" and len(cited["logs"]) == 2
    assert cited["seconds_between_snapshots"] == "297 to 303"
    assert "A replay does not prove the 5-minute cadence or the live delay." in report["limits"]
    [line] = [line for line in report["plan"] if line["quantity"] == "seconds between snapshots"]
    assert line["observed"] == "not measured by this run"


def test_each_run_adds_one_micro_batch_and_one_version(run):
    assert len(run["runs"]) == len(run["spans"]) == RUNS == 5
    for number, one in enumerate(run["runs"]):
        assert one["command"] == run["runs"][0]["command"]  # same checkpoint and lake
        assert one["command"].endswith("--available-now")
        assert one["exit_status"] == 0
        assert (one["before"], one["after"]) == ((number, number), (number + 1, number + 1))
        assert [batch["batch_id"] for batch in one["batches"]] == [number]
    assert [(version, operation) for version, operation, _ in run["tables"]["publications"]] == [
        (number, "WRITE") for number in range(RUNS)]
    assert sorted(run["tables"]["appends"]) == list(range(RUNS))


def test_each_batch_is_timed_inside_its_own_run(run):
    """One second of tolerance, because files and processes do not use the same clock reading."""
    for number, (one, (start, end)) in enumerate(zip(run["runs"], run["spans"])):
        appended = run["tables"]["appends"][number]["at"]
        published = run["tables"]["publications"][number][2]
        moments = [one["launched"], start, appended, published, end, one["exited"]]
        assert all(before <= after + 1 for before, after in pairwise(moments)), moments
        assert end > start


def test_the_recorded_events_reach_kafka_unchanged(run):
    """Same number, bytes and checksum, each event in the step of its time, and no event left out."""
    audit = run["audit"]
    for number, one in enumerate(run["runs"]):
        assert one["sent"] == audit.tallies[number]
        low, high = run["cuts"][number:number + 2]
        assert low <= min(audit.event_us[number]) and max(audit.event_us[number]) < high
    missing = [run["selection"]["minutes"][minute][0] - audit.minutes[minute]
               for minute in _whole_minutes(run["cuts"])]
    # Kafka may only miss, in the count by minute, events that have a time but no valid account.
    assert min(missing) >= 0
    assert sum(missing) <= sum(audit.total(number, "malformed") for number in range(RUNS))


def test_the_events_cover_three_hours_before_each_snapshot(run, report):
    """Otherwise the state would be smaller than in normal use."""
    assert run["cuts"][-1] - run["cuts"][0] == INTERVAL_US
    assert report["interval"]["whole_minutes"] >= CUTS_MIN[-1] - 1  # the interval can start mid-minute
    assert report["interval"]["empty_minutes"] == 0
    for version in run["tables"]["versions"].values():
        assert run["cuts"][0] <= version["snapshot_us"] - RECENT_US


def test_every_kafka_offset_is_counted_once(run):
    """Sent, stored, received and accepted events, by the sender, the broker, the job and the audit."""
    previous = run["start"]
    for number, one in enumerate(run["runs"]):
        [batch] = one["batches"]
        # Spark may give no start for the first batch of a checkpoint.
        assert batch["start_offsets"] in ([previous, None] if number == 0 else [previous])
        assert batch["end_offsets"] == one["end_offsets"]
        size = sum(one["end_offsets"].values()) - sum(previous.values())
        accepted = run["audit"].total(number, "accepted")
        assert one["sent"].messages == run["audit"].total(number) == size > 0
        assert (batch["received"], batch["accepted"], batch["filtered"]) == (
            size, accepted, size - accepted)
        assert run["tables"]["appends"][number]["rows"] == accepted > 0
        previous = one["end_offsets"]


def test_each_snapshot_holds_the_right_posts(run):
    assert run["tables"]["timezone"] == "UTC"
    assert list(run["tables"]["versions"]) == list(range(RUNS))
    for number, version in run["tables"]["versions"].items():
        assert version["rows"] == version["posts"] > 0
        assert (version["snapshots"], version["invalid_rows"]) == (1, 0)
        # The clock is the latest accepted event of all batches so far.
        assert version["snapshot_us"] == max(run["audit"].accepted_max_us[:number + 1])
        comparison = version["comparison"]
        assert comparison["expected"] == comparison["observed"] == comparison["equal_rows"]
        assert comparison["expected"] > 0.9 * version["rows"], "the comparison covers too few posts"


def test_posts_expire_after_three_hours_of_event_time(run):
    """Posts with 1 to 9 reposts are listed, then leave the list when they pass the limit."""
    assert len(run["tables"]["expiry"]) == RUNS - 1 == 4
    for pair, moved in run["tables"]["expiry"].items():
        assert moved["expired"] > 0, pair
        assert moved["expired_but_listed"] == 0, pair
        assert moved["kept"] > 0, pair
    for version in run["tables"]["versions"].values():
        # The list reaches back to the limit, and the events of older posts are still stored.
        assert RECENT_US - 2 * MINUTE_US < version["oldest_post_us"] <= RECENT_US
        assert version["comparison"]["too_old"] > 0
        assert version["comparison"]["too_old_but_listed"] == 0


def test_retained_state_is_bounded_and_accounted_for(run):
    """Three different limits: 3 hours of content, 6 hours of markers, then whole hours of files."""
    for version in run["tables"]["versions"].values():
        assert 0 < version["state_markers_over_3h"] < version["state_rows"]
        assert version["state_rows"] <= version["recent_events_rows"]
        assert version["recent_events_bytes"] > 0
        assert version["recent_posts"] == version["rows"] + version["recent_without_repost"] + \
            version["recent_over_9_reposts"]
    stored, posts = run["tables"]["recent_events"], run["tables"]["live_posts"]
    # 3 h 30 min of events: no hour is old enough to be removed.
    assert stored["oldest_hour"] >= stored["keep_from_hour"]
    assert stored["prunings"] == 0
    assert stored["rows"] == sum(run["audit"].total(number, "accepted") for number in range(RUNS))
    # Replaced snapshots stay on disk: nothing runs VACUUM.
    assert posts["obsolete_bytes"] > 0
    for table in (stored, posts):
        assert table["properties"] == {"delta.deletedFileRetentionDuration": "interval 1 days"}
