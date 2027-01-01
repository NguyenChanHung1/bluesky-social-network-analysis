"""Measure the speed job on the real stream: throughput, latency and retained state (PLAN.md section 6).

Run inside the shared Spark image, with confluent_kafka installed, KAFKA_BOOTSTRAP_SERVERS set to a
disposable broker whose bluesky.raw topic is empty, and BSKY_LIVE set to the output folder of a crawler
that is running now. Without them the tests fail instead of being skipped. BSKY_LIVE is only read, and
every table and checkpoint is in a temporary folder.

  replay    the files of the last 3 h 25 are sent to Kafka, to fill the 3 hours that the job keeps
  live      the crawl is followed while it is written, and each event is sent as soon as it is readable
  job       the normal command line, unchanged, with its normal options and its 5-minute trigger
  audit     after the job has stopped, Python reads the same Kafka offsets again and classifies every
            message with its own rules. Spark then measures each version of the Delta tables

The first micro-batch reads the whole replay, and the next one may only catch up. Neither counts as a
live cycle: see _first_live. The run ends after LIVE_CYCLES live cycles. With 3 h 25 of crawl available
it takes 60 to 80 minutes. With less, it waits until the crawl covers 3 hours, or stops at once if that
cannot fit in LIVE_DEADLINE_S.

The volumes of PLAN.md are estimates: they are reported next to the observed values, never asserted.
The computer's clock and Kafka's timestamps only measure delays, never the age of a post.
"""
import gzip
import json
import math
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import zlib
from array import array
from bisect import bisect_right
from collections import Counter
from datetime import datetime, timezone
from hashlib import blake2b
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
TRIGGER_S = 300
ON_TIME_S = 10  # a micro-batch that starts later than this after a trigger is late
RECENT_S = 3 * 3600
WARM_S = RECENT_S + 25 * 60  # event time to replay before the live part
FRESH_S = 600  # crawled files are closed every 5 minutes: older events are not live
LIVE_CYCLES = 6
MIN_CONSECUTIVE = 3
LIVE_DEADLINE_S = 10_000  # leaves over an hour of the 14,400 s for the audit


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


class Audit:
    """Counts, times and duplicates of each micro-batch."""

    def __init__(self, batches):
        self.counts = [Counter() for _ in range(batches)]
        self.event_us = [array("q") for _ in range(batches)]
        self.append_ms = [array("q") for _ in range(batches)]
        self.accepted_max_us = [0] * batches
        self.minutes = Counter()
        self.hashes, self.hash_batch, self.hash_accepted = array("Q"), array("H"), array("B")

    def add(self, batch, value, append_ms):
        category, event = classify(value)
        self.counts[batch][category] += 1
        if event is None:
            return
        time_us, accepted = event["time_us"], category.startswith("accepted")
        if accepted and time_us > self.accepted_max_us[batch]:
            self.accepted_max_us[batch] = time_us
        self.event_us[batch].append(time_us)
        self.append_ms[batch].append(append_ms)
        self.minutes[time_us // 60_000_000] += 1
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


def _spread(values):
    p50, p95, highest = np.percentile(values, [50, 95, 100])
    return {"p50": round(float(p50), 1), "p95": round(float(p95), 1), "max": round(float(highest), 1)}


# --- The real stream -------------------------------------------------------------------------------

class Tail:
    """Read the complete lines of a crawled file, also while the crawler is still writing it.

    README.md says to skip .part files because their end is missing. Here the missing end is read
    later: the position is kept, and stays valid when the crawler renames the file.
    """

    def __init__(self, final):
        self.final, self.part = final, final.with_name(final.name + ".part")
        self.position, self.rest = 0, b""
        self.inflate = zlib.decompressobj(31)  # 31: gzip format

    def lines(self):
        while not self.inflate.eof:
            try:
                with (self.final if self.final.exists() else self.part).open("rb") as file:
                    file.seek(self.position)
                    chunk = file.read(1 << 20)
            except FileNotFoundError:  # renamed just now: read it next time
                return
            if not chunk:
                return
            self.position += len(chunk)
            *lines, self.rest = (self.rest + self.inflate.decompress(chunk)).split(b"\n")
            yield from lines


def _crawled_files(folder):
    """The crawled files, by (time of creation, first time_us): final path, and whether unfinished."""
    found = {}
    for path in folder.rglob("*.jsonl.gz*"):
        name = path.name.removesuffix(".part")
        match = re.fullmatch(r"(\d+)-(\d+)\.jsonl\.gz", name)
        if match:
            key, unfinished = (int(match[2]), int(match[1])), name != path.name
            if not unfinished or key not in found:
                found[key] = (path.with_name(name), unfinished)
    return found


class Feeder(threading.Thread):
    """Send the crawl to Kafka with the producer of the crawler: first the past, then as it grows."""

    def __init__(self, folder, servers):
        super().__init__(daemon=True)
        self.folder, self.producer = folder, EventProducer(servers)
        self.halt, self.error = threading.Event(), None
        self.known, self.reading, self.left_out, self.next_scan = set(), [], set(), 0.0
        self.sent, self.first_us, self.last_us = 0, None, 0
        files = _crawled_files(folder)
        assert files, f"no crawled file in {folder}"
        wanted = int((time.time() - WARM_S) * 1e6)
        # The file before `wanted` holds the events just after it. A file covers at most one hour.
        self.oldest = max((first for _, first in files
                           if wanted - 3_600_000_000 <= first <= wanted), default=wanted)

    def _scan(self):
        if time.monotonic() < self.next_scan:
            return
        self.next_scan = time.monotonic() + 5
        files = _crawled_files(self.folder)
        for key in sorted(files.keys() - self.known):
            final, unfinished = files[key]
            if key[1] < self.oldest:
                continue
            # An unfinished file that is not the newest was left by a crash. The crawler then reads
            # its events again, so they are in the next files.
            if unfinished and key != max(files):
                self.left_out.add(final.name)
                continue
            self.known.add(key)
            self.reading.append(Tail(final))

    def _send(self, line):
        try:
            event = json.loads(line)
        except ValueError:
            event = None
        if not isinstance(event, dict) or not isinstance(event.get("did"), str):
            event = {"did": ""}  # only used for the key: the line is sent unchanged
        self.producer.send(line, event)
        self.sent += 1
        time_us = event.get("time_us")
        if isinstance(time_us, int):
            self.first_us = min(self.first_us or time_us, time_us)
            self.last_us = max(self.last_us, time_us)

    def step(self):
        """Send all that can be read now. Return the number of events."""
        before = self.sent
        self._scan()
        for tail in self.reading:
            for line in tail.lines():
                self._send(line)
        self.reading = [tail for tail in self.reading if not tail.inflate.eof]
        return self.sent - before

    def replay(self):
        """Send the past, until only what arrives in a few seconds is left."""
        while self.step() > 5_000:
            self.next_scan = 0.0
        self.producer.flush()

    def run(self):
        try:
            while not self.halt.wait(1):
                self.step()
                self.producer.producer.poll(0)
            self.producer.flush()
        except Exception as error:  # reported by the main thread
            self.error = error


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
                    audit.add(bisect_right(bounds[partition], offset), message.value(),
                              message.timestamp()[1])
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
    for number in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, number)
        except ProcessLookupError:
            pass
        status = process.wait(60)
        deadline = time.time() + 60
        while _processes(process.pid) and time.time() < deadline:
            time.sleep(0.5)
        if not _processes(process.pid):
            return status
    raise AssertionError("the speed job is still running")


def _java_peak_mb(group):
    for process, name in _processes(group).items():
        if name == "java":
            match = re.search(r"VmHWM:\s+(\d+) kB", Path(f"/proc/{process}/status").read_text())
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


def _first_live(spans):
    """The first batch that starts at a trigger, with nothing left from before the previous one.

    That needs a previous batch which began at most one interval earlier and was over in time.
    """
    for number in range(1, len(spans)):
        (previous, over), (start, _) = spans[number - 1:number + 1]
        if start % TRIGGER_S < ON_TIME_S and over <= start and start - previous < TRIGGER_S + ON_TIME_S:
            return number
    return len(spans)


def _live_cycles(spans, first_us):
    """All batches from the first live one whose last 3 hours are covered by the crawl."""
    return [number for number in range(_first_live(spans), len(spans))
            if spans[number][0] - FRESH_S - RECENT_S >= first_us / 1e6]


def _consecutive(spans, live):
    """The longest series of live cycles that follow each other after 5 minutes."""
    best = length = min(1, len(live))
    for before, after in zip(live, live[1:]):
        length = length + 1 if abs(spans[after][0] - spans[before][0] - TRIGGER_S) < ON_TIME_S else 1
        best = max(best, length)
    return best


def _json_lines(path):
    """Complete lines only: the last one may still be being written."""
    lines = path.read_text(encoding="utf-8").split("\n")[:-1]
    return [json.loads(line) for line in lines if line.startswith("{")]


def _utc(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="milliseconds")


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


def _measure_tables(spark, lake, live):
    spark.conf.set("spark.sql.shuffle.partitions", 16)  # only for the audit: the job has stopped
    events_path, posts_path = lake / job.EVENTS, lake / TABLE
    events_history, posts_history = _history(spark, events_path), _history(spark, posts_path)
    appends = {int(json.loads(row.userMetadata)["txnVersion"]): row for row in events_history
               if row.operation == "WRITE" and row.userMetadata}

    versions = {}
    for number in live:
        versions[number] = _measure_version(
            spark, _load(spark, events_path, appends[number].version),
            _load(spark, posts_path, number))
        print("live_posts version", number, json.dumps(versions[number]), flush=True)
    expiry = {f"{number}-{number + 1}": _expiry(
        _load(spark, posts_path, number), _load(spark, posts_path, number + 1),
        versions[number + 1]["snapshot_us"]) for number in live[:-1]}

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

def _run_job(servers, folder, feeder, began):
    """Run the command line until there are enough live cycles. Return what was seen meanwhile."""
    checkpoint, output, errors = folder / "checkpoint", folder / "stdout", folder / "stderr"
    for name in ("tmp", "spark"):
        (folder / name).mkdir()
    env = {name: value for name, value in os.environ.items()
           if name not in ("PYSPARK_GATEWAY_PORT", "PYSPARK_GATEWAY_SECRET")}
    env.update(KAFKA_BOOTSTRAP_SERVERS=servers, TMPDIR=str(folder / "tmp"),
               SPARK_LOCAL_DIRS=str(folder / "spark"))
    command = [sys.executable, "-m", "speed.live_posts_job", "--lake", str(folder / "lake"),
               "--checkpoint", str(checkpoint)]
    print("command:", " ".join(command), flush=True)
    samples = [_usage()]
    with output.open("w") as out, errors.open("w") as err:
        process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=out, stderr=err,
                                   start_new_session=True)
    try:
        while True:
            time.sleep(2)
            samples.append(_usage())
            assert feeder.error is None and feeder.is_alive(), f"the feeder stopped: {feeder.error!r}"
            assert process.poll() is None, errors.read_text(errors="replace")[-6000:]
            spans, batches = _spans(checkpoint), _json_lines(output)
            live = _live_cycles(spans, feeder.first_us)
            if (len(live) >= LIVE_CYCLES and _consecutive(spans, live) >= MIN_CONSECUTIVE
                    and len(batches) == len(spans)):
                break
            assert time.time() - began < LIVE_DEADLINE_S, (
                f"only {len(live)} live cycles: {spans}\n{errors.read_text(errors='replace')[-3000:]}")
        peak = _java_peak_mb(process.pid)
    finally:
        status = _stop(process)
    return {"command": command, "status": status, "spans": spans, "batches": batches, "live": live,
            "samples": samples, "java_peak_mb": peak}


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

    feeder = Feeder(source, servers)
    feeder.replay()
    assert feeder.first_us, f"no event in the files of {source}"
    replay = {"seconds": time.time() - began, "events": feeder.sent, "files": len(feeder.known),
              "first": _utc(feeder.first_us / 1e6), "last": _utc(feeder.last_us / 1e6),
              "newest_age_s": time.time() - feeder.last_us / 1e6,
              "end_offsets": {p: high for p, (_, high) in _watermarks(servers).items()}}
    print("replay:", json.dumps(replay), flush=True)
    assert replay["newest_age_s"] < FRESH_S, "the crawl is not live: its newest event is too old"
    missing_s = max(0, feeder.first_us / 1e6 + RECENT_S + FRESH_S - time.time())
    needed_s = time.time() - began + missing_s + (LIVE_CYCLES + 2) * TRIGGER_S
    assert needed_s < LIVE_DEADLINE_S, (
        f"the crawl starts at {replay['first']}: covering 3 hours needs {needed_s:.0f} s")

    feeder.start()
    try:
        result = _run_job(servers, folder, feeder, began)
    finally:
        feeder.halt.set()
        feeder.join(120)
    assert not feeder.is_alive() and feeder.error is None, feeder.error
    stored = sum(high for _, high in _watermarks(servers).values()) - sum(start.values())
    print("batches:", json.dumps(result["batches"]), "live:", result["live"], flush=True)

    ends = [batch["end_offsets"] for batch in result["batches"]]
    audit = _audit(servers, start, ends)
    print("audit:", json.dumps(audit.counts), flush=True)

    spark = job.create_session(str(folder / "warehouse"))
    try:
        tables = _measure_tables(spark, folder / "lake", result["live"])
    finally:
        spark.stop()
    return {**result, "began": began, "start": start, "replay": replay, "sent": feeder.sent,
            "stored": stored, "left_out": sorted(feeder.left_out), "audit": audit, "tables": tables,
            "first_us": feeder.first_us, "hardware": _hardware(folder),
            "seconds": time.time() - began}


# --- The report ------------------------------------------------------------------------------------

def _cpu_share(samples, start, end):
    """CPUs used on average between two times, by the job and this test."""
    inside = [s for s in samples if start - 2 <= s["at"] <= end + 2 and s["cpu_s"] is not None]
    if len(inside) < 2:
        return None
    return round((inside[-1]["cpu_s"] - inside[0]["cpu_s"]) / (inside[-1]["at"] - inside[0]["at"]), 2)


def _describe_batches(run):
    audit, tables = run["audit"], run["tables"]
    duplicates, accepted_duplicates = audit.duplicates()
    rows = []
    for number, (start, end) in enumerate(run["spans"]):
        appended, published = tables["appends"][number]["at"], tables["publications"][number][2]
        event_s = np.array(audit.event_us[number]) / 1e6
        append_s = np.array(audit.append_ms[number]) / 1e3
        row = {
            "batch": number, "live": number in run["live"], "start": _utc(start),
            "duration_s": round(end - start, 1),
            "read_and_append_s": round(appended - start, 1),
            "rebuild_and_publish_s": round(published - appended, 1),
            "prune_and_commit_s": round(end - published, 1),
            "cpus_used": _cpu_share(run["samples"], start, end),
            "received": audit.total(number), "accepted": audit.total(number, "accepted"),
            "irrelevant": audit.total(number, "irrelevant"),
            "invalid": audit.total(number, "invalid"), "malformed": audit.total(number, "malformed"),
            "duplicates": duplicates[number], "accepted_duplicates": accepted_duplicates[number],
            "processed_per_s": round(audit.total(number) / (end - start)),
            # Age when the event entered Kafka: hours for the replay, the delay of the crawl when live.
            "event_age_in_kafka_s": _spread(append_s - event_s),
            # Delay added by B: the wait for the trigger, then the processing.
            "kafka_to_live_posts_s": _spread(published - append_s),
            "newest_event_to_live_posts_s": round(published - audit.accepted_max_us[number] / 1e6, 1),
        }
        if number:
            interval = start - run["spans"][number - 1][0]
            row["trigger_interval_s"] = round(interval, 1)
            # Differs from the line above when two batches do not take the same time to publish.
            row["publication_interval_s"] = round(
                published - tables["publications"][number - 1][2], 1)
            row["raw_per_s"] = round(audit.total(number) / interval, 1)
            row["posts_and_reposts_per_s"] = round(audit.posts_and_reposts(number) / interval, 1)
        rows.append(row)
    return rows


def _compare_with_plan(run, batches):
    live = [row for row in batches if row["live"]]
    versions = [run["tables"]["versions"][number] for number in run["live"]]
    # Only between two live cycles: the snapshot before the first one may come from the replay.
    following = [row for row in live if row["batch"] - 1 in run["live"]]

    def span(values):
        return f"{min(values):,} to {max(values):,}"

    size = sum(v["bytes"] for v in versions) / len(versions)
    return [
        ("raw events per second", span([r["raw_per_s"] for r in live]), "about 350"),
        ("posts and reposts per second", span([r["posts_and_reposts_per_s"] for r in live]),
         "about 70"),
        ("posts of the last 3 hours", span([v["recent_posts"] for v in versions]),
         "290,000 to 440,000"),
        ("rows of live_posts", span([v["rows"] for v in versions]), "13,000 to 28,000"),
        ("MB of live_posts", span([round(v["bytes"] / 1e6, 2) for v in versions]), "about 3"),
        ("GB per day of replaced snapshots", round(size * 86_400 / TRIGGER_S / 1e9, 2), "about 1"),
        ("seconds between published snapshots",
         span([r["publication_interval_s"] for r in following]), "300"),
        ("seconds between batch starts", span([r["trigger_interval_s"] for r in following]), "300"),
    ]


@pytest.fixture(scope="module")
def report(run):
    batches = _describe_batches(run)
    live = [row for row in batches if row["live"]]
    phases = {name: round(sum(row[name] for row in live) / len(live), 1)
              for name in ("read_and_append_s", "rebuild_and_publish_s", "prune_and_commit_s")}
    minutes = run["audit"].minutes
    first, last = min(minutes), max(minutes)
    covered = [minutes[minute] for minute in range(first, last + 1)]
    counts = sum(run["audit"].counts, Counter())
    anon = [s["anon_mb"] for s in run["samples"] if s["anon_mb"] is not None]
    return {
        "command": " ".join(run["command"]), "exit_status": run["status"],
        "total_seconds": round(run["seconds"]), "hardware": run["hardware"],
        "replay": run["replay"], "crash_files_left_out": run["left_out"],
        "coverage": {"first_event": _utc(run["first_us"] / 1e6), "minutes": len(covered),
                     "empty_minutes": covered.count(0),
                     "events_per_minute_p50": float(np.median(covered))},
        "batches": batches, "categories": dict(sorted(counts.items())),
        "duplicate_identity": "commits: did, rev, collection, rkey. Others: did, kind, seq. "
                              "Compared by 64-bit hash",
        "expected_hash_collisions": len(run["audit"].hashes) ** 2 / 2 ** 65,
        "live_versions": run["tables"]["versions"], "expiry": run["tables"]["expiry"],
        "recent_events": run["tables"]["recent_events"], "live_posts": run["tables"]["live_posts"],
        "java_peak_mb": run["java_peak_mb"], "container_anon_peak_mb": max(anon, default=None),
        "mean_live_phases_s": phases, "slowest_phase": max(phases, key=phases.get),
        "mean_live_duration_s": round(sum(row["duration_s"] for row in live) / len(live), 1),
        "plan": [dict(zip(("quantity", "observed", "plan"), line))
                 for line in _compare_with_plan(run, batches)],
    }


# --- Tests of the measuring tools, without services --------------------------------------------------

def test_the_audit_classifies_known_events():
    """The fixture holds 17 posts and reposts, one of them twice, and 5 events that B does not use."""
    lines = (ROOT / "tests/fixtures/module_b/raw_events.tsv").read_text(encoding="utf-8").splitlines()
    bad = {"did": "did:plc:a", "time_us": 1798401600000000, "kind": "commit"}
    audit = Audit(2)
    for line in lines:
        audit.add(0, line.split("\t")[1].encode(), 0)
    for value in (
        None, b"not json", b"[]", b'{"did": "did:plc:a"}',
        json.dumps({**bad, "commit": {"collection": "app.bsky.feed.post", "operation": "create",
                                      "rkey": "p", "rev": "1"}}),
        json.dumps({**bad, "commit": {"collection": "app.bsky.feed.repost", "operation": "create",
                                      "rkey": "r", "rev": "2",
                                      "record": {"subject": {"uri": "at://did:plc:b/other/p"}}}}),
    ):
        audit.add(1, value, 0)
    audit.add(1, lines[0].split("\t")[1].encode(), 0)
    assert audit.counts == [
        {"accepted_post_create": 6, "accepted_post_delete": 1, "accepted_repost_create": 10,
         "irrelevant_like": 1, "irrelevant_follow": 1, "irrelevant_account": 2,
         "irrelevant_repost_delete": 1},
        {"malformed": 4, "invalid_post": 1, "invalid_repost": 1, "accepted_post_create": 1}]
    assert audit.duplicates() == [[1, 1], [1, 1]]


def test_a_file_is_read_while_the_crawler_writes_it(tmp_path):
    final = tmp_path / "1798401600000000-1798401600.jsonl.gz"
    part = tmp_path / (final.name + ".part")
    tail = Tail(final)
    assert list(tail.lines()) == []
    with gzip.open(part, "wb") as file:
        file.write(b"one\ntwo\nth")
        file.flush()
        assert list(tail.lines()) == [b"one", b"two"]
        assert _crawled_files(tmp_path) == {(1798401600, 1798401600000000): (final, True)}
        file.write(b"ree\n")
    part.rename(final)
    assert list(tail.lines()) == [b"three"]
    assert tail.inflate.eof and tail.rest == b""
    assert _crawled_files(tmp_path) == {(1798401600, 1798401600000000): (final, False)}


def test_only_batches_on_time_after_the_backlog_are_live():
    # The replay takes 7 minutes, the second batch catches up, and one trigger later has no input.
    spans = [(60, 480), (480, 540), (600, 640), (900, 930), (1200, 1230), (1800, 1830)]
    assert _first_live(spans) == 2
    assert _live_cycles(spans, (900 - FRESH_S - RECENT_S) * 1e6) == [3, 4, 5]
    assert _consecutive(spans, [2, 3, 4, 5]) == 3
    assert _first_live(spans[:2]) == 2  # none


def test_the_cadence_is_measured_between_publications_not_batch_starts():
    """B014-001: batches that start every 300 s, but publish after 200, 20 and 80 s."""
    zero = 1798401600
    spans = [(zero, zero + 210), (zero + 300, zero + 330), (zero + 600, zero + 690)]
    published = [zero + 200, zero + 320, zero + 680]
    audit = Audit(3)
    for number, (start, _) in enumerate(spans):
        event = {"did": "did:plc:a", "time_us": (start - 60) * 1_000_000, "kind": "commit",
                 "commit": {"collection": "app.bsky.feed.post", "operation": "create",
                            "rkey": f"p{number}", "rev": str(number), "record": {}}}
        audit.add(number, json.dumps(event), (start - 30) * 1000)
    size = {"recent_posts": 1, "rows": 1, "bytes": 1}
    run = {"audit": audit, "spans": spans, "live": [1, 2], "samples": [], "tables": {
        "appends": {number: {"at": start + 5} for number, (start, _) in enumerate(spans)},
        "publications": [(number, "WRITE", at) for number, at in enumerate(published)],
        "versions": {1: size, 2: size}}}

    batches = _describe_batches(run)
    assert "publication_interval_s" not in batches[0]
    assert [row["trigger_interval_s"] for row in batches[1:]] == [300, 300]
    assert [row["publication_interval_s"] for row in batches[1:]] == [120, 360]
    # The 120 s that follow the replay are not part of the live cadence.
    observed = {quantity: value for quantity, value, _ in _compare_with_plan(run, batches)}
    assert observed["seconds between published snapshots"] == "360 to 360"
    assert observed["seconds between batch starts"] == "300 to 300"


# --- Tests of the run ------------------------------------------------------------------------------

def test_report(report, capsys):
    """The evidence. It is printed whatever the options of pytest."""
    with capsys.disabled():
        print("\nB-014 report:", json.dumps(report, indent=1, ensure_ascii=False))
    for line in report["plan"]:
        assert line["observed"], line


def test_the_live_cycles_hold_the_real_stream(run, report):
    """A replay alone fails here: the events were created during the test and arrived soon after."""
    live = [row for row in report["batches"] if row["live"]]
    assert len(live) >= LIVE_CYCLES
    assert _consecutive(run["spans"], run["live"]) >= MIN_CONSECUTIVE
    newest = [run["audit"].accepted_max_us[number] / 1e6 for number in run["live"]]
    assert newest[0] > run["began"]
    assert all(before < after for before, after in zip(newest, newest[1:]))
    boundary = run["replay"]["end_offsets"]
    for row in live:
        start = run["batches"][row["batch"]]["start_offsets"]
        assert all(start[partition] >= boundary[partition] for partition in boundary)
        assert row["accepted"] > 0
        assert row["event_age_in_kafka_s"]["p95"] < FRESH_S


def test_the_crawl_covers_three_hours_before_each_live_snapshot(run, report):
    """Otherwise the state would be smaller than in normal use."""
    minutes = run["audit"].minutes
    for number, version in run["tables"]["versions"].items():
        last = version["snapshot_us"] // 60_000_000
        assert run["first_us"] <= version["snapshot_us"] - RECENT_S * 1_000_000
        empty = [minute for minute in range(last - RECENT_S // 60, last) if not minutes[minute]]
        assert len(empty) <= 2, f"version {number}: the crawl misses {len(empty)} minutes"


def test_every_kafka_offset_is_counted_once(run):
    """Sent, stored, received and accepted events, by the feeder, the broker, the job and the audit."""
    assert run["sent"] == run["stored"]
    previous = run["start"]
    for number, batch in enumerate(run["batches"]):
        assert batch["batch_id"] == number
        # Spark may give no start for the first batch of a checkpoint.
        assert batch["start_offsets"] in ([previous, None] if number == 0 else [previous])
        size = sum(batch["end_offsets"].values()) - sum(previous.values())
        observed = batch["received"], batch["accepted"], batch["filtered"]
        audited = run["audit"].total(number), run["audit"].total(number, "accepted")
        assert observed == (size, audited[1], size - audited[1])
        assert audited[0] == size
        assert run["tables"]["appends"][number]["rows"] == batch["accepted"]
        previous = batch["end_offsets"]


def test_a_snapshot_is_published_at_each_trigger_with_input(run):
    """A trigger without new events publishes nothing, so the first event of a batch tells which
    trigger was due. This also shows that no live batch leaves events behind."""
    assert job.TRIGGER == "5 minutes"
    publications = run["tables"]["publications"]
    assert [(version, operation) for version, operation, _ in publications] == [
        (number, "WRITE") for number in range(len(run["spans"]))]
    for number in run["live"]:
        start, end = run["spans"][number]
        first = min(run["audit"].append_ms[number]) / 1000
        # One second, because an event sent just before a trigger may reach the broker after it.
        due = math.ceil((first + 1) / TRIGGER_S) * TRIGGER_S
        assert 0 <= start - due < ON_TIME_S, f"batch {number} was due at {_utc(due)}"
        assert start <= publications[number][2] <= end + 1
        assert end - start < TRIGGER_S, f"batch {number} was not over before the next trigger"


def test_the_reported_cadence_is_that_of_the_delta_history(run, report):
    """The intervals between live versions add up to the time between the first and the last one.
    Their length is reported, not limited."""
    live, publications = run["live"], run["tables"]["publications"]
    assert live == list(range(live[0], live[-1] + 1))
    intervals = [report["batches"][number]["publication_interval_s"] for number in live[1:]]
    assert len(intervals) >= LIVE_CYCLES - 1 and min(intervals) > 0
    elapsed = publications[live[-1]][2] - publications[live[0]][2]
    assert sum(intervals) == pytest.approx(elapsed, abs=0.1 * len(intervals))
    [line] = [line for line in report["plan"]
              if line["quantity"] == "seconds between published snapshots"]
    assert line["observed"] == f"{min(intervals):,} to {max(intervals):,}"


def test_each_live_snapshot_holds_the_right_posts(run):
    assert run["tables"]["timezone"] == "UTC"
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
    assert len(run["tables"]["expiry"]) >= LIVE_CYCLES - 1
    for pair, moved in run["tables"]["expiry"].items():
        assert moved["expired"] > 0, pair
        assert moved["expired_but_listed"] == 0, pair
        assert moved["kept"] > 0, pair
    for version in run["tables"]["versions"].values():
        # The list reaches back to the limit, and the events of older posts are still stored.
        assert (RECENT_S - 120) * 1_000_000 < version["oldest_post_us"] <= RECENT_S * 1_000_000
        assert version["comparison"]["too_old"] > 0
        assert version["comparison"]["too_old_but_listed"] == 0


def test_retained_state_is_bounded_and_accounted_for(run):
    """Three different limits: 3 hours of content, 6 hours of markers, then whole hours of files."""
    for version in run["tables"]["versions"].values():
        assert 0 < version["state_markers_over_3h"] < version["state_rows"]
        assert version["recent_posts"] == version["rows"] + version["recent_without_repost"] + \
            version["recent_over_9_reposts"]
    stored, posts = run["tables"]["recent_events"], run["tables"]["live_posts"]
    assert stored["oldest_hour"] >= stored["keep_from_hour"]
    if not stored["prunings"]:  # normal when the crawl covers less than 6 hours
        assert stored["rows"] == sum(batch["accepted"] for batch in run["batches"])
    # Replaced snapshots stay on disk: nothing runs VACUUM.
    assert posts["obsolete_bytes"] > 0
    for table in (stored, posts):
        assert table["properties"] == {"delta.deletedFileRetentionDuration": "interval 1 days"}


def test_the_job_ran_until_it_was_stopped(run):
    assert run["status"] == -signal.SIGTERM
