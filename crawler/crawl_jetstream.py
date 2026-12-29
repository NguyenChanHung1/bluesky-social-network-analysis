# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets>=13", "confluent-kafka>=2.6"]
# ///
"""Crawl real-time Bluesky data through Jetstream.

    uv run crawler/crawl_jetstream.py                        # run for 60 seconds, then print stats
    uv run crawler/crawl_jetstream.py --duration 0           # run until Ctrl+C
    uv run crawler/crawl_jetstream.py --duration 0 --resume  # continue from the last run
    uv run crawler/crawl_jetstream.py --duration 0 --resume --since-hours 35
                                       # same, but backfill 35 hours if no cursor is saved
    uv run crawler/crawl_jetstream.py --duration 0 --resume --kafka
                                       # also send every event to Kafka (start infra/up.sh first)

Events are stored unmodified, one JSON object per line:

    <out>/date=YYYY-MM-DD/hour=HH/<time_us>-<epoch>.jsonl.gz     (UTC)

Delivery is at-least-once: reconnecting rewinds the cursor by a few seconds, so
duplicates can occur. Downstream jobs must deduplicate on (did, commit.rev,
commit.collection, commit.rkey). Ignore .part files: they are still being written
or were left behind by a crash.
"""

import argparse
import asyncio
import fcntl
import gzip
import json
import shutil
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from kafka_producer import EventProducer, KafkaUnavailable

HOSTS = [
    "jetstream2.us-east.bsky.network",
    "jetstream1.us-west.bsky.network",
]
COLLECTIONS = [
    "app.bsky.feed.post",
    "app.bsky.feed.like",
    "app.bsky.feed.repost",
    "app.bsky.graph.follow",
]
REWIND_US = 5_000_000  # rewind on reconnect, because time_us differs between servers
RECV_TIMEOUT = 30  # seconds without any event before the connection is considered dead
GAP_WARNING = 60  # seconds; the server keeps ~36 hours and silently skips anything older
MAX_HASHTAGS = 200_000  # bounds the memory used by stats on multi-day runs
EXIT_DISK = 3
EXIT_KAFKA = 4


class DiskError(RuntimeError):
    pass


class RawWriter:
    """Write gzipped JSONL partitioned by event hour, rotating files.

    The cursor is saved only after a file is fully closed and, with --kafka, after Kafka has
    stored the same events. After a crash --resume re-reads whatever is not safe in both.
    """

    def __init__(
        self,
        out_dir: Path,
        rotate_seconds: int,
        min_free_gb: float,
        producer: EventProducer | None = None,
    ):
        self.out_dir = out_dir
        self.producer = producer
        self.rotate_seconds = rotate_seconds
        self.min_free_bytes = min_free_gb * 1e9
        self.cursor_file = out_dir / "cursor.txt"
        self.file = None
        self.path = None
        self.hour = None
        self.opened_at = 0.0
        self.last_time_us = 0
        self.files_written = 0
        self.compressed_bytes = 0

        # Two crawlers sharing a directory would overwrite each other's cursor.
        out_dir.mkdir(parents=True, exist_ok=True)
        self.lock = open(out_dir / ".lock", "w")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            sys.exit(f"Another crawler is already writing to {out_dir}")

    def load_cursor(self) -> int | None:
        try:
            return int(self.cursor_file.read_text())
        except FileNotFoundError:
            return None

    def write(self, raw: str, time_us: int) -> None:
        hour = time_us // 3_600_000_000
        expired = time.monotonic() - self.opened_at >= self.rotate_seconds
        if self.file and (hour != self.hour or expired):
            self.close()
        if self.file is None:
            self._open(time_us, hour)
        self.file.write(raw + "\n")
        self.last_time_us = time_us

    def _open(self, time_us: int, hour: int) -> None:
        if shutil.disk_usage(self.out_dir).free < self.min_free_bytes:
            raise DiskError(
                f"Less than {self.min_free_bytes / 1e9:.0f} GB free "
                f"on the disk holding {self.out_dir}, stopping"
            )
        t = datetime.fromtimestamp(time_us / 1e6, timezone.utc)
        folder = self.out_dir / f"date={t:%Y-%m-%d}" / f"hour={t:%H}"
        folder.mkdir(parents=True, exist_ok=True)
        self.path = folder / f"{time_us}-{int(time.time())}.jsonl.gz"
        self.file = gzip.open(f"{self.path}.part", "wt", encoding="utf-8", compresslevel=6)
        self.hour = hour
        self.opened_at = time.monotonic()

    def close(self) -> None:
        if self.file is None:
            return
        self.file.close()
        self.file = None
        part = Path(f"{self.path}.part")
        part.rename(self.path)
        self.files_written += 1
        self.compressed_bytes += self.path.stat().st_size

        if self.producer:
            self.producer.flush()  # raises if Kafka is missing an event: keep the old cursor
        tmp = self.cursor_file.with_suffix(".tmp")
        tmp.write_text(str(self.last_time_us))
        tmp.replace(self.cursor_file)


class Stats:
    def __init__(self):
        self.started = time.monotonic()
        self.total = 0
        self.raw_bytes = 0
        self.kinds = Counter()
        self.langs = Counter()
        self.hashtags = Counter()
        self.bad_messages = 0
        self.reconnects = 0
        self.first_time_us = None
        self.last_time_us = None

    def add(self, event: dict, size: int) -> None:
        self.total += 1
        self.raw_bytes += size
        self.first_time_us = self.first_time_us or event["time_us"]
        self.last_time_us = event["time_us"]

        commit = event.get("commit")
        if not commit:
            self.kinds[event.get("kind", "?")] += 1  # identity / account
            return
        name = commit["collection"].rsplit(".", 1)[-1]
        self.kinds[f"{name}.{commit['operation']}"] += 1
        if name == "post" and commit["operation"] == "create":
            self._add_post(commit.get("record") or {})

    def _add_post(self, record: dict) -> None:
        self.langs.update(record.get("langs") or ["(not set)"])
        tags = set(record.get("tags") or [])
        for facet in record.get("facets") or []:
            for feature in facet.get("features") or []:
                if feature.get("$type") == "app.bsky.richtext.facet#tag":
                    tags.add(feature.get("tag", ""))
        self.hashtags.update(t.lower() for t in tags if t)
        if len(self.hashtags) > MAX_HASHTAGS:
            self.hashtags = Counter(dict(self.hashtags.most_common(MAX_HASHTAGS // 2)))

    def progress(self) -> str:
        elapsed = time.monotonic() - self.started
        lag = time.time() - self.last_time_us / 1e6 if self.last_time_us else 0
        return (
            f"[{elapsed:6.0f}s] {self.total:>9,} events | "
            f"{self.total / elapsed:6.0f} events/s | lag {lag:.1f}s"
        )

    def summary(self, writer: RawWriter) -> str:
        if not self.total:
            return "No events received."
        # Rates use event time, so they stay correct while replaying a backlog.
        span = max((self.last_time_us - self.first_time_us) / 1e6, 1e-6)
        gb_per_day = writer.compressed_bytes / span * 86400 / 1e9
        lines = [
            "",
            "=== SUMMARY ===",
            f"Events       : {self.total:,} over {span:.0f}s ({self.total / span:.0f} events/s)",
            f"Size         : {self.raw_bytes / 1e6:.1f} MB raw, "
            f"{writer.compressed_bytes / 1e6:.1f} MB compressed (about {gb_per_day:.1f} GB/day)",
            f"Files        : {writer.files_written} in {writer.out_dir}",
            f"Reconnects   : {self.reconnects}, bad messages: {self.bad_messages}",
            "",
            "Event types:",
        ]
        lines += [
            f"  {k:<18}{n:>10,}  {n / self.total:6.1%}  {n / span:7.1f}/s"
            for k, n in self.kinds.most_common()
        ]
        lines += ["", "Languages (new posts):"]
        lines += [f"  {k:<18}{n:>10,}" for k, n in self.langs.most_common(10)]
        lines += ["", "Top hashtags:"]
        lines += [f"  #{k:<17}{n:>10,}" for k, n in self.hashtags.most_common(10)]
        return "\n".join(lines)


def build_url(host: str, collections: list[str], cursor: int | None) -> str:
    params = [("wantedCollections", c) for c in collections]
    if cursor:
        params.append(("cursor", str(cursor)))
    return f"wss://{host}/subscribe?{urlencode(params)}"


async def crawl(args, writer: RawWriter, stats: Stats, cursor: int | None) -> None:
    """Read the stream forever; on disconnect, wait and move on to the next server."""
    attempt = 0
    backoff = 1
    while True:
        host = args.hosts[attempt % len(args.hosts)]
        start = cursor - REWIND_US if cursor else None
        try:
            async with connect(
                build_url(host, args.collections, start),
                max_size=16 * 1024**2,
                close_timeout=2,
                # Pongs get stuck behind buffered events during a backfill, so pings would
                # drop healthy connections. RECV_TIMEOUT detects dead ones instead.
                ping_interval=None,
            ) as ws:
                print(f"Connected to {host}" + (f" (cursor {start})" if start else ""), flush=True)
                check_gap = start is not None
                while True:
                    async with asyncio.timeout(RECV_TIMEOUT):
                        raw = await ws.recv(decode=True)
                    try:
                        event = json.loads(raw)
                        time_us = event["time_us"]
                    except (ValueError, KeyError, TypeError) as e:
                        stats.bad_messages += 1
                        print(f"Skipping bad message ({e!r}): {raw[:200]}", flush=True)
                        continue
                    if check_gap:
                        check_gap = False
                        gap = (time_us - start) / 1e6
                        if gap > GAP_WARNING:
                            print(
                                f"WARNING: the server is missing {gap / 3600:.1f} hours of data "
                                f"after cursor {start}",
                                flush=True,
                            )
                    try:
                        writer.write(raw, time_us)
                    except OSError as e:  # not a connection problem: reconnecting cannot help
                        raise DiskError(f"Cannot write to {writer.out_dir}: {e}") from e
                    if writer.producer:
                        writer.producer.send(raw, event)
                    try:
                        stats.add(event, len(raw.encode()))
                    except (KeyError, TypeError, AttributeError):
                        pass  # an unusual record: stored like any other, only not counted fully
                    cursor = time_us
                    backoff = 1
        except (OSError, TimeoutError, WebSocketException) as e:
            print(f"Lost connection to {host}: {e!r}. Retrying in {backoff}s", flush=True)
        attempt += 1
        stats.reconnects += 1
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60)


async def report(stats: Stats, interval: int) -> None:
    while True:
        await asyncio.sleep(interval)
        print(stats.progress(), flush=True)


async def main(args) -> None:
    try:
        producer = EventProducer(args.kafka) if args.kafka else None
    except KafkaUnavailable as e:
        print(e, flush=True)
        sys.exit(EXIT_KAFKA)
    writer = RawWriter(args.out, args.rotate, args.min_free_gb, producer)
    stats = Stats()
    cursor = writer.load_cursor() if args.resume else None
    if args.resume and cursor is None:
        print("No saved cursor", flush=True)
    if cursor is None and args.since_hours:
        cursor = int((time.time() - args.since_hours * 3600) * 1e6)

    crawler = asyncio.create_task(crawl(args, writer, stats, cursor))
    reporter = asyncio.create_task(report(stats, args.log_every))
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, crawler.cancel)
    exit_code = 0
    try:
        try:
            async with asyncio.timeout(args.duration or None):
                await crawler
        except (TimeoutError, asyncio.CancelledError):
            pass  # duration elapsed or stopped by the user
        finally:
            reporter.cancel()
            writer.close()
    except (DiskError, OSError) as e:
        print(f"Stopped: {e}", flush=True)
        exit_code = EXIT_DISK
    except KafkaUnavailable as e:
        print(f"Stopped: {e}. Once Kafka is back, --resume sends the missing events", flush=True)
        exit_code = EXIT_KAFKA
    print(stats.summary(writer))
    sys.exit(exit_code)


def parse_args():
    p = argparse.ArgumentParser(description="Crawl Bluesky through Jetstream")
    p.add_argument("--duration", type=float, default=60, help="seconds to run, 0 = no limit")
    p.add_argument(
        "--out", type=Path, default=Path(__file__).resolve().parent.parent / "data" / "raw"
    )
    p.add_argument("--rotate", type=int, default=300, help="maximum seconds per file")
    p.add_argument("--resume", action="store_true", help="continue from the saved cursor")
    p.add_argument(
        "--since-hours",
        type=float,
        default=0,
        help="backfill N hours when no cursor is saved (the server keeps ~36)",
    )
    p.add_argument(
        "--min-free-gb", type=float, default=10, help="stop when free disk space drops below this"
    )
    p.add_argument(
        "--kafka",
        nargs="?",
        const="localhost:9092",
        metavar="SERVERS",
        help="also send events to Kafka (default address: localhost:9092)",
    )
    p.add_argument("--log-every", type=int, default=10, help="seconds between progress lines")
    p.add_argument("--collections", nargs="+", default=COLLECTIONS)
    p.add_argument("--hosts", nargs="+", default=HOSTS)
    return p.parse_args()


if __name__ == "__main__":
    asyncio.run(main(parse_args()))
