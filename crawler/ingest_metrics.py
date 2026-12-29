# /// script
# requires-python = ">=3.11"
# dependencies = ["confluent-kafka>=2.6", "elasticsearch>=9,<10"]
# ///
"""Count the events in Kafka per minute, for the ingest_metrics index of the dashboard.

    uv run crawler/ingest_metrics.py        # run until Ctrl+C; start a single copy

Minutes come from the event time, so loading saved files fills in the minutes of those files.
Every few seconds the new counts are added to Elasticsearch, and only then is the position in
Kafka saved: after a crash, counting continues where the last saved counts stopped. Events that
Kafka holds twice are counted twice.
"""

import argparse
import json
import signal
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException
from elasticsearch import ApiError, Elasticsearch, TransportError
from elasticsearch.helpers import BulkIndexError, bulk

from kafka_producer import TOPIC

INDEX = "ingest_metrics"
FIELDS = {
    "app.bsky.feed.post": "posts",
    "app.bsky.feed.repost": "reposts",
    "app.bsky.feed.like": "likes",
    "app.bsky.graph.follow": "follows",
}
COUNTS = ["events", *FIELDS.values(), "other"]
ADD = "for (e in params.entrySet()) { ctx._source[e.getKey()] += e.getValue() }"


def count(messages: list[bytes], minutes: dict[str, Counter]) -> None:
    """Add each event to the counts of its minute."""
    for raw in messages:
        try:
            event = json.loads(raw)
            start = event["time_us"] // 60_000_000 * 60
            field = FIELDS.get((event.get("commit") or {}).get("collection"), "other")
        except (ValueError, KeyError, TypeError, AttributeError):
            print(f"Skipping bad message: {raw!r:.200}", flush=True)
            continue
        minute = f"{datetime.fromtimestamp(start, timezone.utc):%Y-%m-%dT%H:%M:%SZ}"
        minutes[minute].update(("events", field))


def save(es: Elasticsearch, minutes: dict[str, Counter]) -> None:
    """Add the counts to the document of each minute, creating it if needed."""
    actions = []
    for minute, counter in minutes.items():
        counts = {field: counter[field] for field in COUNTS}
        actions.append(
            {
                "_op_type": "update",
                "_index": INDEX,
                "_id": minute,
                "script": {"source": ADD, "params": counts},
                "upsert": {"minute": minute, **counts},
            }
        )
    bulk(es, actions)


def main(args) -> None:
    es = Elasticsearch(args.elasticsearch)
    if not es.indices.exists(index=INDEX):
        sys.exit(f"Index {INDEX} does not exist. Run infra/up.sh first")
    consumer = Consumer(
        {
            "bootstrap.servers": args.kafka,
            "group.id": INDEX,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    minutes = defaultdict(Counter)
    saved_at = time.monotonic()
    while running or minutes:
        if running:
            messages = consumer.consume(10_000, timeout=1)
            for error in {str(m.error()) for m in messages if m.error()}:
                print(f"Kafka: {error}", flush=True)
            count([m.value() for m in messages if not m.error()], minutes)
        if minutes and (not running or time.monotonic() - saved_at >= args.interval):
            save(es, minutes)
            consumer.commit(asynchronous=False)
            total = sum(c["events"] for c in minutes.values())
            print(f"Added {total:,} events, latest minute {max(minutes)}", flush=True)
            minutes.clear()
            saved_at = time.monotonic()
    consumer.close()


def parse_args():
    p = argparse.ArgumentParser(description="Count the events in Kafka per minute")
    p.add_argument("--kafka", default="localhost:9092", metavar="SERVERS")
    p.add_argument("--elasticsearch", default="http://localhost:9200", metavar="URL")
    p.add_argument("--interval", type=float, default=10, help="seconds between two updates")
    return p.parse_args()


if __name__ == "__main__":
    try:
        main(parse_args())
    except (ApiError, TransportError, BulkIndexError) as e:
        sys.exit(f"Elasticsearch failed: {e}. Run again to continue from the last saved counts")
    except KafkaException as e:
        sys.exit(f"Kafka failed: {e}. Run again to continue")
