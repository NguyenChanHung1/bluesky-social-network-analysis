"""Send Jetstream events, unchanged, to the bluesky.raw topic."""

from confluent_kafka import KafkaException, Producer

TOPIC = "bluesky.raw"
TIMEOUT = 60  # seconds Kafka may be unreachable before the crawler gives up


class KafkaUnavailable(RuntimeError):
    pass


def event_key(event: dict) -> str:
    """Author of the post concerned, so that a post and its reposts share a partition.

    Follows, account events and deletes of likes and reposts do not name a post: they use the
    account that acted.
    """
    commit = event.get("commit") or {}
    if commit.get("collection") in ("app.bsky.feed.like", "app.bsky.feed.repost"):
        try:
            return commit["record"]["subject"]["uri"].split("/")[2]  # at://<author>/...
        except (KeyError, TypeError, AttributeError, IndexError):
            pass  # a delete, or a malformed record: users can write anything in there
    return event["did"]


class EventProducer:
    def __init__(self, servers: str):
        self.servers = servers
        self.error = None
        self.producer = Producer(
            {
                "bootstrap.servers": servers,
                "enable.idempotence": True,  # retries neither reorder nor duplicate events
                "compression.type": "zstd",
                "linger.ms": 100,  # larger batches compress better
                "message.timeout.ms": TIMEOUT * 1000,
            }
        )
        try:
            topic = self.producer.list_topics(TOPIC, timeout=10).topics[TOPIC]
        except KafkaException as e:
            raise KafkaUnavailable(f"Cannot reach Kafka at {servers}. Run infra/up.sh first") from e
        if topic.error:
            raise KafkaUnavailable(f"Topic {TOPIC} does not exist. Run infra/up.sh first")

    def send(self, raw: str, event: dict) -> None:
        """Queue an event. Call flush() to know that Kafka has stored it."""
        while True:
            self._raise_if_failed()
            try:
                self.producer.produce(TOPIC, raw, event_key(event), on_delivery=self._delivered)
                break
            except BufferError:  # Kafka is slower than Jetstream: wait for room in the queue
                self.producer.poll(1)
        self.producer.poll(0)

    def flush(self) -> None:
        """Wait until Kafka has stored every event sent so far, or raise."""
        waiting = self.producer.flush(TIMEOUT)
        self._raise_if_failed()
        if waiting:
            raise KafkaUnavailable(f"Kafka at {self.servers} did not store {waiting:,} events")

    def _delivered(self, error, message) -> None:
        if error and self.error is None:
            self.error = error

    def _raise_if_failed(self) -> None:
        # Stays set after a failure, so the cursor can never move past a lost event.
        if self.error:
            raise KafkaUnavailable(f"Kafka at {self.servers} did not store an event: {self.error}")
