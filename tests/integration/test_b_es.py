"""Check serving/radar_writer.py, called by RadarJob, against a real Elasticsearch.

Run inside the shared Spark image, with ELASTICSEARCH_URL set to a disposable instance. Without it
the tests fail instead of being skipped. Each test uses its own index, created from
serving/mappings/radar_posts.json and deleted afterwards; radar_posts itself is never touched.

Snapshots are synthetic and the clock is a fake that moves at each publication. Searches do not
refresh the index, so they also show that a list is visible as soon as it is published.
"""
import copy
import json
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from elasticsearch import Elasticsearch, NotFoundError
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from serving.radar_job import RadarJob
from serving.radar_writer import INDEX, PublicationError, RadarWriter

ROOT = Path(__file__).resolve().parents[2]
MAPPING = json.loads((ROOT / "serving/mappings/radar_posts.json").read_text(encoding="utf-8"))
SCHEMAS = json.loads(
    (ROOT / "tests/fixtures/module_b/schemas.json").read_text(encoding="utf-8"))
LIVE = StructType.fromJson(SCHEMAS["live_posts"])
FIELDS = {"rank", "post_uri", "post_url", "text", "author_did", "created_at", "score",
          "reposts_now", "reposts_30m", "community_name", "top_reposters", "snapshot_ts",
          "updated_at"}
AUTHOR = "did:plc:synthauthor"
T1 = datetime(2026, 12, 27, 22, 0, 0, 51376, tzinfo=timezone.utc)
T2 = T1 + timedelta(minutes=5)
T3 = T1 + timedelta(minutes=10)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-es-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def es():
    client = Elasticsearch(os.environ["ELASTICSEARCH_URL"], request_timeout=30)
    print("Elasticsearch", client.info()["version"]["number"])
    yield client
    client.close()


@pytest.fixture
def name(es):
    """The name of an index that does not exist yet."""
    index = f"b-radar-check-{uuid.uuid4().hex}"
    yield index
    es.indices.delete(index=index, ignore_unavailable=True)


@pytest.fixture
def index(es, name):
    es.indices.create(index=name, **MAPPING)
    return name


def _posts(label, count, snapshot):
    """`count` posts in the expected order, best first, with 9 to 1 recent reposts."""
    posts = []
    for number in range(count):
        rate = 9 - number * 9 // count
        posts.append({
            "snapshot_ts": snapshot,
            "post_uri": f"at://{AUTHOR}/app.bsky.feed.post/{label}{number:03d}",
            "author_did": AUTHOR, "created_at": snapshot - timedelta(hours=1), "lang": "en",
            "text_length": 8, "is_reply": False, "is_quote": False,
            "reposts": [{"did": f"did:plc:synthfan{fan}", "ts": snapshot - timedelta(minutes=1),
                         "via_did": None} for fan in range(rate)],
            "text": f"{label} {number} 💖", "reposts_now": rate, "reposts_30m": rate})
    return posts


def _micros(moment):
    return f"{moment:%Y-%m-%dT%H:%M:%S.%fZ}"


def _expected(posts, updated_at):
    """The documents that these posts must give, by ID."""
    return {str(rank): {
        "rank": rank, "post_uri": post["post_uri"],
        "post_url": f"https://bsky.app/profile/{AUTHOR}/post/{post['post_uri'].split('/')[-1]}",
        "text": post["text"], "author_did": AUTHOR, "created_at": _micros(post["created_at"]),
        "score": float(post["reposts_30m"]), "reposts_now": post["reposts_now"],
        "reposts_30m": post["reposts_30m"], "community_name": None,
        "top_reposters": [repost["did"] for repost in post["reposts"][:3]],
        "snapshot_ts": _micros(post["snapshot_ts"]), "updated_at": updated_at,
    } for rank, post in enumerate(posts, 1)}


def _read(es, index):
    hits = es.search(index=index, size=1000, query={"match_all": {}})["hits"]["hits"]
    documents = {hit["_id"]: hit["_source"] for hit in hits}
    assert len(documents) == len(hits)
    ids = sorted(documents, key=int)
    print("observed:", len(ids), "documents, IDs", ids[:2], "...", ids[-2:],
          {(d["snapshot_ts"], d["updated_at"]) for d in documents.values()})
    return documents


@contextmanager
def _rank_2_refused(es, index):
    """Inside the block, Elasticsearch refuses only rank 2, in an HTTP 200 answer."""
    es.ingest.put_pipeline(id=index, processors=[
        {"fail": {"if": "ctx.rank == 2", "message": "synthetic failure"}}])
    try:
        es.indices.put_settings(index=index, settings={"index.default_pipeline": index})
        yield
    finally:
        # A pipeline in use cannot be deleted.
        es.indices.put_settings(index=index, settings={"index.default_pipeline": None})
        es.ingest.delete_pipeline(id=index)


class Radar:
    """A RadarJob that publishes to `index`. The clock gives 22:00:01, then 22:00:02, and so on."""

    def __init__(self, spark, es, index, seconds=0):
        self.spark = spark
        self.posts = []
        self.seconds = seconds
        self.job = RadarJob(lambda: spark.createDataFrame(self.posts, LIVE),
                            RadarWriter(es, index), self._clock)

    def _clock(self):
        self.seconds += 1
        return datetime(2026, 12, 27, 22, 0, self.seconds, tzinfo=timezone.utc)

    def poll(self, posts):
        self.posts = posts
        return self.job.run_once()


def test_each_list_replaces_the_previous_one(spark, es, index):
    """100, then 3, then 0 documents: the IDs are the ranks, and no old rank or value stays."""
    assert INDEX == "radar_posts"
    radar = Radar(spark, es, index)
    full, short = _posts("full", 101, T1), _posts("short", 3, T2)

    assert radar.poll(full[::-1]) is True
    first = _read(es, index)
    assert set(first) == {str(rank) for rank in range(1, 101)}
    assert all(set(source) == FIELDS for source in first.values())
    assert first == _expected(full[:100], "2026-12-27T22:00:01Z")

    # Elasticsearch reads both timestamps as UTC dates, not as text or numbers.
    for query in ({"updated_at": {"gte": "2026-12-27T22:00:01Z", "lte": "2026-12-27T22:00:01Z"}},
                  {"snapshot_ts": {"gte": "2026-12-27T22:00:00Z", "lt": "2026-12-27T22:00:01Z"}}):
        assert es.count(index=index, query={"range": query})["count"] == 100

    assert radar.poll(short) is True
    assert _read(es, index) == _expected(short, "2026-12-27T22:00:02Z")

    assert radar.poll([]) is True
    assert _read(es, index) == {}
    # Writing did not change the mapping.
    assert es.indices.get_mapping(index=index)[index]["mappings"] == MAPPING["mappings"]


def test_unchanged_snapshot_is_not_published_again(spark, es, index):
    radar = Radar(spark, es, index)
    posts = _posts("same", 2, T1)
    assert [radar.poll(posts), radar.poll(posts)] == [True, False]
    assert _read(es, index) == _expected(posts, "2026-12-27T22:00:01Z")
    assert [radar.poll([]), radar.poll([])] == [True, False]
    assert _read(es, index) == {}
    assert radar.seconds == 2  # one reading of the clock per publication


def test_restart_removes_what_an_earlier_run_left(spark, es, index):
    assert Radar(spark, es, index).poll(_posts("old", 5, T1)) is True
    assert len(_read(es, index)) == 5

    short = _posts("new", 2, T2)
    assert Radar(spark, es, index, seconds=10).poll(short) is True
    assert _read(es, index) == _expected(short, "2026-12-27T22:00:11Z")

    assert Radar(spark, es, index, seconds=20).poll([]) is True
    assert _read(es, index) == {}


def test_partial_failure_is_raised_and_the_retry_writes_the_whole_list(spark, es, index):
    """Elasticsearch refuses rank 2 in an HTTP 200 answer, then accepts the same list."""
    radar = Radar(spark, es, index)
    old, new = _posts("old", 4, T1), _posts("new", 3, T2)
    assert radar.poll(old) is True
    before = _expected(old, "2026-12-27T22:00:01Z")
    assert _read(es, index) == before

    with _rank_2_refused(es, index):
        with pytest.raises(PublicationError, match="1 operations failed: index rank 2: ") as error:
            radar.poll(new)
        print("raised:", error.value)
        # Known limitation: the index mixes both lists until the retry.
        partial = _expected(new, "2026-12-27T22:00:02Z")
        assert _read(es, index) == {"1": partial["1"], "2": before["2"], "3": partial["3"]}

    assert radar.poll(new) is True
    after = _read(es, index)
    assert after == _expected(new, "2026-12-27T22:00:03Z")
    assert {source["snapshot_ts"] for source in after.values()} == {_micros(T2)}
    assert radar.poll(new) is False


def test_empty_snapshot_clears_a_partial_failure_that_followed_an_empty_one(spark, es, index):
    """B-011-LEAD-001: the empty list is the last one published, but the index is not empty."""
    radar = Radar(spark, es, index)
    new = _posts("new", 3, T2)
    assert [radar.poll([]), radar.poll([])] == [True, False]
    assert _read(es, index) == {}

    with _rank_2_refused(es, index):
        with pytest.raises(PublicationError, match="1 operations failed: index rank 2: "):
            radar.poll(new)
    partial = _expected(new, "2026-12-27T22:00:02Z")
    assert _read(es, index) == {"1": partial["1"], "3": partial["3"]}

    assert radar.poll([]) is True
    assert _read(es, index) == {}
    # Once the index is clean, the unchanged empty snapshot is skipped again.
    assert radar.poll([]) is False
    assert radar.seconds == 3  # two empty publications and the failed one
    assert _read(es, index) == {}


def test_missing_index_is_refused_and_not_created(spark, es, name):
    radar = Radar(spark, es, name)
    posts = _posts("a", 1, T1)
    with pytest.raises(NotFoundError):
        radar.poll(posts)
    assert not es.indices.exists(index=name)

    es.indices.create(index=name, **MAPPING)
    assert radar.poll(posts) is True
    assert _read(es, name) == _expected(posts, "2026-12-27T22:00:02Z")


@pytest.mark.parametrize("part", ["dynamic", "properties"])
def test_index_with_another_mapping_is_refused_before_writing(spark, es, name, part):
    mapping = copy.deepcopy(MAPPING)
    if part == "dynamic":
        mapping["mappings"]["dynamic"] = "true"
    else:
        mapping["mappings"]["properties"]["updated_at"] = {"type": "keyword"}
    es.indices.create(index=name, **mapping)
    es.index(index=name, id="1", document={"rank": 1, "text": "kept"}, refresh=True)
    with pytest.raises(PublicationError, match=f"differs from radar_posts.json in '{part}'"):
        Radar(spark, es, name).poll(_posts("a", 2, T3))
    hits = es.search(index=name)["hits"]["hits"]
    assert [(hit["_id"], hit["_source"]) for hit in hits] == [("1", {"rank": 1, "text": "kept"})]


@pytest.mark.parametrize("ranks", [[2], [1, 1], range(1, 102)], ids=["gap", "twice", "101"])
def test_invalid_ranks_are_refused_before_writing(es, index, ranks):
    documents = [{"_id": str(rank), "_source": {"rank": rank}} for rank in ranks]
    with pytest.raises(ValueError, match="ranked 1 to N"):
        RadarWriter(es, index)(documents)
    assert es.count(index=index)["count"] == 0
