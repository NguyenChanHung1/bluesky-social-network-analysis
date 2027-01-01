"""Check serving/radar_transform.py and radar_job.py on synthetic snapshots.

Needs Spark, but no Delta table, Elasticsearch or network: reader, publisher and clock are fakes. Run inside the shared Spark image (see speed/README.md).

Choices recorded here, to verify with E at B-013: ties by post_uri ascending, first three reposters
in the order of `reposts`, short lists not padded, an empty snapshot clears the list once.
"""
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from serving.radar_job import RadarJob
from serving.radar_transform import rank_fallback

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "module_b"
SCHEMAS = json.loads((FIXTURES / "schemas.json").read_text(encoding="utf-8"))
LIVE = StructType.fromJson(SCHEMAS["live_posts"])
RADAR = StructType.fromJson(SCHEMAS["radar_posts"])
FIELDS = ["rank", "post_uri", "post_url", "text", "author_did", "created_at", "score",
          "reposts_now", "reposts_30m", "community_name", "top_reposters", "snapshot_ts",
          "updated_at"]
AUTHOR = "did:plc:synthauthor"
T1 = datetime(2026, 12, 27, 22, 0, tzinfo=timezone.utc)
T2 = T1 + timedelta(minutes=5)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-radar-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


# --- Snapshots and fakes ---------------------------------------------------------------------------

def _uri(key, author=AUTHOR):
    return f"at://{author}/app.bsky.feed.post/{key}"


def _post(key, recent, old=0, snapshot=T1, author=AUTHOR):
    """A post with `old` reposts 40 minutes before the snapshot and `recent` ones 1 minute before."""
    ages = [40] * old + [1] * recent
    return {
        "snapshot_ts": snapshot, "post_uri": _uri(key, author), "author_did": author,
        "created_at": snapshot - timedelta(hours=1), "lang": "en", "text_length": len(key),
        "is_reply": False, "is_quote": False,
        "reposts": [{"did": f"did:plc:synthfan{n}", "ts": snapshot - timedelta(minutes=age),
                     "via_did": None} for n, age in enumerate(ages, 1)],
        "text": key, "reposts_now": old + recent, "reposts_30m": recent}


def _frame(spark, posts):
    return spark.createDataFrame(posts, LIVE)


def _candidates(count, snapshot=T1):
    """`count` posts in the expected order, best first.

    About ten posts share each rate, from 9 down to 0. A higher rate has a later address, so that
    sorting by address alone gives another order.
    """
    rates = [9 - index * 10 // count for index in range(count)]
    return [_post(f"{rate}x{index:03d}", rate, old=0 if rate else 1, snapshot=snapshot)
            for index, rate in enumerate(rates)]


def _shuffled(posts, seed):
    return random.Random(seed).sample(posts, len(posts))


class Harness:
    """A job with a snapshot to set, an index to look at, and a clock that moves at each reading."""

    def __init__(self, spark):
        self.spark = spark
        self.posts = []
        self.index = None  # documents of the current list; None before the first publication
        self.publications = 0
        self.fail = False
        self.now = datetime(2026, 12, 27, 22, 0, 7, tzinfo=timezone.utc)
        self.job = RadarJob(lambda: _frame(spark, self.posts), self._publish, self._clock)

    def _publish(self, documents):
        if self.fail:
            raise ConnectionError("synthetic failure")
        self.index = documents
        self.publications += 1

    def _clock(self):
        moment, self.now = self.now, self.now + timedelta(seconds=1)
        return moment

    def poll(self, posts):
        self.posts = posts
        published = self.job.run_once()
        print("observed:", published, self.publications, self.uris()[:3], len(self.index))
        return published

    def uris(self):
        return [document["_source"]["post_uri"] for document in self.index]


@pytest.fixture
def radar(spark):
    return Harness(spark)


# --- Ranking ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("seed", [1, 2])
def test_101_candidates_give_the_best_100_in_order(spark, seed):
    candidates = _candidates(101)
    expected = [post["post_uri"] for post in candidates]
    # The limit falls inside a tie: the last post kept and the one left out have the same score.
    assert candidates[99]["reposts_30m"] == candidates[100]["reposts_30m"] == 0
    assert expected != sorted(expected)

    frame = _frame(spark, _shuffled(candidates, seed)).repartition(4)
    rows = rank_fallback(frame).collect()
    observed = [row.post_uri for row in rows]
    print("observed:", observed[:2], observed[-2:], "left out:", set(expected) - set(observed))
    assert observed == expected[:100]
    assert [row["rank"] for row in rows] == list(range(1, 101))
    assert [row.score for row in rows] == [float(p["reposts_30m"]) for p in candidates[:100]]


def test_ties_are_ordered_by_address(spark):
    posts = [_post(key, 2) for key in ("c", "a", "d", "b")]
    for order in (posts, posts[::-1]):
        rows = rank_fallback(_frame(spark, order)).collect()
        assert [(row["rank"], row.post_uri) for row in rows] == [
            (1, _uri("a")), (2, _uri("b")), (3, _uri("c")), (4, _uri("d"))]


def test_score_is_the_recent_rate_not_the_total(spark):
    posts = [_post("many-old", 1, old=8), _post("none-recent", 0, old=9), _post("rising", 2)]
    rows = rank_fallback(_frame(spark, posts)).collect()
    assert [(row.text, row.score, row.reposts_now) for row in rows] == [
        ("rising", 2.0, 2), ("many-old", 1.0, 9), ("none-recent", 0.0, 9)]


@pytest.mark.parametrize("count", [0, 1, 99, 100])
def test_short_lists_are_not_padded(spark, count):
    candidates = _candidates(count) if count else []
    rows = rank_fallback(_frame(spark, _shuffled(candidates, 3))).collect()
    assert [(row["rank"], row.post_uri) for row in rows] == [
        (rank, post["post_uri"]) for rank, post in enumerate(candidates, 1)]


# --- Fields ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("posts", [[], [_post("a", 1)]], ids=["empty", "one"])
def test_columns_and_types_are_those_of_the_contract(spark, posts):
    contract = [(field.name, field.dataType.simpleString()) for field in RADAR.fields]
    assert [name for name, _ in contract] == FIELDS
    observed = rank_fallback(_frame(spark, posts)).dtypes
    print("observed:", observed)
    # The job adds updated_at when it publishes.
    assert [*observed, ("updated_at", "timestamp")] == contract


@pytest.mark.parametrize("author", ["did:plc:synthauthor", "did:web:synth.example.com"])
def test_url_uses_the_whole_did_and_the_record_key(spark, author):
    [row] = rank_fallback(_frame(spark, [_post("3n5ogfuat3s2s", 1, author=author)])).collect()
    assert row.post_url == f"https://bsky.app/profile/{author}/post/3n5ogfuat3s2s"


def test_without_accounts_community_is_null_and_reposters_keep_their_order(spark):
    posts = [_post("five", 5), _post("two", 2)]
    # Accounts in the opposite order of their names, to see that the order of `reposts` decides.
    for post in posts:
        for repost, number in zip(post["reposts"], (9, 8, 7, 6, 5)):
            repost["did"] = f"did:plc:synthfan{number}"
    rows = rank_fallback(_frame(spark, posts)).collect()
    fan = "did:plc:synthfan"
    assert [(row.community_name, row.top_reposters) for row in rows] == [
        (None, [f"{fan}9", f"{fan}8", f"{fan}7"]), (None, [f"{fan}9", f"{fan}8"])]


def test_published_document_has_exactly_the_plan_fields(radar):
    post = _post("a", 2, snapshot=T1 + timedelta(microseconds=51376))
    assert radar.poll([post]) is True
    assert radar.index == [{"_id": "1", "_source": {
        "rank": 1, "post_uri": _uri("a"),
        "post_url": "https://bsky.app/profile/did:plc:synthauthor/post/a",
        "text": "a", "author_did": AUTHOR, "created_at": "2026-12-27T21:00:00.051376Z",
        "score": 2.0, "reposts_now": 2, "reposts_30m": 2, "community_name": None,
        "top_reposters": ["did:plc:synthfan1", "did:plc:synthfan2"],
        "snapshot_ts": "2026-12-27T22:00:00.051376Z", "updated_at": "2026-12-27T22:00:07Z"}}]
    assert list(radar.index[0]["_source"]) == FIELDS
    json.dumps(radar.index)  # plain values only


def test_shared_fixture_gives_its_radar_posts(spark):
    """The shared radar_posts use accounts, so the two fields that need them are replaced here."""
    live = spark.read.schema(LIVE).json(str(FIXTURES / "live_posts.jsonl"))
    lines = (FIXTURES / "radar_posts.jsonl").read_text(encoding="utf-8").splitlines()
    expected = [json.loads(line) for line in lines]
    reposters = [["did:plc:synthreposter1", "did:plc:synthreposter2", "did:plc:synthreposter4"],
                 ["did:plc:synthreposter3"], ["did:plc:synthreposter1"]]
    for document, dids in zip(expected, reposters, strict=True):
        document["_source"] |= {"community_name": None, "top_reposters": dids}
    observed = []
    job = RadarJob(lambda: live, observed.extend,
                   lambda: datetime(2026, 12, 27, 22, 0, 7, tzinfo=timezone.utc))
    assert job.run_once() is True
    assert observed == expected


# --- When to publish -------------------------------------------------------------------------------

def test_unchanged_snapshot_is_published_once(radar):
    first, second = _candidates(101), _candidates(101, snapshot=T2)
    counts = []
    for posts in (first, _shuffled(first, 4), second, second):
        radar.poll(posts)
        counts.append((radar.publications, radar.index[0]["_source"]["snapshot_ts"],
                       radar.index[0]["_source"]["updated_at"]))
    print("observed:", counts)
    old = (1, "2026-12-27T22:00:00Z", "2026-12-27T22:00:07Z")
    new = (2, "2026-12-27T22:05:00Z", "2026-12-27T22:00:08Z")
    assert counts == [old, old, new, new]


def test_new_snapshot_with_the_same_posts_is_published(radar):
    assert radar.poll([_post("a", 1)]) is True
    assert radar.poll([_post("a", 1, snapshot=T1 + timedelta(microseconds=1))]) is True
    assert radar.index[0]["_source"]["snapshot_ts"] == "2026-12-27T22:00:00.000001Z"


def test_each_list_replaces_the_previous_one(radar):
    """Full, short, empty, empty again, then short: no old rank stays, and empty clears once."""
    full, short = _candidates(101), [_post("b", 1, snapshot=T2), _post("a", 3, snapshot=T2)]
    later = [_post("c", 1, snapshot=T2 + timedelta(minutes=5))]
    observed = []
    for posts in (full, short, [], [], later):
        published = radar.poll(posts)
        observed.append((published, radar.publications, [doc["_id"] for doc in radar.index]))
    ids = [str(rank) for rank in range(1, 101)]
    assert observed == [(True, 1, ids), (True, 2, ["1", "2"]), (True, 3, []), (False, 3, []),
                        (True, 4, ["1"])]
    assert radar.uris() == [_uri("c")]


def test_empty_first_snapshot_clears_what_an_earlier_run_left(radar):
    assert [radar.poll([]), radar.poll([])] == [True, False]
    assert (radar.index, radar.publications) == ([], 1)


@pytest.mark.parametrize("posts", [[], [_post("new", 1, snapshot=T2)]], ids=["empty", "one"])
def test_failed_publication_is_tried_again(radar, posts):
    radar.poll([_post("old", 1)])
    radar.fail = True
    for _ in range(2):
        with pytest.raises(ConnectionError):
            radar.poll(posts)
        assert (radar.uris(), radar.publications) == ([_uri("old")], 1)
    radar.fail = False
    assert [radar.poll(posts), radar.poll(posts)] == [True, False]
    assert (radar.uris(), radar.publications) == ([post["post_uri"] for post in posts], 2)
    # The time of the publication that succeeded, not of the first attempt.
    assert {doc["_source"]["updated_at"] for doc in radar.index} \
        == ({"2026-12-27T22:00:10Z"} if posts else set())
