"""Check how the radar job uses the accounts of D and the score() of E, on synthetic data.

Needs Spark, but no Delta table, model, Elasticsearch or network: readers, scorer, publisher and clock
are fakes, and model folders are empty folders in tmp_path. Run inside the shared Spark image (see
speed/README.md). The real accounts and model are checked at B-013.

Choices recorded here, to verify with D and E at B-013: ties of community and PageRank go to the
earliest repost, unknown accounts come last, and bad scores publish nothing.
"""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from serving import radar_job
from serving.radar_job import RadarJob, latest_model_dir
from serving.radar_transform import attach_scores

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "module_b"
SCHEMAS = json.loads((FIXTURES / "schemas.json").read_text(encoding="utf-8"))
LIVE = StructType.fromJson(SCHEMAS["live_posts"])
ACCOUNTS = StructType.fromJson(SCHEMAS["accounts"])
NINE = ["snapshot_ts", "post_uri", "author_did", "created_at", "lang", "text_length", "is_reply",
        "is_quote", "reposts"]
AUTHOR = "did:plc:synthauthor"
T1 = datetime(2026, 12, 27, 22, 0, tzinfo=timezone.utc)
T2 = T1 + timedelta(minutes=5)
OLD = datetime(2026, 12, 26, 4, 0, tzinfo=timezone.utc)
NEW = datetime(2026, 12, 27, 4, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("b-scoring-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


# --- Synthetic data and fakes ----------------------------------------------------------------------

def _uri(key):
    return f"at://{AUTHOR}/app.bsky.feed.post/{key}"


def _did(name):
    return f"did:plc:synth{name}"


def _post(key, reposters=("x",), recent=None, snapshot=T1):
    """A post reposted by `reposters`, oldest first, one minute apart.

    Only the last `recent` reposts (default: all) are in the last 30 minutes; the others are 40
    minutes older. The row is checked against the live_posts contract of PLAN.md.
    """
    count = len(reposters)
    recent = count if recent is None else recent
    ages = [count - n + (40 if n < count - recent else 0) for n in range(count)]
    post = {
        "snapshot_ts": snapshot, "post_uri": _uri(key), "author_did": AUTHOR,
        "created_at": snapshot - timedelta(hours=1), "lang": "en", "text_length": len(key),
        "is_reply": False, "is_quote": False,
        "reposts": [{"did": _did(name), "ts": snapshot - timedelta(minutes=age),
                     "via_did": None} for name, age in zip(reposters, ages, strict=True)],
        "text": key, "reposts_now": count, "reposts_30m": recent}
    _check_live_post(post)
    return post


def _check_live_post(post):
    """Fail if the counts, order or times of a synthetic post contradict its `reposts`."""
    times = [repost["ts"] for repost in post["reposts"]]
    start = post["snapshot_ts"] - timedelta(minutes=30)  # excluded, as in speed/aggregation.py
    assert 1 <= len(times) <= 9 and post["reposts_now"] == len(times)
    assert post["reposts_30m"] == sum(start < ts <= post["snapshot_ts"] for ts in times)
    assert times == sorted(times)
    assert post["snapshot_ts"] - timedelta(hours=3) <= post["created_at"] <= times[0]
    assert times[-1] <= post["snapshot_ts"]


def _account(name, pagerank, community=None, computed_at=NEW):
    return {"did": _did(name), "pagerank_pct": float(pagerank), "spread_count": 0,
            "community_id": "1", "community_name": community, "is_kol": False,
            "computed_at": computed_at}


class Harness:
    """A job whose inputs can be changed between polls, and which records the calls it makes."""

    def __init__(self, spark, model_root):
        self.spark = spark
        self.model_root = model_root
        self.posts = []
        self.accounts = None  # None: D has not written the table yet
        self.scores = {}  # score by post key
        self.make_scores = None  # builds another result than `scores`
        self.fail_publish = False
        self.account_reads = 0
        self.calls = []
        self.index = None
        self.job = RadarJob(
            lambda: spark.createDataFrame(self.posts, LIVE), self._publish,
            lambda: datetime(2026, 12, 27, 22, 0, 7, tzinfo=timezone.utc),
            read_accounts=self._read_accounts, score=self._score, model_root=model_root)

    def add_model(self, day):
        (self.model_root / day).mkdir(parents=True)

    def _read_accounts(self):
        self.account_reads += 1
        if self.accounts is None:
            return None
        return self.spark.createDataFrame(self.accounts, ACCOUNTS)

    def _score(self, posts, accounts, model_dir):
        self.calls.append({
            "columns": posts.columns, "types": posts.dtypes, "model_dir": model_dir,
            "posts": sorted(row.post_uri for row in posts.collect()),
            "account_types": accounts.dtypes,
            "accounts": sorted((row.did, row.pagerank_pct) for row in accounts.collect())})
        if self.make_scores:
            return self.make_scores(posts)
        return self.spark.createDataFrame(
            [(_uri(key), score) for key, score in self.scores.items()],
            "post_uri string, score double")

    def _publish(self, documents):
        if self.fail_publish:
            raise ConnectionError("synthetic failure")
        self.index = documents

    def poll(self, posts):
        self.posts = posts
        published = self.job.run_once()
        print("observed:", published, len(self.calls), self.rows("score")[:3])
        return published

    def rows(self, *fields):
        """(post key, then `fields`) of each document published, best first."""
        return [(doc["_source"]["text"], *(doc["_source"][field] for field in fields))
                for doc in self.index]


@pytest.fixture
def radar(spark, tmp_path):
    return Harness(spark, tmp_path / "post_ranker")


@pytest.fixture
def scored(radar):
    radar.add_model("2026-12-27")
    return radar


def _names(*names):
    return [_did(name) for name in names]


# --- The synthetic posts themselves ----------------------------------------------------------------

@pytest.mark.parametrize(("reposters", "recent", "ages"), [
    (("x",), 0, [41]),  # candidate 100 of the limit test
    (("r1", "g1", "r2"), 1, [43, 42, 1]),  # "slow" of the test without a model
    (("r1", "g1", "r2"), None, [3, 2, 1]),
    (tuple("abcdefghi"), 0, [49, 48, 47, 46, 45, 44, 43, 42, 41]),
])
def test_synthetic_reposts_agree_with_the_declared_rate(reposters, recent, ages):
    """Regression for B010-F01: reposts_30m was declared without moving the reposts."""
    post = _post("a", reposters, recent=recent)
    observed = [(T1 - repost["ts"]) // timedelta(minutes=1) for repost in post["reposts"]]
    assert observed == ages
    assert post["reposts_30m"] == sum(age < 30 for age in observed)
    assert [repost["did"] for repost in post["reposts"]] == _names(*reposters)


@pytest.mark.parametrize(("reposters", "declared"), [(("x",), 0), (("r1", "g1", "r2"), 1)])
def test_a_rate_that_contradicts_the_reposts_is_refused(reposters, declared):
    """The two inconsistent rows of B010-F01."""
    post = _post("a", reposters) | {"reposts_30m": declared}
    with pytest.raises(AssertionError):
        _check_live_post(post)


# --- Inputs given to score() -----------------------------------------------------------------------

def test_score_gets_nine_columns_latest_accounts_and_latest_model(radar):
    for day in ("2026-12-26", "2026-12-27", "2025-12-31"):
        radar.add_model(day)
    # Newest first, so that taking the last rows would give the old version.
    radar.accounts = [_account("x", 90, "new"), _account("y", 0),
                      _account("x", 5, "old", OLD), _account("gone", 100, "old", OLD)]
    radar.scores = {"a": 0.25, "b": 0.75}
    assert radar.poll([_post("a", ("gone", "x")), _post("b", ("gone",))]) is True

    [call] = radar.calls
    print("observed call:", call)
    assert call["columns"] == NINE == LIVE.names[:9]
    assert call["types"] == [(f.name, f.dataType.simpleString()) for f in LIVE.fields[:9]]
    assert call["posts"] == [_uri("a"), _uri("b")]
    assert call["model_dir"] == str(radar.model_root / "2026-12-27")
    assert call["account_types"] == [(f.name, f.dataType.simpleString()) for f in ACCOUNTS.fields]
    assert call["accounts"] == [(_did("x"), 90.0), (_did("y"), 0.0)]
    # "gone" is only in the old version: unknown now, so without community and after "x".
    assert radar.rows("score", "community_name", "top_reposters") == [
        ("b", 0.75, None, _names("gone")), ("a", 0.25, "new", _names("x", "gone"))]


def test_next_snapshot_uses_the_versions_that_arrived_meanwhile(radar):
    radar.add_model("2026-12-26")
    radar.accounts = [_account("x", 5, "old", OLD)]
    radar.scores = {"a": 1.0}
    radar.poll([_post("a")])
    radar.add_model("2026-12-27")
    radar.accounts.append(_account("x", 90, "new"))
    assert radar.poll([_post("a")]) is False  # same snapshot: nothing is read or scored
    assert (len(radar.calls), radar.account_reads) == (1, 1)
    assert radar.poll([_post("a", snapshot=T2)]) is True
    assert [Path(call["model_dir"]).name for call in radar.calls] == ["2026-12-26", "2026-12-27"]
    assert [call["accounts"] for call in radar.calls] == [[(_did("x"), 5.0)], [(_did("x"), 90.0)]]
    assert radar.rows("community_name") == [("a", "new")]


def test_model_folder_ignores_what_is_not_a_day(tmp_path):
    assert latest_model_dir(None) is None
    assert latest_model_dir(tmp_path / "absent") is None
    assert latest_model_dir(tmp_path) is None
    for name in ("latest", "2027-02-30", "2027-13-01", "20271231", "2027-1-1", "2027-12-31.tmp"):
        (tmp_path / name).mkdir()
    (tmp_path / "2027-12-30").write_text("a file")
    assert latest_model_dir(tmp_path) is None
    for name in ("2026-12-27", "2026-12-26"):
        (tmp_path / name).mkdir()
    assert latest_model_dir(tmp_path) == latest_model_dir(str(tmp_path)) \
        == str(tmp_path / "2026-12-27")


# --- Ranking by score ------------------------------------------------------------------------------

def test_all_posts_are_scored_before_the_limit(scored):
    """The model prefers the posts that reposts_30m puts last, including the one it leaves out."""
    keys = [f"{number:03d}" for number in range(101)]
    posts = [_post(key, recent=1 if key != "100" else 0) for key in keys]
    scored.scores = {key: float(number) for number, key in enumerate(keys)}
    scored.poll(posts)
    assert scored.calls[0]["posts"] == [_uri(key) for key in keys]
    assert scored.rows("rank", "score") == [
        (key, rank, float(int(key))) for rank, key in enumerate(reversed(keys[1:]), 1)]


def test_equal_scores_are_ordered_by_address_and_can_be_negative(scored):
    scored.scores = {"c": -1.5, "b": 0.0, "d": -1.5, "a": -2.0}
    scored.poll([_post(key) for key in "dcba"])
    assert scored.rows("score") == [("b", 0.0), ("c", -1.5), ("d", -1.5), ("a", -2.0)]


def test_scores_are_computed_once(spark, scored):
    """The values checked are the values ranked: Spark must not evaluate score() a second time."""
    evaluated = spark.sparkContext.accumulator(0)

    def evaluate(_uri):
        evaluated.add(1)
        return 1.0

    evaluate = F.udf(evaluate, "double").asNondeterministic()
    scored.make_scores = lambda posts: posts.select("post_uri", evaluate("post_uri").alias("score"))
    scored.poll([_post(key) for key in "abc"])
    assert (evaluated.value, scored.rows("score")) == (3, [("a", 1.0), ("b", 1.0), ("c", 1.0)])


def test_attach_scores_adds_only_the_score_of_each_post(spark):
    """Regression for B010-F02: this join belongs to radar_transform.py."""
    posts = spark.createDataFrame([_post("a"), _post("b")], LIVE)
    scored = attach_scores(posts, [Row(post_uri=_uri("b"), score=2.0),
                                   Row(post_uri=_uri("a"), score=-1.0)])
    assert sorted(scored.dtypes) == sorted([*posts.dtypes, ("score", "double")])
    observed = sorted((row.text, row.reposts_now, row.score) for row in scored.collect())
    assert observed == [("a", 1, -1.0), ("b", 1, 2.0)]


def test_job_gives_the_checked_rows_to_attach_scores(scored, monkeypatch):
    """Regression for B010-F02: the job delegates the join, and ranks what it returns."""
    steps = []

    def check(post_uris, rows):
        steps.append(("check", sorted(post_uris), rows))

    def attach(posts, rows):
        steps.append(("attach", posts.columns, rows))
        return attach_scores(posts, rows).withColumn("score", F.col("score") * 10)

    monkeypatch.setattr(radar_job, "check_scores", check)
    monkeypatch.setattr(radar_job, "attach_scores", attach)
    scored.scores = {"a": 1.0, "b": 2.0}
    scored.poll([_post("a"), _post("b")])

    [checked, attached] = steps
    assert checked[:2] == ("check", [_uri("a"), _uri("b")])
    assert attached[:2] == ("attach", LIVE.names)
    assert attached[2] is checked[2]  # the same collected rows, not a second evaluation
    assert scored.rows("score") == [("b", 20.0), ("a", 10.0)]


# --- Community and reposters -----------------------------------------------------------------------

COMMUNITIES = [_account("r1", 10, "red"), _account("r2", 20, "red"), _account("b1", 30, "blue"),
               _account("b2", 40, "blue"), _account("g1", 99, "green"), _account("n1", 50),
               _account("n2", 60), _account("n3", 70), _account("zero", 0, "red")]


@pytest.mark.parametrize(("reposters", "community", "top"), [
    (("g1", "r1", "r2"), "red", ("g1", "r2", "r1")),  # most common, not the best account's
    (("b1", "r1", "r2", "b2"), "blue", ("b2", "b1", "r2")),  # tie: earliest repost
    (("r1", "b1", "b2", "r2"), "red", ("b2", "b1", "r2")),
    (("n1", "n2", "n3", "g1"), "green", ("g1", "n3", "n2")),  # no name: not a community
    (("n1", "n2"), None, ("n2", "n1")),
    (("u1", "u2", "zero"), "red", ("zero", "u1", "u2")),  # 0 is known, and before unknown
    (("u2", "u1", "u4", "u3"), None, ("u2", "u1", "u4")),
])
def test_modal_community_and_top_reposters(radar, reposters, community, top):
    radar.accounts = COMMUNITIES
    radar.poll([_post("a", reposters)])
    assert radar.rows("community_name", "top_reposters") == [("a", community, _names(*top))]


def test_post_without_reposts_is_kept_with_an_empty_list(radar):
    """Outside the live_posts contract (1 to 9 reposts) on purpose: the join must keep the post."""
    radar.accounts = COMMUNITIES
    radar.poll([_post("a") | {"reposts": [], "reposts_now": 0, "reposts_30m": 0}])
    assert radar.rows("score", "community_name", "top_reposters") == [("a", 0.0, None, [])]


def test_equal_pagerank_goes_to_the_earliest_repost(radar):
    radar.accounts = [_account(name, 50) for name in "abcd"]
    radar.poll([_post("p", ("d", "b", "a", "c"))])
    assert radar.rows("top_reposters") == [("p", _names("d", "b", "a"))]


def test_each_post_has_its_own_reposters(radar):
    radar.accounts = COMMUNITIES
    radar.poll([_post("one", ("r1", "b1", "r2")), _post("two", ("b1", "b2")), _post("three", ("u",))])
    assert radar.rows("community_name", "top_reposters") == [
        ("one", "red", _names("b1", "r2", "r1")), ("two", "blue", _names("b2", "b1")),
        ("three", None, _names("u"))]


def test_shared_fixture_gives_exactly_its_radar_posts(spark, tmp_path):
    (tmp_path / "2026-12-27").mkdir()

    def read(name, schema):
        return spark.read.schema(StructType.fromJson(SCHEMAS[schema])).json(str(FIXTURES / name))

    lines = (FIXTURES / "radar_posts.jsonl").read_text(encoding="utf-8").splitlines()
    observed = []
    job = RadarJob(lambda: read("live_posts.jsonl", "live_posts"), observed.extend,
                   lambda: datetime(2026, 12, 27, 22, 0, 7, tzinfo=timezone.utc),
                   read_accounts=lambda: read("accounts.jsonl", "accounts"),
                   score=lambda *_: read("scores.jsonl", "scores"), model_root=tmp_path)
    assert job.run_once() is True
    assert observed == [json.loads(line) for line in lines]


# --- Missing inputs --------------------------------------------------------------------------------

@pytest.mark.parametrize("accounts", [None, []], ids=["absent", "empty"])
def test_without_accounts_score_gets_a_typed_empty_table(scored, accounts):
    scored.accounts = accounts
    scored.scores = {"a": 1.0, "b": 2.0}
    scored.poll([_post("a", ("x", "y")), _post("b")])
    [call] = scored.calls
    assert call["accounts"] == []
    assert call["account_types"] == [(f.name, f.dataType.simpleString()) for f in ACCOUNTS.fields]
    assert scored.rows("score", "community_name", "top_reposters") == [
        ("b", 2.0, None, _names("x")), ("a", 1.0, None, _names("x", "y"))]


def test_without_a_model_the_rate_is_the_score_and_accounts_are_still_used(radar):
    radar.accounts = COMMUNITIES
    radar.poll([_post("slow", ("r1", "g1", "r2"), recent=1), _post("fast", ("b1", "b2"))])
    assert radar.calls == []
    assert radar.rows("score", "community_name", "top_reposters") == [
        ("fast", 2.0, "blue", _names("b2", "b1")), ("slow", 1.0, "red", _names("g1", "r2", "r1"))]


def test_without_a_scorer_the_rate_is_the_score(spark, tmp_path):
    (tmp_path / "2026-12-27").mkdir()
    observed = []
    job = RadarJob(lambda: spark.createDataFrame([_post("a", ("r1", "r2"))], LIVE), observed.extend,
                   read_accounts=lambda: spark.createDataFrame(COMMUNITIES, ACCOUNTS),
                   model_root=tmp_path)
    assert job.run_once() is True
    [document] = observed
    assert (document["_source"]["score"], document["_source"]["community_name"]) == (2.0, "red")


def test_empty_snapshot_clears_the_list_without_calling_score(scored):
    scored.scores = {"a": 1.0}
    scored.poll([_post("a")])
    assert [scored.poll([]), scored.poll([])] == [True, False]
    assert (scored.index, len(scored.calls), scored.account_reads) == ([], 1, 1)


# --- Results that break the contract ---------------------------------------------------------------

GOOD = "post_uri string, score double"
A, B, C = _uri("a"), _uri("b"), _uri("c")
INVALID = {
    "no post_uri": ("uri string, score double", [(A, 1.0), (B, 2.0)]),
    "no score": ("post_uri string, value double", [(A, 1.0), (B, 2.0)]),
    "float": ("post_uri string, score float", [(A, 1.0), (B, 2.0)]),
    "integer": ("post_uri string, score int", [(A, 1), (B, 2)]),
    "text": ("post_uri string, score string", [(A, "1"), (B, "2")]),
    "numeric post_uri": ("post_uri bigint, score double", [(1, 1.0), (2, 2.0)]),
    "null score": (GOOD, [(A, 1.0), (B, None)]),
    "nan": (GOOD, [(A, 1.0), (B, float("nan"))]),
    "infinity": (GOOD, [(A, 1.0), (B, float("inf"))]),
    "minus infinity": (GOOD, [(A, 1.0), (B, float("-inf"))]),
    "null post_uri": (GOOD, [(A, 1.0), (None, 2.0)]),
    "no row": (GOOD, []),
    "missing": (GOOD, [(A, 1.0)]),
    "extra": (GOOD, [(A, 1.0), (B, 2.0), (C, 3.0)]),
    "substituted": (GOOD, [(A, 1.0), (C, 2.0)]),
    "duplicate": (GOOD, [(A, 1.0), (B, 2.0), (B, 2.0)]),
    "duplicate instead of another": (GOOD, [(A, 1.0), (A, 2.0)]),
}


@pytest.mark.parametrize("case", INVALID)
def test_invalid_scores_publish_nothing_until_they_are_right(spark, scored, case):
    schema, rows = INVALID[case]
    scored.scores = {"old": 1.0}
    scored.poll([_post("old")])
    before = scored.index

    scored.make_scores = lambda _posts: spark.createDataFrame(rows, schema)
    posts = [_post("a", snapshot=T2), _post("b", snapshot=T2)]
    with pytest.raises(ValueError, match=r"score\(\)") as error:
        scored.poll(posts)
    print("observed:", error.value)
    assert scored.index is before

    scored.make_scores, scored.scores = None, {"a": 1.0, "b": 2.0}
    assert [scored.poll(posts), scored.poll(posts)] == [True, False]
    assert (scored.rows("score"), len(scored.calls)) == ([("b", 2.0), ("a", 1.0)], 3)


def test_failed_publication_is_tried_again_with_the_scores(scored):
    scored.scores = {"a": 1.0, "b": 2.0}
    posts = [_post("a"), _post("b")]
    scored.fail_publish = True
    with pytest.raises(ConnectionError):
        scored.poll(posts)
    assert scored.index is None
    scored.fail_publish = False
    assert [scored.poll(posts), scored.poll(posts)] == [True, False]
    # One call per attempt, and none once the snapshot is published.
    assert (scored.rows("score"), len(scored.calls)) == ([("b", 2.0), ("a", 1.0)], 2)


# --- Caches ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("caller_caches", [True, False], ids=["caller caches", "no cache"])
@pytest.mark.parametrize("fails", [True, False], ids=["scorer fails", "scorer succeeds"])
def test_caches_of_the_job_are_released_and_those_of_the_caller_kept(
        spark, tmp_path, caller_caches, fails):
    (tmp_path / "2026-12-27").mkdir()
    posts = spark.createDataFrame([_post("a")], LIVE)
    accounts = spark.createDataFrame([_account("x", 1, "red")], ACCOUNTS)
    during, published = [], []

    def cached():
        """Identifiers, not a count: Spark may drop an old cache of another test meanwhile."""
        return set(spark.sparkContext._jsc.getPersistentRDDs())

    def score(given, given_accounts, _model_dir):
        given.count(), given_accounts.count()
        during.append(cached())
        if fails:
            raise RuntimeError("synthetic scorer failure")
        return given.select("post_uri", F.lit(1.0).alias("score"))

    others = cached()
    try:
        if caller_caches:
            posts.persist().count(), accounts.persist().count()
        before = cached()
        callers = before - others
        assert len(callers) == (2 if caller_caches else 0)

        job = RadarJob(lambda: posts, published.append, read_accounts=lambda: accounts,
                       score=score, model_root=tmp_path)
        if fails:
            with pytest.raises(RuntimeError, match="synthetic scorer failure"):
                job.run_once()
        else:
            assert job.run_once() is True
        after = cached()
        print("observed caches:", callers, during, after)

        assert len(published) == (0 if fails else 1)
        [inside] = during
        # The latest accounts, and the posts unless the caller has them cached already.
        assert len(inside - before) == (1 if caller_caches else 2)
        assert callers <= inside and callers <= after
        assert after - before == set()
        for frame in (posts, accounts):
            assert frame.storageLevel.useMemory is caller_caches
    finally:
        posts.unpersist()
        accounts.unpersist()
