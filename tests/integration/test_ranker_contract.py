"""Run E's scoring API against B's live snapshot and expected radar ranking."""

import json
import unittest
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from ml.features import FEATURES
from ml.ranker import score

try:
    from speed import event_parser
    from speed.post_state import merge_events, recent_posts
except ModuleNotFoundError as error:
    if error.name not in {"speed", "speed.post_state"}:
        raise
    raise unittest.SkipTest("Requires Module B through B-005. See ml/README.md.") from error

# B can be on PYTHONPATH before its branch lands on master.
FIXTURES = Path(event_parser.__file__).resolve().parents[1] / "tests/fixtures/module_b"


def records(name):
    lines = (FIXTURES / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


class RadarContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        schemas = json.loads((FIXTURES / "schemas.json").read_text(encoding="utf-8"))
        cls.score_schema = StructType.fromJson(schemas["scores"])
        root = TemporaryDirectory()
        cls.addClassCleanup(root.cleanup)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("ranker-contract")
            .config("spark.sql.warehouse.dir", Path(root.name).as_uri())
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", 2)
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        posts = records("live_posts")
        for post in posts:
            for key in ("snapshot_ts", "created_at"):
                post[key] = datetime.fromisoformat(post[key])
            for repost in post["reposts"]:
                repost["ts"] = datetime.fromisoformat(repost["ts"])
        accounts = records("accounts")
        for account in accounts:
            account["computed_at"] = datetime.fromisoformat(account["computed_at"])
        live = cls.spark.createDataFrame(posts, StructType.fromJson(schemas["live_posts"]))
        cls.posts = live.select(*live.columns[:9])
        cls.accounts = cls.spark.createDataFrame(accounts, StructType.fromJson(schemas["accounts"]))

    def assert_baseline(self, posts):
        with TemporaryDirectory() as folder:
            scores = score(posts, self.accounts.limit(0), folder)
            self.assertEqual(scores.schema.simpleString(), self.score_schema.simpleString())
            rows = scores.orderBy(scores.score.desc(), "post_uri").collect()
        radar = [doc["_source"] for doc in records("radar_posts")]
        self.assertCountEqual([r.asDict() for r in rows], records("scores"))
        self.assertEqual([r.post_uri for r in rows], [r["post_uri"] for r in radar])
        self.assertEqual([r.score for r in rows], [r["score"] for r in radar])

    def test_missing_model_matches_b_scores_and_radar_order(self):
        self.assert_baseline(self.posts)

    def test_replaying_raw_events_preserves_scores_and_radar_order(self):
        lines = (FIXTURES / "raw_events.tsv").read_bytes().splitlines()
        raw = self.spark.createDataFrame(
            [(line.split(b"\t", 1)[1],) for line in lines], "value binary"
        )
        batch = event_parser.parse_events(raw)
        state = merge_events(None, batch).localCheckpoint()
        replay = merge_events(state, batch).localCheckpoint()
        for events in (state, replay):
            recent = recent_posts(events)
            live = recent.where("size(reposts) BETWEEN 1 AND 9")
            self.assert_baseline(live.select(*self.posts.columns))

    def test_model_with_full_and_projected_accounts(self):
        # Isolate the graph features. The second post's only reposter is missing
        # from D, and two of the first post's reposters share a community.
        weights = dict.fromkeys(FEATURES, 0.0)
        weights.update(max_reposter_pagerank=1.0, reposter_communities=1.0)
        model = {"intercept": 0.0, "weights": weights, "repost_window_minutes": 30}
        projected = self.accounts.select("did", "pagerank_pct", "community_name", "computed_at")
        with TemporaryDirectory() as folder:
            (Path(folder) / "model.json").write_text(json.dumps(model), encoding="utf-8")
            for accounts, expected in (
                (self.accounts, [101.5, 0.0, 100.5]),
                (projected, [99.5, 0.0, 99.5]),
            ):
                with self.subTest(columns=accounts.columns):
                    scores = score(self.posts, accounts, folder)
                    self.assertEqual(scores.schema, self.score_schema)
                    rows = scores.orderBy("post_uri").collect()
                    self.assertEqual([r.score for r in rows], expected)
