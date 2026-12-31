"""Run E's scoring API against B's live snapshot and expected radar ranking."""

import json
import math
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from ml.features import FEATURES
from ml.ranker import score
from ml.train import fit, publish_model

try:
    from serving.radar_job import RadarJob
    from speed import event_parser
    from speed.aggregation import live_posts
    from speed.post_state import merge_events
except ModuleNotFoundError as error:
    if error.name not in {"serving.radar_job", "speed", "speed.aggregation", "speed.post_state"}:
        raise
    raise unittest.SkipTest("Requires Module B through B-012. See ml/README.md.") from error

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

    def test_replay_and_model_rollout_through_radar_job(self):
        lines = (FIXTURES / "raw_events.tsv").read_bytes().splitlines()
        raw = self.spark.createDataFrame(
            [(line.split(b"\t", 1)[1],) for line in lines], "value binary"
        )
        batch = event_parser.parse_events(raw)
        state = merge_events(None, batch).localCheckpoint()
        replay = merge_events(state, batch).localCheckpoint()
        live = live_posts(state).localCheckpoint()
        expected = records("radar_posts")
        updated = datetime.fromisoformat(expected[0]["_source"]["updated_at"])
        published = []
        with TemporaryDirectory() as folder:
            lake = Path(folder)
            job = RadarJob(
                read_posts=lambda: live,
                publish=published.append,
                clock=lambda: updated,
                read_accounts=lambda: self.accounts,
                score=score,
                model_root=lake / "models/post_ranker",
            )
            # No model yet. Compare all 13 fields, document IDs and ranks with B.
            self.assertTrue(job.run_once())
            self.assertEqual(published, [expected])
            live = live_posts(replay).localCheckpoint()
            self.assert_baseline(live.select(*self.posts.columns))
            self.assertFalse(job.run_once())

            # Learn one controlled signal independently of the live fixture. The
            # only quote should move from last to first on the next snapshot.
            training = self.spark.range(8).select(
                *[F.lit(0.0).alias(name) for name in FEATURES if name != "is_quote"],
                (F.col("id") % 2).alias("is_quote"),
                (F.col("id") % 2 == 1).alias("spread_widely"),
            )
            model = fit(training, 30)
            publish_model(lake, date(2026, 12, 27), model)
            updated += timedelta(minutes=5)
            live = live.withColumn("snapshot_ts", F.expr("snapshot_ts + INTERVAL 5 MINUTES"))
            self.assertTrue(job.run_once())
            self.assertEqual(len(published), 2)
            ranked = [doc["_source"] for doc in published[-1]]
            self.assertEqual([r["rank"] for r in ranked], [1, 2, 3])
            self.assertEqual(
                [r["post_uri"] for r in ranked],
                [expected[i]["_source"]["post_uri"] for i in (2, 0, 1)],
            )
            self.assertTrue(all(math.isfinite(r["score"]) for r in ranked))
            self.assertGreater(ranked[0]["score"], ranked[1]["score"])
            self.assertEqual(ranked[1]["score"], ranked[2]["score"])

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
