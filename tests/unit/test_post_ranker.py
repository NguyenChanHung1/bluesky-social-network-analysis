"""Small Spark fixtures for the contracts between B, C, D and E."""

import json
import math
import os
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml.evaluate import evaluate
from ml.features import FEATURES, build_features
from ml.ranker import score
from ml.train import (
    documents,
    parse_args,
    publish_model,
    split_days,
    start_spark,
    train_day,
)


class TrainingCliTests(unittest.TestCase):
    def test_incomplete_day_never_hides_the_previous_model(self):
        with tempfile.TemporaryDirectory() as folder:
            lake = Path(folder)
            old = publish_model(lake, date(2026, 12, 26), {"intercept": 1.0})
            with (
                patch.object(Path, "write_text", side_effect=OSError("disk full")),
                self.assertRaises(OSError),
            ):
                publish_model(lake, date(2026, 12, 27), {"intercept": 2.0})
            self.assertEqual(list(old.parent.iterdir()), [old])
            self.assertEqual(json.loads((old / "model.json").read_text()), {"intercept": 1.0})

    def test_same_day_retry_preserves_valid_model_on_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            lake, day = Path(folder), date(2026, 12, 27)
            directory = publish_model(lake, day, {"intercept": 1.0})
            path = directory / "model.json"
            with self.assertRaises(ValueError):
                publish_model(lake, day, {"intercept": math.nan})
            self.assertEqual(json.loads(path.read_text()), {"intercept": 1.0})
            publish_model(lake, day, {"intercept": 2.0})
            self.assertEqual(json.loads(path.read_text()), {"intercept": 2.0})
            self.assertEqual(list(directory.iterdir()), [path])

    @patch.object(SparkSession.Builder, "getOrCreate")
    @patch("delta.configure_spark_with_delta_pip", side_effect=lambda builder: builder)
    def test_only_resolve_delta_for_an_unbundled_delta_input(self, resolve, start):
        inputs = {"accounts": {"format": "delta"}}
        with tempfile.TemporaryDirectory() as home, patch.dict(os.environ, SPARK_HOME=home):
            start_spark({"accounts": {"format": "parquet"}}, home)
            resolve.assert_not_called()
            start_spark(inputs, home)
            resolve.assert_called_once()
            jars = Path(home) / "jars"
            jars.mkdir()
            for name in ("delta-spark_2.13-4.0.0.jar", "delta-storage-4.0.0.jar"):
                (jars / name).touch()
            resolve.reset_mock()
            start_spark(inputs, home)
            resolve.assert_not_called()
            self.assertEqual(start.call_count, 3)

    def test_compose_url_only_used_when_publishing_is_requested(self):
        day = ["--test-day", "2026-12-27"]
        with patch.dict(os.environ, ELASTICSEARCH_URL="http://elasticsearch:9200"):
            self.assertIsNone(parse_args(day).elasticsearch)
            self.assertEqual(
                parse_args(day + ["--elasticsearch"]).elasticsearch, "http://elasticsearch:9200"
            )
            explicit = parse_args(day + ["--elasticsearch", "http://localhost:9201"])
            self.assertEqual(explicit.elasticsearch, "http://localhost:9201")


class RankerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        warehouse = tempfile.TemporaryDirectory()
        cls.addClassCleanup(warehouse.cleanup)
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("ranker-tests")
            .config("spark.sql.warehouse.dir", Path(warehouse.name).as_uri())
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", 2)
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.posts = cls.spark.sql("""
            SELECT timestamp '2026-12-27 12:00:00' snapshot_ts,
                   concat('at://did:plc:a/app.bsky.feed.post/', id) post_uri,
                   'did:plc:a' author_did, timestamp '2026-12-27 11:00:00' created_at,
                   'vi' lang, cast(id as int) text_length, false is_reply, id % 2 = 0 is_quote,
                   array(
                       named_struct('did','did:plc:b', 'ts',timestamp '2026-12-27 11:30:00',
                                    'via_did',cast(null as string)),
                       named_struct('did','did:plc:c', 'ts',timestamp '2026-12-27 11:59:00',
                                    'via_did','did:plc:b')
                   ) reposts
            FROM range(25)
        """)
        cls.accounts = cls.spark.sql("""
            SELECT * FROM VALUES
            ('did:plc:a', 10D, 0L, '1', timestamp '2026-12-25 00:00:00'),
            ('did:plc:b', 98D, 3L, '2', timestamp '2026-12-25 00:00:00'),
            ('did:plc:a', 20D, 0L, '3', timestamp '2026-12-26 00:00:00'),
            ('did:plc:c', 70D, 7L, '4', timestamp '2026-12-26 00:00:00'),
            ('did:plc:c', 99D, 9L, '5', timestamp '2026-12-27 12:00:00'),
            ('did:plc:a', 90D, 1L, '1', timestamp '2026-12-28 00:00:00')
            AS accounts(did, pagerank_pct, spread_count, community_id, computed_at)
        """)

    def earlier_posts(self, days):
        return self.posts.selectExpr(
            f"snapshot_ts - interval {days} day as snapshot_ts",
            "post_uri",
            "author_did",
            f"created_at - interval {days} day as created_at",
            "lang",
            "text_length",
            "is_reply",
            "is_quote",
            f"transform(reposts, r -> struct(r.did, r.ts - interval {days} day as ts, r.via_did)) as reposts",
        )

    def test_latest_complete_version_strictly_before_each_snapshot(self):
        sample = self.posts.limit(1)
        earlier = self.earlier_posts(2).limit(1)
        rows = (
            build_features(sample.union(earlier), self.accounts, 30)
            .orderBy("snapshot_ts")
            .collect()
        )
        self.assertEqual([r.author_pagerank for r in rows], [10, 20])
        self.assertEqual(rows[0].max_reposter_pagerank, 98)
        self.assertEqual(rows[1].max_reposter_pagerank, 70)
        self.assertAlmostEqual(rows[1].max_reposter_log_spread, math.log1p(7))
        self.assertEqual(rows[1].reposter_communities, 1)
        self.assertEqual(rows[1].age_minutes, 60)
        self.assertEqual(rows[1].minutes_since_last, 1)

    def test_missing_model_excludes_boundary_and_future_reposts(self):
        posts = self.posts.withColumn(
            "reposts",
            F.expr("""
            concat(reposts, array(named_struct('did','did:plc:d', 'ts',snapshot_ts + interval 1 second,
                                               'via_did',cast(null as string))))
        """),
        )
        with tempfile.TemporaryDirectory() as folder:
            scores = score(posts, self.accounts.limit(0), folder)
            self.assertEqual(scores.dtypes, [("post_uri", "string"), ("score", "double")])
            self.assertEqual([r.score for r in scores.collect()], [1.0] * 25)

    def test_utc_day_and_outcome_gap(self):
        rows = self.spark.sql("""
            SELECT id, timestamp '2026-12-27 00:00:00' + id * interval 1 hour AS snapshot_ts
            FROM VALUES (-7), (-6), (-1), (0), (23), (24) AS t(id)
        """)
        train, test = split_days(rows, date(2026, 12, 27), 6)
        self.assertEqual({r.id for r in train.collect()}, {-7})
        self.assertEqual({r.id for r in test.collect()}, {0, 23})

    def test_precision_and_deterministic_ties(self):
        predictions = self.spark.sql("""
            SELECT timestamp '2026-12-27 12:00:00' snapshot_ts,
                   format_string('post-%02d', id) post_uri, id < 5 spread_widely,
                   -id score, if(id < 5, 1, 2) reposts_now, 1 reposts_30m FROM range(25)
        """)
        rows = documents(evaluate(predictions))
        self.assertEqual(len(rows), 3)
        metrics = {r["_id"]: r["_source"] for r in rows}
        self.assertEqual({v["post_count"] for v in metrics.values()}, {25})
        for name, precision in (("model", 0.25), ("most_reposted", 0), ("fastest", 0.25)):
            self.assertEqual(metrics["2026-12-27T12:00:00Z_" + name]["precision_at_20"], precision)

    def test_fit_then_score_without_accounts_or_labels(self):
        examples = (
            self.earlier_posts(1)
            .union(self.posts)
            .withColumn("spread_widely", F.col("text_length") > 19)
            .withColumn("reposts_after", F.col("spread_widely").cast("int") * 50)
        )
        accounts = self.accounts.limit(0)
        model, metrics = train_day(
            examples,
            accounts,
            date(2026, 12, 27),
            {"outcome_hours": 6, "repost_window_minutes": 30},
        )
        self.assertEqual(set(model["weights"]), set(FEATURES))
        self.assertEqual(len(documents(metrics)), 3)
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "model.json").write_text(json.dumps(model), encoding="utf-8")
            rows = score(self.posts, accounts, folder).collect()
        self.assertEqual(len(rows), 25)
        scores = {r.post_uri.split("/")[-1]: r.score for r in rows}
        self.assertEqual(len(scores), 25)
        self.assertTrue(all(math.isfinite(x) for x in scores.values()))
        self.assertGreater(scores["24"], scores["0"])
