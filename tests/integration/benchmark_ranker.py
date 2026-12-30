"""Measure a trained score() call at the upper end of PLAN.md's snapshot sizes."""

import argparse
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from ml.ranker import score
from ml.train import start_spark


def benchmark(spark, model_dir):
    # Each author and its nine different reposters have profiles in D.
    posts = spark.sql("""
        SELECT timestamp '2026-12-27 22:00:00' snapshot_ts,
               concat('at://did:plc:user', id * 23, '/app.bsky.feed.post/sample') post_uri,
               concat('did:plc:user', id * 23) author_did,
               timestamp '2026-12-27 20:30:00' created_at, 'vi' lang,
               cast(id % 301 as int) text_length, id % 2 = 0 is_reply, id % 5 = 0 is_quote,
               transform(sequence(1, 9), n -> named_struct(
                   'did', concat('did:plc:user', id * 23 + n),
                   'ts', timestamp '2026-12-27 20:40:00' + n * interval 8 minutes,
                   'via_did', cast(null as string)
               )) reposts
        FROM range(28000)
    """).cache()
    accounts = spark.sql("""
        SELECT concat('did:plc:user', id) did, (id % 10000) / 100D pagerank_pct,
               id % 31 spread_count, cast(id % 100 as string) community_id,
               timestamp '2026-12-27 04:00:00' computed_at
        FROM range(680000)
    """).cache()
    # Materialize inputs first. Collect both result columns so Spark must compute every score.
    expected = {r.post_uri for r in posts.select("post_uri").collect()}
    profiles = accounts.count()
    start = perf_counter()
    rows = score(posts, accounts, str(model_dir)).collect()
    elapsed = perf_counter() - start
    if len(rows) != len(expected) or {r.post_uri for r in rows} != expected:
        raise SystemExit("Expected exactly one score per input post")
    if not all(r.score is not None and math.isfinite(r.score) for r in rows):
        raise SystemExit("Found a missing or non-finite score")
    print(f"Scored {len(rows):,} posts with {profiles:,} accounts in {elapsed:.2f} seconds")
    if elapsed >= 60:
        raise SystemExit("Missed the 60-second radar target")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_dir", type=Path)
    args = parser.parse_args()
    if not (args.model_dir / "model.json").is_file():
        parser.error("A trained model.json is required to benchmark the model")
    with TemporaryDirectory() as warehouse, start_spark({}, warehouse) as session:
        benchmark(session, args.model_dir)
