# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow>=18", "PyYAML>=6"]
# ///
"""Generate fake C and D inputs in a separate local lake for a full-day smoke test."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from random import Random

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

START = datetime(2026, 12, 27, tzinfo=UTC)
ROOT = Path("data/ranker-sample")


def examples():
    rng = Random(42)
    for hour in [-12, -11, -10, *range(24)]:
        now = START + timedelta(hours=hour)
        winner = rng.randrange(100)
        for i in range(100):
            author = f"did:plc:author{i}"
            count = rng.randint(4 if i == winner else 1, 9)
            yield {
                "snapshot_ts": now,
                "post_uri": f"at://{author}/app.bsky.feed.post/sample{hour + 12}",
                "author_did": author,
                "created_at": now - timedelta(minutes=90),
                "lang": "en",
                "text_length": rng.randint(0, 300),
                "is_reply": i % 2 == 0,
                "is_quote": i % 5 == 0,
                "reposts": [
                    {
                        "did": f"did:plc:reader{j}",
                        "ts": now - timedelta(minutes=(count - j) * (1 + i % 7)),
                        "via_did": "did:plc:reader0" if j % 4 == 1 else None,
                    }
                    for j in range(count)
                ],
                "reposts_after": 70 if i == winner else rng.randrange(20),
                "spread_widely": i == winner,
            }


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    posts = pa.Table.from_pylist(list(examples()))
    for name in ("reposts_after", "text_length"):
        posts = posts.set_column(posts.column_names.index(name), name, posts[name].cast(pa.int32()))
    accounts = pa.Table.from_pylist(
        [
            {
                "did": f"did:plc:reader{i}",
                "pagerank_pct": 80.0 + i + day,
                "spread_count": i,
                "community_id": str(i % 3),
                "community_name": f"sample {i % 3}",
                "is_kol": True,
                "computed_at": START + timedelta(days=day),
            }
            for day in (-1, 0)
            for i in range(8)
        ]
    )
    settings = yaml.safe_load(Path("conf/settings.yaml").read_text(encoding="utf-8"))
    settings["lake"] = ROOT.as_posix()
    for key, data in (("training_examples", posts), ("accounts", accounts)):
        filename = f"{key}.parquet"
        pq.write_table(data, ROOT / filename)
        settings["inputs"][key] = {"path": filename, "format": "parquet"}
    (ROOT / "settings.yaml").write_text(yaml.safe_dump(settings), encoding="utf-8")
    print(f"Sample ready in {ROOT}. Test day: {START.date()}")


if __name__ == "__main__":
    main()
