# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Check a completed, local Jetstream crawl without printing post content."""

import argparse
import gzip
import json
import zlib
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path


def check_sample(root: Path) -> tuple[int, Counter]:
    # --resume rewinds event time. Use local write order, not the first event's timestamp.
    files = sorted(root.glob("date=*/hour=*/*.jsonl.gz"), key=lambda p: p.stat().st_mtime_ns)
    if not files:
        raise ValueError(f"No completed crawler files in {root}")

    counts = Counter()
    for path in files:
        last_ts = None
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            for number, line in enumerate(stream, 1):
                try:
                    event = json.loads(line)
                    ts = event["time_us"]
                    if type(ts) is not int or not event["did"]:
                        raise ValueError("invalid time_us or did")
                    utc = datetime.fromtimestamp(ts // 1_000_000, UTC)
                    if path.parent != root / f"date={utc:%Y-%m-%d}" / f"hour={utc:%H}":
                        raise ValueError("event outside its UTC partition")
                    kind = event["kind"]
                    if kind == "commit":
                        commit = event["commit"]
                        if not all(commit[k] for k in ("rev", "collection", "rkey")):
                            raise ValueError("incomplete commit")
                        if commit["operation"] not in ("create", "update", "delete"):
                            raise ValueError("unknown operation")
                        kind = commit["collection"]
                    elif kind not in ("account", "identity"):
                        raise ValueError("unknown event kind")
                    counts[kind] += 1
                    last_ts = ts
                except (KeyError, TypeError, ValueError, OverflowError) as exc:
                    raise ValueError(f"{path}:{number}: {exc}") from exc
        if last_ts is None:
            raise ValueError(f"Empty file: {path}")

    cursor = int((root / "cursor.txt").read_text(encoding="utf-8"))
    if cursor != last_ts:
        raise ValueError("cursor.txt does not match the last event in the newest file")
    return len(files), counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="output directory of a stopped crawler")
    args = parser.parse_args()
    try:
        files, counts = check_sample(args.directory)
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        raise SystemExit(f"Sample check failed: {exc}") from exc
    print(f"Checked {counts.total():,} events in {files} files. Cursor matches.")
    for kind, count in counts.most_common():
        print(f"{kind:<24} {count:>9,}")
