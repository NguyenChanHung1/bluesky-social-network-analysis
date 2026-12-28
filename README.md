# Bluesky Social Network Analysis

Big data analysis of the Bluesky social network, built on a Lambda architecture.

## Crawler

[crawler/crawl_jetstream.py](crawler/crawl_jetstream.py) collects posts, likes, reposts and
follows from Jetstream, Bluesky's public event stream. No account is needed. Expect about
330 events per second.

Install [uv](https://docs.astral.sh/uv/), then run:

```bash
uv run crawler/crawl_jetstream.py                         # 60-second trial
uv run crawler/crawl_jetstream.py --duration 0 --resume   # run continuously, continue from the last run
uv run crawler/crawl_jetstream.py --help                  # all options
```

A continuous crawl uses about 5 GB per day. If you only need data to develop against, a few
minutes is enough.

## Raw data

Files go to `data/raw` by default (change it with `--out`), partitioned by UTC hour:

```
date=2026-12-28/hour=03/<time_us>-<epoch>.jsonl.gz
```

Each line is one unmodified Jetstream event in JSON:

| Field | Meaning |
|---|---|
| `did` | Account that performed the action |
| `time_us` | Event time in microseconds |
| `kind` | `commit`, `identity` or `account` |
| `commit.operation` | `create`, `update` or `delete` |
| `commit.collection` | `app.bsky.feed.post`, `app.bsky.feed.like`, `app.bsky.feed.repost` or `app.bsky.graph.follow` |
| `commit.rkey` | Record key; the record's URI is `at://<did>/<collection>/<rkey>` |
| `commit.record` | Record content; absent when `operation` is `delete` |

When processing this data:

- **Expect duplicates.** Deduplicate on `did`, `commit.rev`, `commit.collection` and `commit.rkey`.
- **Apply deletes.** Remove deleted posts, likes, reposts and follows from the results.
- **Skip `.part` files.** They are still being written, or were left behind by a crash.
