# Bluesky Social Network Analysis

Big data analysis of the Bluesky social network, built on a Lambda architecture.

See [PLAN.md](PLAN.md) for the problem, the architecture and the modules A to E mentioned below.

## Project structure

There is one top-level folder per layer of the architecture. Entries marked `*` exist today; the
rest is the target layout, to be created as each module is built.

```
bluesky-social-network-analysis/
├── crawler/                    # INGESTION: Jetstream -> files and Kafka
│   ├── crawl_jetstream.py    * # collect events into compressed files
│   ├── check_sample.py       * # check saved events, UTC partitions and cursor
│   ├── kafka_producer.py       # send live events to the bluesky.raw topic
│   └── replay.py               # send saved files through Kafka for offline demos
│
├── speed/                      # SPEED LAYER: Spark Structured Streaming
│   ├── radar_job.py            # entry point: Kafka -> state -> ranked list
│   ├── post_state.py           # state kept for every recent post
│   └── scoring.py              # load the model and score small posts
│
├── batch/                      # BATCH LAYER: Spark on Delta Lake
│   ├── delta_quickstart.py   * # minimal example of the lake
│   ├── bronze/                 # raw events, stored unchanged
│   ├── silver/                 # posts and reposts, without duplicates and deletes
│   ├── gold/                   # labels, outcomes of past radar lists
│   └── graph/                  # PageRank, spread counts, communities -> accounts
│
├── ml/                         # MODEL: used by both layers
│   ├── features.py             # the only feature code, for training and live scoring
│   ├── train.py
│   ├── evaluate.py             # comparison with the simple rankings
│   └── suspicious_groups.py
│
├── serving/                    # SERVING LAYER: Elasticsearch and Kibana
│   ├── mappings/               # one JSON mapping per index
│   ├── sample_docs/            # made-up rows for building the dashboard early
│   └── dashboards/             # exported Kibana dashboards (.ndjson)
│
├── common/                     # shared by all layers
│   ├── schemas.py              # Spark schemas of the events and the shared tables
│   ├── config.py               # read conf/ and environment variables
│   ├── spark.py                # create a Spark session with Delta and Kafka support
│   └── es_writer.py            # write a DataFrame to an Elasticsearch index
│
├── orchestration/              # schedule and order of the batch jobs
├── infra/                    * # docker-compose.yml, Dockerfiles, service settings
├── conf/                       # settings.yaml: radar thresholds, topic, table and index names
├── scripts/                    # one-off helpers: create topics, load mappings
├── notebooks/                  # exploration only, never imported by a job
├── tests/
│   ├── unit/                 * # offline tests with small inputs
│   ├── integration/            # Kafka -> Spark -> Elasticsearch
│   └── fixtures/               # a few sample events, as plain .jsonl
│
├── data/                       # local crawl output, ignored by Git
├── .env.example                # names of the required variables, without values
├── pyproject.toml              # dependencies and lint settings
├── PLAN.md                   *
└── README.md                 *
```

| Module | Folders |
|---|---|
| A: Ingestion and dashboard | `crawler/`, `serving/`, `infra/`, `scripts/` |
| B: Speed layer | `speed/` |
| C: Batch layer and data lake | `batch/bronze/`, `batch/silver/`, `batch/gold/`, `orchestration/` |
| D: Influence and communities | `batch/graph/` |
| E: Ranking model and anomaly detection | `ml/` |
| Everyone | `common/`, `conf/`, `tests/` |

Rules that keep the modules independent:

- **Layers exchange data, not code.** They meet through the Kafka topic, Delta tables and
  Elasticsearch indexes listed in [PLAN.md](PLAN.md#shared-data). Only `common/` and `ml/` may be
  imported by other folders.
- **Features are written once.** Training and live scoring both import `ml/features.py`, so the
  model sees the same inputs in both.
- **Settings live in `conf/`, secrets in `.env`.** Neither belongs in the code, and `.env` is
  never committed.
- **Data and trained models stay out of Git.** They go to the data lake.

## Crawler

[crawler/crawl_jetstream.py](crawler/crawl_jetstream.py) collects posts, likes, reposts and
follows from Jetstream, Bluesky's public event stream. No account is needed. Expect about
330 events per second.

Run from the repository root. On Windows, Linux or WSL, install
[uv](https://docs.astral.sh/uv/) and run the script directly. It declares its own
dependencies and requires Python 3.11 or newer.

```bash
uv run crawler/crawl_jetstream.py                         # 60-second trial
uv run crawler/crawl_jetstream.py --duration 0 --resume   # run continuously, continue from the last run
uv run crawler/crawl_jetstream.py --help                  # all options
```

For a shared Python 3.12 environment with Docker Compose, use the same crawler flags
after the service name.

```bash
docker compose -f infra/docker-compose.yml run --rm crawler --duration 60
```

Both commands write to `data/raw` on the host. Use one crawler per output directory.
The crawler checks for at least 10 GB of free space by default. A continuous crawl
uses about 5 GB per day. A few minutes is enough for a development sample.

### Check a sample

To exercise file rotation and resume without touching an existing crawl, use a separate
directory. Run the commands in order and let each one finish.

```bash
uv run crawler/crawl_jetstream.py --out data/sample --duration 60 --rotate 20
uv run crawler/crawl_jetstream.py --out data/sample --duration 10 --resume
uv run crawler/check_sample.py data/sample
```

The check reads completed gzip files, checks event fields and UTC partitions, then
compares the saved cursor with the last event in the most recently written file.
Run it in the original directory after the crawler stops. Copying files can change
their modification times. Counts include events replayed by the five-second rewind.
For a default crawl, use `uv run crawler/check_sample.py data/raw`.

Run the offline tests with `uv run --python 3.12 python -m unittest discover -s tests/unit`.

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
