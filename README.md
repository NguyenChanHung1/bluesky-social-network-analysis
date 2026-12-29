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
│   ├── kafka_producer.py     * # send live events to the bluesky.raw topic
│   └── ingest_metrics.py     * # count events per minute, for the dashboard
│
├── speed/                      # SPEED LAYER: Spark Structured Streaming
│   ├── live_posts_job.py       # entry point: Kafka -> live_posts
│   └── post_state.py           # state kept for every recent post
│
├── batch/                      # BATCH LAYER: Spark on Delta Lake
│   ├── delta_quickstart.py   * # minimal example of the lake
│   ├── bronze/                 # raw events, stored unchanged
│   ├── silver/                 # posts and reposts, without duplicates and deletes
│   ├── gold/                   # training examples: past posts and how far they spread
│   └── graph/                  # PageRank, spread counts, communities -> accounts
│
├── ml/                         # MODEL: trained in the batch layer, applied in the serving layer
│   ├── features.py           * # the only feature code, for training and live scoring
│   ├── ranker.py             * # score(): called by serving/radar_job.py
│   ├── train.py              * # daily training and model_eval publication
│   └── evaluate.py           * # comparison with the simple rankings
│
├── serving/                    # SERVING LAYER: combine both layers, Elasticsearch, Kibana
│   ├── radar_job.py            # live_posts + accounts + model -> radar_posts
│   ├── mappings/             * # field types of each Elasticsearch index, one file per index
│   └── dashboards/           * # exported Kibana dashboards (.ndjson)
│
├── common/                     # shared by all layers
│   ├── schemas.py              # Spark schemas of the events and the shared tables
│   ├── config.py               # read conf/ and environment variables
│   ├── spark.py                # create a Spark session with Delta and Kafka support
│   └── es_writer.py            # write a DataFrame to an Elasticsearch index
│
├── orchestration/              # daily script that runs the batch jobs in order
├── infra/                    * # docker-compose.yml, service settings, topic and index creation
├── conf/                     * # settings.yaml: lake inputs and time windows
├── notebooks/                  # exploration only, never imported by a job
├── tests/
│   ├── unit/                   # functions tested on small DataFrames
│   ├── integration/            # Kafka -> Spark -> Elasticsearch
│   └── fixtures/               # a few sample events, as plain .jsonl
│
├── data/                       # local crawl output and local lake, ignored by Git
├── .env.example              * # settings that differ per computer
├── pyproject.toml              # dependencies and lint settings
├── PLAN.md                   *
└── README.md                 *
```

| Module | Folders |
|---|---|
| A: Ingestion and infrastructure | `crawler/`, `serving/mappings/`, `infra/` |
| B: Speed layer and radar | `speed/`, `serving/radar_job.py` |
| C: Batch layer and data lake | `batch/bronze/`, `batch/silver/`, `batch/gold/`, `orchestration/` |
| D: Influence and communities | `batch/graph/` |
| E: Ranking model and dashboard | `ml/`, `serving/dashboards/` |
| Everyone | `common/`, `conf/`, `tests/` |

Rules that keep the modules independent:

- **Speed and batch never read each other's results.** Only `serving/` combines them.
- **Layers exchange data, not code.** They meet through the Kafka topic, Delta tables and
  Elasticsearch indexes described in [PLAN.md](PLAN.md#5-how-to-work-in-parallel). Only `common/`
  and `ml/` may be imported by other folders.
- **Features are written once.** Training and live scoring both import `ml/features.py`, so the
  model sees the same inputs in both.
- **Settings live in `conf/`, secrets in `.env`.** Neither belongs in the code, and `.env` is
  never committed.
- **Data and trained models stay out of Git.** They go to the data lake.

## Services

Kafka, Elasticsearch and Kibana run in Docker and are reachable from this computer only:

```bash
./infra/up.sh                                                      # start everything, create the topic and indexes
docker compose --env-file .env -f infra/docker-compose.yml down    # stop, keep the data
```

The first run downloads about 3 GB and creates `.env`. Edit that file to store the data on another
disk.

| Service | Address |
|---|---|
| Kafka | `localhost:9092`, topic `bluesky.raw` |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |

The Elasticsearch indexes come from [serving/mappings/](serving/mappings/). Writing a field that is
not listed there fails. To add or change a field, edit the file, then recreate the index and write
its data again:

```bash
curl -X DELETE localhost:9200/<index>
./infra/up.sh
```

## Post ranker

See [ml/README.md](ml/README.md) for the scoring function used by B, the daily job
scheduled by C and the offline tests. The tests run without Kafka, Delta tables or Elasticsearch.

## Dashboard

[Import the Kibana dashboard](serving/dashboards/README.md) to see the latest radar,
account influence and ranking precision. A small fixture is available for an empty test cluster.

## Crawler

[crawler/crawl_jetstream.py](crawler/crawl_jetstream.py) collects posts, likes, reposts and
follows from Jetstream, Bluesky's public event stream. No account is needed. Expect about
350 events per second.

Install [uv](https://docs.astral.sh/uv/), then run:

```bash
uv run crawler/crawl_jetstream.py                         # 60-second trial
uv run crawler/crawl_jetstream.py --duration 0 --resume   # run continuously, continue from the last run
uv run crawler/crawl_jetstream.py --duration 0 --resume --kafka    # also send every event to Kafka
uv run crawler/crawl_jetstream.py --help                  # all options
```

With `--kafka`, the crawler saves its position only once both the file and Kafka have the events.
It stops if Kafka is unreachable for a minute; run the same command again to send what is missing.

To count the events per minute for the dashboard, run this in a second terminal:

```bash
uv run crawler/ingest_metrics.py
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
