# Batch layer

Module C of [PLAN.md](../PLAN.md). Jobs run in the shared `spark` service (see
[infra/spark](../infra/spark/README.md)); the lake is the local folder `data/lake`.

| Job | Reads | Writes |
|---|---|---|
| `batch/bronze/ingest_job.py` | Kafka `bluesky.raw` | `bronze/events`: every message, unchanged |
| `batch/daily_job.py` | `bronze/events` | `silver/posts`, `silver/reposts`, `gold/training_examples` |

## Run

Start the services with `./infra/up.sh` and the crawler with `--kafka`, then from the repository root:

```bash
mkdir -p data
export SPARK_UID="$(id -u)" SPARK_GID="$(id -g)"   # on Windows: SPARK_UID=0 SPARK_GID=0 MSYS_NO_PATHCONV=1
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m batch.bronze.ingest_job --lake /workspace/data/lake \
  --checkpoint /workspace/data/checkpoints/bronze
```

Leave it running: Kafka only keeps 6 hours. With `--available-now` it stores what Kafka holds and
stops. Once a day:

```bash
./orchestration/daily.sh
```

The daily job rebuilds the three tables from all of bronze and replaces them, so running it twice
gives the same tables. It prints their row counts.

## What to expect

- `training_examples` stays empty until bronze covers at least 9 hours: a snapshot needs 3 hours of
  events before it and 6 after. Crawl 12 hours or more to get a few snapshots.
- A gap in the crawl is not detected. Snapshots near a gap count too few reposts.
- Posts and reposts hold the final state: a post deleted or labelled later is also missing from
  earlier snapshots, and a repost undone later is not counted. The speed layer cannot see repost
  deletes, so live counts can be slightly higher than training counts.

## Tests

```bash
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m pytest -p no:cacheprovider -q tests/unit/test_c_bronze.py tests/unit/test_c_silver.py \
  tests/unit/test_c_training_examples.py tests/integration/test_c_daily.py
```

No service is needed. `test_c_daily.py` also feeds module B's fixture through C and compares the nine
columns that `training_examples` shares with `live_posts`.
