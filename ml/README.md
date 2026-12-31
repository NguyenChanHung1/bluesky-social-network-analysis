# Post ranker

Run from the repository root. The tests use small Spark DataFrames with the columns
from [PLAN.md](../PLAN.md#module-e-ranking-model-and-dashboard).

## Shared Spark service

On a checkout with the `spark` service from Module B, use the team's image
(Python 3.11, Java 17, Spark 4.0.1, Delta Lake 4.0.0). The tests need no running services.

```bash
mkdir -p data
export SPARK_UID="$(id -u)" SPARK_GID="$(id -g)"
docker compose -f infra/docker-compose.yml build spark
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m pytest -p no:cacheprovider tests/unit/test_post_ranker.py
```

The repository is read-only in the container. Training uses a temporary Spark warehouse
and writes models under `data/`. The image includes both Delta jars, so training can
read Delta tables offline.

## Local setup

Use Python 3.11 or 3.12 with JDK 17 and `JAVA_HOME` set. A local pip installation
without the Delta jars needs Maven access on its first run with Delta inputs.

```bash
uv venv --python 3.11
uv pip install -r ml/requirements.txt
uv run python -m unittest discover -s tests/unit -p test_post_ranker.py -v
```

Reuse your environment if one already exists. For local Delta tables use Linux, WSL or
a Windows Spark installation with Hadoop filesystem support. For a Windows smoke test
without native Hadoop, point each input at a single Parquet file and set its format to
`parquet`. Reading a directory on Windows requires additional Hadoop support.

## Calling the ranker from B

```python
from ml.ranker import score

scores = score(posts, accounts, model_dir)
radar = posts.join(scores, "post_uri").orderBy(scores.score.desc(), "post_uri").limit(100)
```

Pass one snapshot of `live_posts`, the account version available before that snapshot,
and the latest dated model directory. A missing `model.json` selects the 30-minute repost
count. The count includes reposts after the window start through the snapshot itself.
Each result contains only `post_uri` and a double `score`. Higher scores rank first.
The trained score is the logistic regression margin, so it can be negative.

Pass `did`, `computed_at`, `pagerank_pct`, `spread_count` and `community_id` from D
to preserve the training features. An empty table with this schema is fine. Accounts
absent from the selected version contribute zero. If B passes its smaller projection,
the last two features default to zero.

### Connect B's radar job

At B-012 (`519d419`), `RadarJob` accepts E's scorer but the command in
`serving/radar_job.py` still omits it. With both modules available, pass `score` and
`model_root` when constructing `RadarJob` in `follow()`. Keep the existing readers
and publisher.

```python
from pathlib import Path
from ml.ranker import score

job = RadarJob(
    lambda: read_version(spark, posts_table, version),
    publish_and_report,
    read_accounts=read_accounts,
    score=score,
    model_root=Path(lake) / "models" / "post_ranker",
)
```

B selects the latest dated directory for each new snapshot. Without a model, B uses
`reposts_30m`. Training stages the file outside dated directories and renames the
finished directory into place. Rerunning a day replaces only its finished file.
An interrupted write leaves the previous model available.

### Test the connection

With B-012 and E in the same checkout, run the integration test in the shared image.
It uses B's parser, aggregation and `RadarJob` with an in-memory publisher. It checks
the fallback documents, replay suppression and the switch to a fitted model on the
next snapshot. The model learns a synthetic quote signal to make the change in
ranking predictable. The test also covers both account schemas.

```bash
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m pytest -p no:cacheprovider -rs tests/integration/test_ranker_contract.py
```

The test skips when B's modules are absent. Before merging branches, use
the local setup above and put a copy of B's code and fixtures on the Python path.
These commands leave the current branch untouched.

```bash
git fetch origin
mkdir -p data
git archive --format=zip --output=data/b-ranker.zip origin/jayce/B-speed-layer-radar \
  speed serving tests/fixtures/module_b
uv run python -m zipfile -e data/b-ranker.zip data/b-ranker
PYTHONPATH=data/b-ranker PYSPARK_PYTHON=python uv run python -m unittest discover \
  -s tests/integration -p test_ranker_contract.py -v
```

## Daily training after C and D

After C and D finish, choose a UTC evaluation day with known six-hour outcomes.
The job uses [conf/settings.yaml](../conf/settings.yaml). Use
`--settings path/to/local.yaml` to select a separate test lake or Parquet inputs.
Input paths are relative to `lake`. Keep every historical version of `accounts` available.

```bash
# Shared service
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m ml.train --test-day 2026-12-27

# Local environment
uv run python -m ml.train --test-day 2026-12-27
```

Choose one command. Both save `LAKE/models/post_ranker/2026-12-27/model.json` and
print the results. After A has created `model_eval`, append `--elasticsearch` to publish
to `ELASTICSEARCH_URL` (Compose sets it to `http://elasticsearch:9200`, local default
`http://localhost:9200`). Pass `--elasticsearch URL` to override the endpoint. Without
the flag nothing is indexed, even if the variable is set. Repeating a day replaces
each document using `<snapshot_ts>_<ranking>` as its ID.

For this example, training uses snapshots strictly before 18:00 UTC on December 26.
An outcome ending exactly at midnight is excluded. The training set needs examples
of both classes. The fit balances their total weights. Only `spread_widely` serves as
the label. Neither outcome field enters the features.

For every snapshot, features use the latest complete version of D's table with
`computed_at < snapshot_ts`. Evaluation ranks the same candidates three ways using
the model, total reposts and recent reposts. Ties use ascending `post_uri`.
Precision@20 is the fraction of the first 20 that spread widely. A smaller fixture
uses all available candidates. A full day gives 24 snapshots and 72 documents.

## Full-day smoke test without C or D

```bash
uv run tests/fixtures/make_ranker_sample.py
uv run python -m ml.train --settings data/ranker-sample/settings.yaml --test-day 2026-12-27
```

This writes synthetic Parquet inputs and a model under `data/ranker-sample/`.
The expected output is 72 metrics for 100 posts per snapshot. The labels are made
up to exercise the pipeline. Leave off `--elasticsearch` to keep these results local.

## Measure live scoring

After the smoke test, run the following command with the dated model directory.

```bash
uv run python -m tests.integration.benchmark_ranker data/ranker-sample/models/post_ranker/2026-12-27
```

This builds a synthetic snapshot of 28,000 posts with nine reposts each and 680,000
account profiles. Timing starts with cached inputs and includes collecting all scores.
The command checks for one finite score per URI and fails at 60 seconds or more.
It excludes Spark startup, Delta reads and publishing the radar to Elasticsearch.
