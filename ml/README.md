# Post ranker

Run from the repository root with Python 3.11 or 3.12, a full JDK 17 and `JAVA_HOME` set.
The tests create small Spark DataFrames with the columns from [PLAN.md](../PLAN.md#module-e-ranking-model-and-dashboard).

```bash
uv venv --python 3.12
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

## Daily job for C

After C and D finish, choose a UTC evaluation day with known six-hour outcomes.
The command below uses [conf/settings.yaml](../conf/settings.yaml). Use
`--settings path/to/local.yaml` to select a separate test lake or Parquet inputs.
Input paths are relative to `lake`. Keep every historical version of `accounts` available.

```bash
uv run python -m ml.train --test-day 2026-12-27
uv run python -m ml.train --test-day 2026-12-27 --elasticsearch http://localhost:9200
```

Choose one command. Both save `LAKE/models/post_ranker/2026-12-27/model.json` and
print the results. The second also indexes them after A has created `model_eval`.
Repeating a day replaces each document using `<snapshot_ts>_<ranking>` as its ID.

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
