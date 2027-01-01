# Speed layer

Module B of [PLAN.md](../PLAN.md): the speed job, `speed/live_posts_job.py`, and the radar job,
`serving/radar_job.py`. The radar job does not call the model of E yet: it ranks by `reposts_30m`.

## Runtime

Jobs run in the shared `spark` service of `infra/docker-compose.yml`. Nothing is installed on the
host, and this module declares no dependency of its own. Versions are pinned in `infra/spark`, which
modules C and E also use, so agree with them before changing one.

| Component | Version |
|---|---|
| Python | 3.11 |
| Java | 17 |
| Spark | 4.0.1 (Scala 2.13) |
| Delta Lake | 4.0.0 |
| Kafka connector | 4.0.1, with kafka-clients 3.9.1 |

Every session must set `spark.sql.session.timeZone` to `UTC`, plus the Delta extension and catalog.
The image does not set them. The Delta and Kafka jars are already in the image: do not add
`spark.jars.packages` or `configure_spark_with_delta_pip`.

## Check the runtime

From the repository root:

```bash
mkdir -p data
export SPARK_UID="$(id -u)" SPARK_GID="$(id -g)"
docker compose -f infra/docker-compose.yml build spark
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m pytest -p no:cacheprovider -rP tests/integration/test_b_runtime.py
```

`-rP` prints the observed versions, schemas and values of the tests that pass. The tests:

- write one timestamp to a temporary Delta table, then read it in a new process and compare its
  schema and microseconds;
- give the JVM another time zone, to show that UTC comes from the session;
- compare the loaded versions and jars with the pins in `infra/spark`;
- load the Kafka source class and its schema.

They use only temporary folders and need no broker. They do not show that Spark can read from
Kafka: that needs the running service.

## Run the two jobs

Start the services with `./infra/up.sh`, then each job in its own terminal, with the `mkdir` and
`export` lines above:

```bash
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m speed.live_posts_job --lake /workspace/data/lake \
  --checkpoint /workspace/data/checkpoints/live_posts
```

```bash
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m serving.radar_job --lake /workspace/data/lake
```

They can start in any order. The speed job publishes `live_posts` every 5 minutes while events
arrive. The radar job looks for a new version every 10 seconds and replaces the list in
`radar_posts`. Each prints one JSON line per batch or version.

| Situation | What happens |
|---|---|
| `live_posts` does not exist yet | The radar job waits |
| `LAKE/gold/accounts` does not exist | `community_name` is null, and `top_reposters` holds the first three |
| A new version has the same `snapshot_ts` | The list is not published again |
| Elasticsearch does not answer | The radar job tries again at the next poll |
| The speed job restarts | It continues from the Kafka offsets of its checkpoint |
| The radar job restarts | It publishes the current snapshot again, with a new `updated_at` |

### Check the whole pipeline

`tests/integration/test_b_pipeline.py` runs both command lines against real services, without
accounts or model. It needs an empty `bluesky.raw` topic with 6 partitions, and refuses to run
otherwise: **use a disposable broker, never the one that receives the crawl.** It also needs
`confluent_kafka`, which the shared image does not contain. The lake is temporary, and the index has
its own name and is deleted at the end. In an environment with both:

```bash
KAFKA_BOOTSTRAP_SERVERS=<broker> ELASTICSEARCH_URL=<url> \
  python -m pytest -p no:cacheprovider -rP tests/integration/test_b_pipeline.py
```

It takes 16 to 22 minutes, because it waits for three real 5-minute triggers. It compares every row
of `live_posts` and every document of `radar_posts` with expected values: after each batch, after the
same events are sent twice, and after both jobs restart with events sent while they were down. It
does not test real accounts or a model, a crash in the middle of a batch (see
`test_b_recovery.py`), an Elasticsearch outage, or the real volume of events.

So that both jobs fit in 2 CPUs and 4 GB, the test adds Spark options to `PYSPARK_SUBMIT_ARGS`: a
smaller heap and fewer tasks (`SMALL` in the test file). The commands above do not use them, so the
durations it prints are not those of the jobs with their normal options.

### Measure the load

`tests/integration/test_b_load.py` measures the speed job on the real stream, with its normal command
line and options. It needs a crawler that is running, and the same disposable broker and
`confluent_kafka` as above. `BSKY_LIVE` is the output folder of the crawler, which is only read:

```bash
KAFKA_BOOTSTRAP_SERVERS=<broker> BSKY_LIVE=<folder> \
  python -m pytest -p no:cacheprovider tests/integration/test_b_load.py
```

It sends the last 3 h 25 of the crawl to Kafka, then follows the crawl for six live 5-minute cycles.
Expect 60 to 80 minutes, or up to 3.5 hours if the crawl does not cover 3 hours yet. It ends with a
JSON report, printed whatever the options of pytest. How to read it:

| Field | Meaning |
|---|---|
| `live` | False for the batches that read the replay or catch up. Rates and delays of normal use come only from the others |
| `event_age_in_kafka_s` | Age of the events when they enter Kafka: hours for the replay, the delay of the crawled files when live |
| `kafka_to_live_posts_s` | Delay added by the speed job: the wait for the trigger, then the processing |
| `publication_interval_s` | Time between the Delta commits of two successive snapshots: how often `live_posts` really changes |
| `trigger_interval_s` | Time between the starts of two successive batches. It can stay at 300 while the line above varies, because batches do not all take the same time |
| `duplicates` | Events delivered again, with the same `did`, `rev`, `collection` and `rkey`. Compared by 64-bit hash |
| `irrelevant`, `invalid`, `malformed` | Events that B does not use; posts and reposts without what B needs; messages that are not events. The job reports the three together, as `filtered` |
| `cpus_used` | Job and test together, without Kafka |
| `plan` | Observed values next to the estimates of PLAN.md, which are not limits |

"State" means four different things, which grow and shrink at different times:

| What | Field | Kept for |
|---|---|---|
| Posts and reposts with their content | `state_rows` minus `state_markers_over_3h` | 3 hours of event time |
| Markers of created and deleted posts | `state_markers_over_3h` | 6 hours of event time |
| Rows of `recent_events` | `recent_events.rows` | Until their whole hour is over 6 hours old: 6 to 7 hours |
| Files of replaced versions | `obsolete_bytes` | Until `VACUUM`, at least one day of computer time |

The run covers about 4 hours of events, so it normally ends before the first hour is removed from
`recent_events`, and before the markers reach their limit: `test_b_recovery.py` checks the removal with
synthetic events. It does not measure the radar job, a day of accumulated files, or `VACUUM`.

## Snapshots of `live_posts`

`write_live_posts(state, lake)` in `snapshot.py` replaces the whole Delta table
`LAKE/speed/live_posts` in one commit. A reader sees the previous snapshot or the new one, never a
mix. When no post qualifies, the table becomes empty. It then has no row to give `snapshot_ts`, so
a reader that must notice this has to look at the Delta version of the table.

A reader that uses a snapshot more than once should choose a version and read it with
`versionAsOf`, so that a new snapshot does not change its data halfway.

### Clean up old snapshots

The files of a replaced snapshot stay on disk, about 1 GB per day. The first write creates the table
with `delta.deletedFileRetentionDuration = interval 1 days`: `VACUUM` keeps a file for one day after
the snapshot that replaced it. Nothing is deleted until `VACUUM` runs. Run it once a day, with the
real path of the lake:

```sql
VACUUM delta.`<LAKE>/speed/live_posts`
```

Do not add `RETAIN` with less than 24 hours, and do not turn off
`spark.databricks.delta.retentionDurationCheck.enabled`. The one day is computer time, not event time.

**Not scheduled yet.** Do not run it on the shared lake before these points are agreed:

1. **C, schedule:** C owns the daily batch script. Agree on whether it runs this command, at what
   time, and who looks at failures. It must run once a day, never twice at the same time.
2. **B, readers:** the radar job must finish with a version within one day of its replacement. It
   normally needs a few minutes. List any other reader, such as a notebook, with its owner.
3. **Before each run:** check that no reader still uses a version replaced almost a day ago or
   earlier. If one does, or if nobody knows, skip that day: the only cost is disk space.

The speed job can keep writing during the cleanup. After it, `DESCRIBE HISTORY` still lists old
versions whose files are gone, and reading them fails. Read the latest version instead.

### Check the snapshots

With the same setup as above:

```bash
docker compose -f infra/docker-compose.yml run --rm --no-deps spark \
  python -m pytest -p no:cacheprovider -rP tests/integration/test_b_delta.py
```

The tests publish populated, changed, empty and repeated snapshots to a temporary table and compare
every row and type. They run `VACUUM` only on temporary copies, whose files and log are edited to
look 23 and 25 hours old. They do not test a real day of waiting, a reader running during the
cleanup, or the shared lake.
