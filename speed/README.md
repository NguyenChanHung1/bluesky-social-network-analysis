# Speed layer

Module B of [PLAN.md](../PLAN.md). The parts of the speed job exist, but
`live_posts_job.py` does not store events or publish snapshots yet.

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
