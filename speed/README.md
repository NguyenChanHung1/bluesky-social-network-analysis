# Speed layer

Module B of [PLAN.md](../PLAN.md). For now this folder only documents the runtime; the speed job
is not written yet.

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
