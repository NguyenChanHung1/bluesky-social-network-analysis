# Shared Spark runtime

Build from the repository root. This image provides Python 3.11, Java 17,
Spark 4.0.1 with Scala 2.13, Delta Lake 4.0.0 and the matching Kafka connector.
The build downloads Python packages and checks the additional Maven jars
against jars.sha256. Keep the Spark version, connector versions and image tag
in sync when upgrading. Jobs needing GraphFrames must add its compatible
Python and JVM dependencies here before use.

```bash
docker compose -f infra/docker-compose.yml build spark
docker run --rm --network none --hostname localhost bluesky-spark:4.0.1
```

The offline smoke test writes and reads a temporary Delta table and loads the
Kafka source schema. It starts no broker and needs no host Java or PySpark.
The jobs profile keeps Spark out of the default service startup.

For a one-off job on the shared Compose network, create the data directory
as the host user first. The default command runs the same smoke test.

```bash
mkdir -p data
export SPARK_UID="$(id -u)" SPARK_GID="$(id -g)"
docker compose -f infra/docker-compose.yml run --rm --no-deps spark
```

Append a command such as `python -m pytest -p no:cacheprovider tests/` after
`spark` to run project tests when available. The repository mounts read-only
at /workspace. Use /workspace/data for persistent tables and checkpoints,
and /tmp for disposable fixtures. Run only trusted project jobs with the
full repository mount. Delta and Kafka jars are already on Spark's classpath.
Avoid a second Maven resolution with configure_spark_with_delta_pip.

For integration, start the existing services with ./infra/up.sh first.
Compose jobs can read KAFKA_BOOTSTRAP_SERVERS (kafka:29092) and
ELASTICSEARCH_URL (http://elasticsearch:9200). Host clients continue to
use localhost:9092 and http://localhost:9200. Recreate an older broker
through the normal Compose startup to activate its internal listener.
