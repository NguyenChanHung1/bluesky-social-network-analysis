"""Check the shared Spark image: UTC session, Delta round trip and Kafka connector.

Run inside the image (see speed/README.md). No broker or network is needed. Outside the image
the tests fail instead of being skipped, so a missing runtime cannot look like a pass.

pytest starts this same file as a script for each Spark step. The timestamp is therefore written
and read by two separate Python processes, each with its own JVM.
"""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SPARK_DIR = Path(__file__).resolve().parents[2] / "infra" / "spark"

# The time_us of the example event in PLAN.md section 3.
EVENT_US = 1798419600051376
EVENT_UTC = "2026-12-28 01:00:00.051376"
# The JVM gets another time zone, so UTC can only come from the Spark session.
JVM_TIMEZONE = "America/New_York"

KAFKA_PROVIDER = "org.apache.spark.sql.kafka010.KafkaSourceProvider"
KAFKA_SCHEMA = ("struct<key:binary,value:binary,topic:string,partition:int,offset:bigint,"
                "timestamp:timestamp,timestampType:int>")


def _session(root):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]").appName("b-runtime-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(root / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .getOrCreate()
    )


def _write(spark, table):
    spark.sql(f"SELECT timestamp_micros({EVENT_US}) AS event_ts").write.format("delta").save(table)
    return {}


def _read(spark, table):
    from importlib.metadata import version

    events = spark.read.format("delta").load(table)
    rows = events.selectExpr("unix_micros(event_ts) AS us", "CAST(event_ts AS STRING) AS utc")
    jvm = spark.sparkContext._jvm

    def jar_of(class_name):
        java_class = jvm.java.lang.Class.forName(class_name)
        location = java_class.getProtectionDomain().getCodeSource().getLocation()
        return Path(location.getPath()).name

    return {
        "schema": events.schema.simpleString(),
        "rows": [row.asDict() for row in rows.collect()],
        "versions": {
            "python": ".".join(map(str, sys.version_info[:3])),
            "java": jvm.java.lang.System.getProperty("java.specification.version"),
            "spark": spark.version,
            "pyspark": version("pyspark"),
            "delta-spark": version("delta-spark"),
            "kafka-clients": jvm.org.apache.kafka.common.utils.AppInfoParser.getVersion(),
        },
        "jars": {
            "delta-spark": jar_of("io.delta.sql.DeltaSparkSessionExtension"),
            "kafka-connector": jar_of(KAFKA_PROVIDER),
            "kafka-clients": jar_of("org.apache.kafka.common.utils.AppInfoParser"),
        },
    }


def _kafka(spark, _table):
    provider = spark.sparkContext._jvm.org.apache.spark.sql.kafka010.KafkaSourceProvider()
    # load() resolves the source and its schema. Nothing connects until a query starts.
    source = (spark.readStream.format("kafka").option("subscribe", "offline")
              .option("kafka.bootstrap.servers", "localhost:9092").load())
    return {
        "class": provider.getClass().getName(),
        "short_name": provider.shortName(),
        "streaming": source.isStreaming,
        "schema": source.schema.simpleString(),
    }


STEPS = {"write": _write, "read": _read, "kafka": _kafka}


def _main(step, root):
    root = Path(root)
    spark = _session(root)
    try:
        report = STEPS[step](spark, str(root / "lake" / "events"))
        report.update(
            pid=os.getpid(),
            session_timezone=spark.conf.get("spark.sql.session.timeZone"),
            jvm_timezone=spark.sparkContext._jvm.java.lang.System.getProperty("user.timezone"),
        )
        (root / f"{step}.json").write_text(json.dumps(report))
    finally:
        spark.stop()


def _run(step, root):
    """Run one step in a new process and return its report, which is also printed as evidence."""
    env = dict(os.environ)
    env.pop("PYSPARK_GATEWAY_PORT", None)  # never attach to an existing JVM
    env.pop("PYSPARK_GATEWAY_SECRET", None)
    env["JAVA_TOOL_OPTIONS"] = (
        env.get("JAVA_TOOL_OPTIONS", "") + f" -Duser.timezone={JVM_TIMEZONE}").strip()
    done = subprocess.run([sys.executable, str(Path(__file__).resolve()), step, str(root)],
                          cwd=root, env=env, capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, f"{step} exited {done.returncode}:\n{done.stderr[-6000:]}"
    report = json.loads((root / f"{step}.json").read_text())
    print(step, json.dumps(report, indent=2, sort_keys=True))
    return report


@pytest.fixture(scope="module")
def round_trip(tmp_path_factory):
    root = tmp_path_factory.mktemp("b-runtime")
    written = _run("write", root)
    assert (root / "lake" / "events" / "_delta_log").is_dir()
    return written, _run("read", root)


def test_timestamp_round_trip_in_fresh_process(round_trip):
    written, read = round_trip
    assert len({os.getpid(), written["pid"], read["pid"]}) == 3
    assert read["schema"] == "struct<event_ts:timestamp>"
    assert read["rows"] == [{"us": EVENT_US, "utc": EVENT_UTC}]


def test_session_is_utc_whatever_the_jvm_timezone(round_trip):
    for report in round_trip:
        assert report["session_timezone"] == "UTC"
        assert report["jvm_timezone"] == JVM_TIMEZONE


def test_resolved_versions_match_the_shared_image(round_trip):
    """The pins in infra/spark are the reference, so an outdated image fails here."""
    _, read = round_trip
    pins = dict(line.split("==") for line in (SPARK_DIR / "requirements.txt").read_text().split()
                if "==" in line)
    paths = [line.split()[1] for line in (SPARK_DIR / "jars.sha256").read_text().splitlines()]
    artifacts = {path.split("/")[-3]: path.split("/")[-1] for path in paths}
    clients_version = next(p.split("/")[-2] for p in paths if "/kafka-clients/" in p)

    versions = read["versions"]
    assert versions["python"].startswith("3.11.")
    assert versions["java"] == "17"
    assert versions["spark"] == versions["pyspark"] == pins["pyspark"]
    assert versions["delta-spark"] == pins["delta-spark"]
    assert versions["kafka-clients"] == clients_version
    assert read["jars"] == {
        "delta-spark": artifacts["delta-spark_2.13"],
        "kafka-connector": artifacts["spark-sql-kafka-0-10_2.13"],
        "kafka-clients": artifacts["kafka-clients"],
    }


def test_kafka_connector_loads_without_a_broker(tmp_path):
    report = _run("kafka", tmp_path)
    assert report["class"] == KAFKA_PROVIDER
    assert report["short_name"] == "kafka"
    assert report["streaming"] is True
    assert report["schema"] == KAFKA_SCHEMA


if __name__ == "__main__":
    _main(*sys.argv[1:])
