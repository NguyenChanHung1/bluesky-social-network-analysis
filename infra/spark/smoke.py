"""Exercise local Spark, Delta and Kafka class loading without external services."""
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

with TemporaryDirectory() as root:
    spark = (
        SparkSession.builder.appName("bluesky-smoke")
        .config("spark.sql.warehouse.dir", root + "/warehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .getOrCreate()
    )
    try:
        spark.range(1).write.format("delta").save(root + "/table")
        assert spark.read.format("delta").load(root + "/table").first().id == 0
        source = (spark.readStream.format("kafka").option("subscribe", "offline")
                  .option("kafka.bootstrap.servers", "localhost:9092").load())
        assert "offset" in source.columns
        print(f"Spark {spark.version}, Delta round trip and Kafka source OK")
    finally:
        spark.stop()
