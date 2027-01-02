"""Spark session of the batch jobs, for the shared image of infra/spark (jars already inside)."""
from pyspark.sql import SparkSession


def create_session(app: str, warehouse: str) -> SparkSession:
    """`warehouse` must be writable, unlike the default, which is inside the repository."""
    return (
        SparkSession.builder.appName(app)
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
