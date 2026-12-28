import sys

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F

RAW = "/var/tmp/bluesky/raw"
LAKE = sys.argv[1] if len(sys.argv) > 1 else "/var/tmp/bluesky/lake"
HOUR = "date=2026-12-27/hour=20"

builder = (
    SparkSession.builder.appName("delta-quickstart")
    .master("local[4]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.parquet.compression.codec", "zstd")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Bronze: raw events, unchanged. pathGlobFilter skips unfinished .part files.
raw = (
    spark.read.option("basePath", RAW)
    .option("pathGlobFilter", "*.jsonl.gz")
    .text(f"{RAW}/{HOUR}")
)
raw.write.format("delta").mode("overwrite").partitionBy("date", "hour").option(
    "partitionOverwriteMode", "dynamic"
).save(f"{LAKE}/bronze")

# Silver: one clean row per repost.
schema = """did string, time_us long, commit struct<operation:string, collection:string,
  rkey:string, record:struct<subject:struct<uri:string>, via:struct<uri:string>>>"""
bronze = spark.read.format("delta").load(f"{LAKE}/bronze")
reposts = (
    bronze.where(F.col("value").contains('"app.bsky.feed.repost"'))
    .select(F.from_json("value", schema).alias("e"))
    .select("e.*")
    .where("commit.collection = 'app.bsky.feed.repost' and commit.operation = 'create'")
    .select(
        F.col("commit.record.subject.uri").alias("post_uri"),
        F.split("commit.record.subject.uri", "/")[2].alias("author_did"),
        "did",
        F.timestamp_micros("time_us").alias("ts"),
        F.split("commit.record.via.uri", "/")[2].alias("via_did"),
    )
    .dropDuplicates(["post_uri", "did"])
)

# MERGE only adds rows that are not there yet, so running this twice is safe.
path = f"{LAKE}/silver/reposts"
if not DeltaTable.isDeltaTable(spark, path):
    reposts.limit(0).write.format("delta").save(path)
(
    DeltaTable.forPath(spark, path).alias("t")
    .merge(reposts.alias("s"), "t.post_uri = s.post_uri and t.did = s.did")
    .whenNotMatchedInsertAll()
    .execute()
)

print("bronze rows:", bronze.count())
print("silver reposts:", spark.read.format("delta").load(path).count())
DeltaTable.forPath(spark, path).history().select("version", "operation").show()
print("version 0 rows:", spark.read.format("delta").option("versionAsOf", 0).load(path).count())
