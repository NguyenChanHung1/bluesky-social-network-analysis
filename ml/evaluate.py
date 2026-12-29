"""Compare three rankings on the same small posts for each test snapshot."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def evaluate(predictions: DataFrame) -> DataFrame:
    """Compute precision at 20 (or all candidates for a smaller test fixture)."""
    scores = F.create_map(
        F.lit("model"),
        F.col("score"),
        F.lit("most_reposted"),
        F.col("reposts_now").cast("double"),
        F.lit("fastest"),
        F.col("reposts_30m").cast("double"),
    )
    order = Window.partitionBy("snapshot_ts", "ranking").orderBy(F.desc("value"), "post_uri")
    return (
        predictions.select(
            "snapshot_ts", "post_uri", "spread_widely", F.explode(scores).alias("ranking", "value")
        )
        .withColumn("position", F.row_number().over(order))
        .groupBy("snapshot_ts", "ranking")
        .agg(
            F.avg(F.when(F.col("position") <= 20, F.col("spread_widely").cast("double"))).alias(
                "precision_at_20"
            ),
            F.count("*").cast("int").alias("post_count"),
        )
    )
