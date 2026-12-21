"""FZ-001. Input session IDs are known; measure ordered session aggregation."""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def sessionize(events: DataFrame, position: str, cap: int) -> DataFrame:
    order = Window.partitionBy("session_id").orderBy("event_timestamp", "event_id")
    if position == "before_window":
        # Only the first k rows from any shard can contribute to the global first k.
        shard = Window.partitionBy("session_id", F.col("event_id") % 8).orderBy(
            "event_timestamp", "event_id"
        )
        events = (
            events.withColumn("candidate", F.row_number().over(shard))
            .where(F.col("candidate") <= cap)
            .drop("candidate")
        )

    ranked = events.withColumn("rank", F.row_number().over(order)).withColumn(
        "previous", F.lag("event_timestamp").over(order)
    )
    # Conditional aggregation keeps the baseline window over the full input.
    keep = F.col("rank") <= cap
    gap = F.unix_millis("event_timestamp") - F.unix_millis("previous")
    return ranked.groupBy("session_id").agg(
        F.count(F.when(keep, 1)).alias("retained"),
        F.max(F.when(keep, gap)).alias("max_gap_ms"),
        F.sum(F.when(keep, F.col("event_id"))).alias("event_id_sum"),
        F.sum(F.when(keep, F.length("event_attributes"))).alias("payload_chars"),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--position", choices=["before_window", "after_window"], required=True)
    parser.add_argument("--cap", type=int, default=10_000)
    args = parser.parse_args()
    if args.cap < 1:
        parser.error("cap must be positive")
    spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try:
        # DuckDB's Parquet timestamps are naive UTC. unix_millis requires TIMESTAMP_LTZ.
        events = spark.read.parquet(args.input).withColumn(
            "event_timestamp", F.col("event_timestamp").cast("timestamp_ltz")
        )
        result = sessionize(events, args.position, args.cap)
        result.write.mode("errorifexists").parquet(args.output)
        result.explain("formatted")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
