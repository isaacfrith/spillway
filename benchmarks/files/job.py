"""FZ-003: vary writer parallelism for a narrow export of play events."""

import argparse

QUERY = """
    SELECT event_id, session_id, content_id, playback_position_ms
    FROM events WHERE event_type = 'play'
"""


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--partitions", type=int, required=True)
    args = parser.parse_args()
    if not 1 <= args.partitions <= 256:
        parser.error("Expected 1 to 256 output partitions")
    spark = SparkSession.builder.getOrCreate()
    try:
        spark.read.parquet(args.input).createOrReplaceTempView("events")
        rows = spark.sql(QUERY).repartition(args.partitions, "event_id")
        rows.write.mode("errorifexists").parquet(args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
