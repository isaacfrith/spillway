"""FZ-002: allow AQE to broadcast a filtered content dimension."""

import argparse

QUERY = """
    WITH titles AS (
        SELECT id AS title_id, id % 16 AS genre
        FROM range(10000) AS catalog(id) WHERE id % 7 <> 0
    )
    SELECT genre, count(*) AS event_count, cast(sum(event_id) AS BIGINT) AS event_id_sum,
           cast(sum(playback_position_ms) AS BIGINT) AS playback_ms
    FROM events LEFT JOIN titles ON events.content_id = titles.title_id
    GROUP BY genre
"""


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    try:
        spark.read.parquet(args.input).createOrReplaceTempView("events")
        spark.sql(QUERY).write.mode("errorifexists").parquet(args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
