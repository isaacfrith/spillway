"""Trusted Spark adapter. The approved transformation contains only data."""

import argparse
import json

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--transform", required=True)
    args = parser.parse_args()
    plan = json.loads(args.transform)
    spark = SparkSession.builder.getOrCreate()
    try:
        events = spark.read.parquet(args.input)
        if plan["event_type"] is not None:
            events = events.filter(events.event_type == plan["event_type"])
        grouped = events.groupBy(*plan["keys"])
        result = grouped.sum(plan["total"]) if plan["total"] else grouped.count()
        result.write.mode("errorifexists").parquet(args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
