"""Bronze -> Silver: validate, clean and deduplicate one month of yellow-taxi trips.

* Enforces an explicit schema (the TLC files drift in types/casing over the years).
* Applies rule-based data-quality checks; rejected rows go to a quarantine area
  together with the rule they failed, instead of being silently dropped.
* Writes a quality report to governance.quality_runs and fails the run (without
  touching silver) if the reject ratio exceeds a threshold.
* Data minimisation: only the columns needed downstream are kept.

Usage: spark-submit bronze_to_silver.py --year 2024 --month 1 [--max-reject-ratio 0.10]
"""
from __future__ import annotations

import argparse
import json
import sys

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F

from common import QUARANTINE, TRIPS_SILVER, bronze_month_path, build_spark, jdbc_options

# (rule name, condition that marks a row as INVALID); first matching rule wins
def quality_rules(year: int, month: int) -> list[tuple[str, F.Column]]:
    duration_min = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60
    return [
        ("missing_timestamp", F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull()),
        ("pickup_outside_period",
         (F.year("pickup_ts") != year) | (F.month("pickup_ts") != month)),
        ("non_positive_duration", duration_min <= 0),
        ("duration_over_6h", duration_min > 360),
        ("invalid_distance", F.col("trip_distance").isNull()
         | (F.col("trip_distance") <= 0) | (F.col("trip_distance") > 200)),
        ("invalid_amount", F.col("fare_amount").isNull() | (F.col("fare_amount") < 0)
         | (F.col("fare_amount") > 1000) | (F.col("total_amount") < 0)),
        ("invalid_passenger_count", (F.col("passenger_count") < 0) | (F.col("passenger_count") > 8)),
        ("unknown_location", F.col("pickup_zone_id").isNull() | F.col("dropoff_zone_id").isNull()
         | ~F.col("pickup_zone_id").between(1, 265) | ~F.col("dropoff_zone_id").between(1, 265)),
    ]


def conform(raw: DataFrame) -> DataFrame:
    """Explicit target schema + snake_case names (column lookup is case-insensitive)."""
    return raw.select(
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_ts"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_ts"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance"),
        F.col("RatecodeID").cast("int").alias("rate_code_id"),
        F.col("PULocationID").cast("int").alias("pickup_zone_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_zone_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("tip_amount").cast("double").alias("tip_amount"),
        F.col("tolls_amount").cast("double").alias("tolls_amount"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
        F.col("airport_fee").cast("double").alias("airport_fee"),
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument("--max-reject-ratio", type=float, default=0.10)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    spark = build_spark(f"bronze_to_silver_{args.year}_{args.month:02d}")
    trips = conform(spark.read.parquet(bronze_month_path(args.year, args.month)))

    reason = F.lit(None).cast("string")
    for name, invalid in reversed(quality_rules(args.year, args.month)):
        reason = F.when(invalid, F.lit(name)).otherwise(reason)
    checked = trips.withColumn("reject_reason", reason).persist(StorageLevel.MEMORY_AND_DISK)

    rows_in = checked.count()
    reasons = {r["reject_reason"]: r["count"] for r in
               checked.where(F.col("reject_reason").isNotNull()).groupBy("reject_reason").count().collect()}
    rows_rejected = sum(reasons.values())

    valid = checked.where(F.col("reject_reason").isNull()).drop("reject_reason")
    clean = valid.dropDuplicates()
    rows_out = clean.count()
    duplicates = (rows_in - rows_rejected) - rows_out
    reject_ratio = rows_rejected / rows_in if rows_in else 1.0
    passed = rows_in > 0 and reject_ratio <= args.max_reject_ratio

    report = spark.createDataFrame(
        [("nyc_taxi_yellow", args.year, args.month, rows_in, rows_out, rows_rejected,
          duplicates, json.dumps(reasons), reject_ratio, passed, args.run_id)],
        "dataset string, year int, month int, rows_in long, rows_out long, rows_rejected long, "
        "duplicates long, reject_reasons string, reject_ratio double, passed boolean, run_id string",
    )
    report.write.format("jdbc").options(**jdbc_options("governance.quality_runs")).mode("append").save()
    print(f"[quality] in={rows_in} out={rows_out} rejected={rows_rejected} "
          f"dupes={duplicates} ratio={reject_ratio:.4f} reasons={reasons} passed={passed}")

    if not passed:
        print(f"[quality] FAILED: reject ratio above {args.max_reject_ratio}; silver not updated",
              file=sys.stderr)
        return 1

    period = {"year": F.lit(args.year), "month": F.lit(args.month)}
    (clean.withColumn("trip_duration_min",
                      F.round((F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60, 2))
          .withColumns(period)
          .repartition(4)
          .write.mode("overwrite").partitionBy("year", "month").parquet(TRIPS_SILVER))

    (checked.where(F.col("reject_reason").isNotNull())
            .withColumns(period)
            .write.mode("overwrite").partitionBy("year", "month").parquet(QUARANTINE))

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
