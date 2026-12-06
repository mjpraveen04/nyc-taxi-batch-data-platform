"""Silver -> Gold: build the quarterly ML feature set "zone_hourly_demand".

One row per pickup zone and hour, with demand and trip statistics. The result is
written (1) as partitioned Parquet in the gold bucket for bulk download and
(2) into a Postgres staging table, which Airflow publishes atomically.

Usage: spark-submit silver_to_gold.py --year 2024 --quarter 1
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import functions as F

from common import FEATURES_GOLD, TRIPS_SILVER, ZONES_BRONZE, build_spark, jdbc_options

CARD_PAYMENT = 1  # tips are only recorded for card payments


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--quarter", type=int, choices=[1, 2, 3, 4], required=True)
    args = parser.parse_args()
    months = [3 * args.quarter - 2 + i for i in range(3)]

    spark = build_spark(f"silver_to_gold_{args.year}_Q{args.quarter}")

    trips = (spark.read.parquet(TRIPS_SILVER)
             .where((F.col("year") == args.year) & F.col("month").isin(months)))

    present = sorted(r["month"] for r in trips.select("month").distinct().collect())
    if present != months:
        print(f"[gold] quarter incomplete: expected months {months}, found {present}", file=sys.stderr)
        return 1

    zones = (spark.read.option("header", True).csv(ZONES_BRONZE)
             .select(F.col("LocationID").cast("int").alias("pickup_zone_id"),
                     F.col("Borough").alias("borough"), F.col("Zone").alias("zone")))

    features = (
        trips.withColumn("pickup_hour", F.date_trunc("hour", "pickup_ts"))
        .withColumn("tip_pct", F.when((F.col("payment_type") == CARD_PAYMENT) & (F.col("fare_amount") > 0),
                                      F.col("tip_amount") / F.col("fare_amount")))
        .groupBy("pickup_zone_id", "pickup_hour")
        .agg(F.count("*").cast("int").alias("trip_count"),
             F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance"),
             F.round(F.avg("trip_duration_min"), 3).alias("avg_trip_duration_min"),
             F.round(F.avg("fare_amount"), 3).alias("avg_fare_amount"),
             F.round(F.avg("tip_pct"), 4).alias("avg_tip_pct"),
             F.round(F.avg("passenger_count"), 3).alias("avg_passenger_count"),
             F.round(F.sum("total_amount"), 2).alias("total_revenue"))
        .join(F.broadcast(zones), "pickup_zone_id", "left")
        .withColumn("hour_of_day", F.hour("pickup_hour"))
        .withColumn("day_of_week", F.dayofweek("pickup_hour"))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
        .withColumn("year", F.lit(args.year))
        .withColumn("quarter", F.lit(args.quarter))
        .select("year", "quarter", "pickup_zone_id", "borough", "zone", "pickup_hour",
                "hour_of_day", "day_of_week", "is_weekend", "trip_count", "avg_trip_distance",
                "avg_trip_duration_min", "avg_fare_amount", "avg_tip_pct", "avg_passenger_count",
                "total_revenue")
        .cache()
    )

    rows = features.count()
    (features.repartition(2).write.mode("overwrite")
             .partitionBy("year", "quarter").parquet(FEATURES_GOLD))
    (features.write.format("jdbc").options(**jdbc_options("features.stg_zone_hourly_demand"))
             .option("truncate", "true").option("batchsize", "10000")
             .mode("overwrite").save())

    print(f"[gold] {args.year}-Q{args.quarter}: {rows} feature rows written")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
