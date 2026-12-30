#!/usr/bin/env python3
"""Benchmark a real PySpark/Delta query optimization on real NOAA AIS data.

Business query:
  Identify AIS position reports within 50 nautical miles of the Port of
  New York / New Jersey (40.6681 N, 74.0451 W), enrich them with the
  per-vessel dimension table (`vessel_dim`, ~15k vessels), and summarize
  distinct ships, reports, average speed, and average vessel length by
  `vessel_category`.

Compares two implementations producing identical output:
  BEFORE (slow — common PySpark antipatterns):
    1. Computes Haversine distance with a Python `@F.udf` (forces JVM <-> Python
       row-by-row serialization for all ~750k rows).
    2. Joins the entire `ais_silver` table with `vessel_dim` using a shuffle
       Sort-Merge Join (`autoBroadcastJoinThreshold = -1`) BEFORE filtering by
       distance.

  AFTER (optimized — idiomatic Spark SQL + Catalyst/Tungsten):
    1. Computes Haversine distance with native Spark SQL trig expressions
       (runs inside JVM whole-stage codegen with zero Python serialization).
    2. Applies column pruning and filters to <= 50 nm BEFORE joining (drops
       >90% of rows early).
    3. Uses `F.broadcast(vessel_dim)` (Broadcast Hash Join, eliminating the
       full shuffle of the fact table).

Runs 1 warmup + N alternating timed iterations (default 7) and verifies exact
output equality between Before and After.
"""

from __future__ import annotations

import argparse
import importlib.metadata
import math
import os
import platform
import shutil
import statistics
import tempfile
import time
from pathlib import Path

import pyspark
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from ais_pipeline.spark_session import get_spark_session

# Port of New York / New Jersey entrance (Upper Bay)
PORT_LAT = 40.6681
PORT_LON = -74.0451
EARTH_RADIUS_NM = 3440.065
MAX_RADIUS_NM = 50.0


@F.udf(DoubleType())
def _haversine_nm_udf(lat: float, lon: float) -> float:
    """Row-by-row Python UDF (slow: serializes every row between JVM and Python)."""
    lat1 = math.radians(lat)
    lon1 = math.radians(lon)
    lat2 = math.radians(PORT_LAT)
    lon2 = math.radians(PORT_LON)
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat / 2.0) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_NM * math.asin(math.sqrt(a))


def _haversine_nm_native(lat_col: F.Column, lon_col: F.Column) -> F.Column:
    """Native Spark SQL Haversine expression (fast: JVM Tungsten codegen)."""
    lat1 = F.radians(lat_col)
    lon1 = F.radians(lon_col)
    lat2 = F.lit(math.radians(PORT_LAT))
    lon2 = F.lit(math.radians(PORT_LON))
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = F.pow(F.sin(dlat / 2.0), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2.0), 2)
    return F.lit(2.0 * EARTH_RADIUS_NM) * F.asin(F.sqrt(a))


def build_vessel_dim(silver_df: DataFrame) -> DataFrame:
    """Create a per-vessel dimension table (1 row per distinct MMSI)."""
    w = Window.partitionBy("mmsi").orderBy(F.col("base_date_time").desc())
    return (
        silver_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "mmsi",
            F.coalesce(F.col("vessel_name"), F.lit("UNNAMED")).alias("registered_name"),
            F.coalesce(F.col("length"), F.lit(0.0)).alias("registered_length_m"),
        )
    )


def slow_query(spark: SparkSession, silver_path: str, dim_path: str) -> DataFrame:
    """Unoptimized: join all rows via SortMergeJoin, then filter with Python UDF."""
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    fact = spark.read.format("delta").load(silver_path)
    dim = spark.read.format("delta").load(dim_path)
    return (
        fact.join(dim, on="mmsi", how="inner")
        .withColumn("dist_nm", _haversine_nm_udf(F.col("latitude"), F.col("longitude")))
        .filter(F.col("dist_nm") <= MAX_RADIUS_NM)
        .groupBy("vessel_category")
        .agg(
            F.countDistinct("mmsi").alias("distinct_vessels"),
            F.count("*").alias("position_reports"),
            F.round(F.avg("sog"), 2).alias("avg_sog_knots"),
            F.round(F.avg("registered_length_m"), 1).alias("avg_length_m"),
        )
        .orderBy("vessel_category")
    )


def fast_query(spark: SparkSession, silver_path: str, dim_path: str) -> DataFrame:
    """Optimized: column pruning + native SQL filter BEFORE BroadcastHashJoin."""
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    fact = spark.read.format("delta").load(silver_path).select(
        "mmsi", "latitude", "longitude", "vessel_category", "sog"
    )
    dim = spark.read.format("delta").load(dim_path).select("mmsi", "registered_length_m")
    # Cheap bounding-box pre-filter (~1 deg lat ~= 60 nm) plus exact native Haversine
    near_port = fact.filter(
        (F.col("latitude").between(PORT_LAT - 1.0, PORT_LAT + 1.0))
        & (F.col("longitude").between(PORT_LON - 1.5, PORT_LON + 1.5))
    ).filter(_haversine_nm_native(F.col("latitude"), F.col("longitude")) <= MAX_RADIUS_NM)

    return (
        near_port.join(F.broadcast(dim), on="mmsi", how="inner")
        .groupBy("vessel_category")
        .agg(
            F.countDistinct("mmsi").alias("distinct_vessels"),
            F.count("*").alias("position_reports"),
            F.round(F.avg("sog"), 2).alias("avg_sog_knots"),
            F.round(F.avg("registered_length_m"), 1).alias("avg_length_m"),
        )
        .orderBy("vessel_category")
    )


def _plan_text(df: DataFrame) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark Before vs After Spark/Delta query optimization on real AIS data."
    )
    parser.add_argument(
        "--warehouse-dir",
        default="warehouse",
        help="Path to local warehouse containing ais_silver (default: warehouse).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=7,
        help="Number of timed alternating iterations per variant (default: 7, min 5).",
    )
    args = parser.parse_args(argv)
    if args.runs < 5:
        raise SystemExit("--runs must be at least 5 for reliable median/range measurement.")

    silver_path = str(Path(args.warehouse_dir).resolve() / "ais_silver")
    spark = get_spark_session(app_name="ais-query-benchmark", shuffle_partitions=8)
    delta_ver = importlib.metadata.version("delta-spark")

    silver_df = spark.read.format("delta").load(silver_path)
    total_rows = silver_df.count()
    days_present = [
        str(r["event_date"])
        for r in silver_df.select("event_date").distinct().orderBy("event_date").collect()
    ]

    tmp_dir = Path(tempfile.mkdtemp(prefix="ais_bench_"))
    try:
        dim_path = tmp_dir / "vessel_dim"
        dim_df = build_vessel_dim(silver_df)
        dim_count = dim_df.count()
        dim_df.coalesce(1).write.format("delta").mode("overwrite").save(str(dim_path))

        # Warmup + exact correctness verification
        before_rows = slow_query(spark, silver_path, str(dim_path)).collect()
        after_rows = fast_query(spark, silver_path, str(dim_path)).collect()
        if before_rows != after_rows:
            raise AssertionError(
                f"Result mismatch between Before ({len(before_rows)} rows) and After ({len(after_rows)} rows)!\n"
                f"Before: {before_rows}\nAfter:  {after_rows}"
            )

        before_plan = _plan_text(slow_query(spark, silver_path, str(dim_path)))
        after_plan = _plan_text(fast_query(spark, silver_path, str(dim_path)))

        before_times: list[float] = []
        after_times: list[float] = []

        for i in range(args.runs):
            t0 = time.perf_counter()
            slow_query(spark, silver_path, str(dim_path)).collect()
            before_times.append(time.perf_counter() - t0)

            t1 = time.perf_counter()
            fast_query(spark, silver_path, str(dim_path)).collect()
            after_times.append(time.perf_counter() - t1)

            print(
                f"  Run {i + 1}/{args.runs}: "
                f"Before = {before_times[-1]:.3f}s | After = {after_times[-1]:.3f}s"
            )

        b_med = statistics.median(before_times)
        a_med = statistics.median(after_times)
        speedup = b_med / a_med if a_med > 0 else 0.0
        pct_faster = ((b_med - a_med) / b_med * 100.0) if b_med > 0 else 0.0

        print("\n" + "=" * 76)
        print("AIS QUERY OPTIMIZATION BENCHMARK RESULTS")
        print("=" * 76)
        print(f"Environment:     Local Spark {pyspark.__version__} + Delta {delta_ver}")
        print(f"Machine:         {platform.system()} {platform.machine()}, {os.cpu_count()} vCPUs")
        print(
            f"Fact table:      ais_silver ({total_rows:,} real NOAA rows across "
            f"{len(days_present)} days: {', '.join(days_present)})"
        )
        print(f"Dimension table: vessel_dim ({dim_count:,} distinct vessels)")
        print(f"Query:           Vessels within {MAX_RADIUS_NM:.0f} nm of Port of NY/NJ ({PORT_LAT}N, {PORT_LON}W)")
        print(f"Correctness:     EXACT MATCH ({len(after_rows)} vessel categories)")
        print(f"Iterations:      {args.runs} alternating runs each (after 1 warmup)")
        print()
        print(
            f"BEFORE (SortMergeJoin on full table + Python UDF Haversine):\n"
            f"  median = {b_med:.3f}s  (range: {min(before_times):.3f}s - {max(before_times):.3f}s)"
        )
        print(
            f"AFTER  (Native SQL Haversine + filter-before-join + BroadcastHashJoin):\n"
            f"  median = {a_med:.3f}s  (range: {min(after_times):.3f}s - {max(after_times):.3f}s)"
        )
        print(f"\nSpeedup:         {speedup:.2f}x faster ({pct_faster:.1f}% reduction in median latency)")
        print()
        print("Physical plan verification:")
        print(f"  Before uses BatchEvalPython (UDF): {'BatchEvalPython' in before_plan}")
        print(f"  Before uses SortMergeJoin:         {'SortMergeJoin' in before_plan}")
        print(f"  After uses BatchEvalPython (UDF):  {'BatchEvalPython' in after_plan}")
        print(f"  After uses BroadcastHashJoin:      {'BroadcastHashJoin' in after_plan}")
        print("=" * 76)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        spark.stop()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
