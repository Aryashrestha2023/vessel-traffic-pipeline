"""CLI entry point for both local Spark runs and Databricks wheel jobs."""

from __future__ import annotations

import argparse
import sys

from ais_pipeline.config import PipelineConfig
from ais_pipeline.io_delta import read_delta, table_exists
from ais_pipeline.pipeline import run_pipeline
from ais_pipeline.spark_session import get_databricks_session, get_spark_session


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ais-pipeline",
        description="Run the NOAA AIS Bronze -> Silver/Rejected -> Gold Delta pipeline.",
    )
    parser.add_argument(
        "--mode",
        choices=("local", "unity_catalog"),
        default="local",
        help="Storage mode: 'local' Delta paths or Databricks 'unity_catalog' tables.",
    )
    parser.add_argument(
        "--input-path",
        required=True,
        help="Path to CSV file or folder (e.g. data/raw or /Volumes/workspace/ais_dev/raw_ais).",
    )
    parser.add_argument(
        "--warehouse-dir",
        default="warehouse",
        help="Base folder for local Delta tables (used when --mode local).",
    )
    parser.add_argument(
        "--catalog",
        default="workspace",
        help="Unity Catalog catalog name (used when --mode unity_catalog).",
    )
    parser.add_argument(
        "--schema",
        default="ais_dev",
        help="Unity Catalog schema name (used when --mode unity_catalog).",
    )
    parser.add_argument(
        "--show-summary",
        action="store_true",
        help="Print table counts and sample Gold outputs after the run.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = PipelineConfig(
        mode=args.mode,
        input_path=args.input_path,
        warehouse_dir=args.warehouse_dir,
        catalog=args.catalog,
        schema=args.schema,
    )

    spark = get_databricks_session() if config.mode == "unity_catalog" else get_spark_session()
    try:
        result = run_pipeline(spark, config)
    except Exception as exc:
        print(f"PIPELINE FAILED (logged to pipeline_run_log): {type(exc).__name__}: {exc}", file=sys.stderr)
        if args.show_summary and table_exists(spark, config, "pipeline_run_log"):
            print("\nLatest pipeline_run_log entries:")
            read_delta(spark, config, "pipeline_run_log").orderBy("started_at", ascending=False).show(5, truncate=100)
        return 1

    print("=" * 72)
    print(f"AIS PIPELINE RUN COMPLETE ({result.status})")
    print(f"  run_id:           {result.run_id}")
    print(f"  source_path:      {result.source_path}")
    print(f"  namespace:        {config.namespace}")
    print(f"  rows_in:          {result.rows_in:,}")
    print(f"  rows_clean:       {result.rows_clean:,}")
    print(f"  rows_duplicate:   {result.rows_duplicate:,}")
    print(f"  rows_rejected:    {result.rows_rejected:,}")
    print(
        f"  reconciled:       {result.rows_clean + result.rows_duplicate + result.rows_rejected:,} "
        f"== {result.rows_in:,} (OK)"
    )
    print(f"  run_duration_sec: {result.run_duration_sec:.2f}s")
    print(f"  data_delay_hours: {result.data_delay_hours}")
    print("=" * 72)

    if args.show_summary:
        for t in (
            "ais_bronze",
            "ais_silver",
            "ais_rejected",
            "gold_ships_per_day",
            "gold_avg_speed_by_vessel_type",
            "gold_hourly_traffic",
            "gold_regional_activity",
            "pipeline_run_log",
        ):
            if table_exists(spark, config, t):
                cnt = read_delta(spark, config, t).count()
                print(f"  table {t:<32} rows = {cnt:,}")

        print("\n--- gold_ships_per_day ---")
        read_delta(spark, config, "gold_ships_per_day").show(20, truncate=False)
        print("--- gold_avg_speed_by_vessel_type (top 10) ---")
        read_delta(spark, config, "gold_avg_speed_by_vessel_type").show(10, truncate=False)
        print("--- ais_rejected reasons ---")
        read_delta(spark, config, "ais_rejected").groupBy("rejection_reason").count().show(10, truncate=False)
        print("--- pipeline_run_log ---")
        read_delta(spark, config, "pipeline_run_log").orderBy("started_at", ascending=False).show(10, truncate=80)

    return 0


def job_main() -> None:
    """Databricks wheel task entry point.

    Databricks calls this function and ignores its return value, so a failure has to
    raise for the task to fail, retry and send the alert email.
    """
    exit_code = main()
    if exit_code != 0:
        raise RuntimeError("AIS pipeline failed. See the output above and pipeline_run_log.")


if __name__ == "__main__":
    raise SystemExit(main())
