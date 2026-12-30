"""End-to-end AIS medallion pipeline orchestrator with run-log auditing."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ais_pipeline.config import PipelineConfig
from ais_pipeline.io_delta import (
    append_run_log,
    cache_if_supported,
    ensure_namespace,
    merge_silver,
    overwrite_gold,
    read_delta,
    release_cache,
    write_idempotent_by_source_file,
)
from ais_pipeline.transforms import (
    build_bronze_df,
    build_gold_avg_speed_by_vessel_type,
    build_gold_hourly_traffic,
    build_gold_regional_activity,
    build_gold_ships_per_day,
    deduplicate_silver_batch,
    split_silver_and_rejected,
)


@dataclass(frozen=True)
class RunResult:
    """Structured summary of a completed pipeline run."""

    run_id: str
    status: str
    source_path: str
    rows_in: int
    rows_clean: int
    rows_duplicate: int
    rows_rejected: int
    run_duration_sec: float
    data_delay_hours: float | None
    error_message: str | None = None


def _read_raw_csv(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read input CSV file(s) as raw strings and attach `_source_file`."""
    input_path = config.input_path
    if config.mode == "local":
        p = Path(input_path)
        if not p.exists():
            raise FileNotFoundError(f"Input path does not exist: {input_path}")
        if p.is_dir():
            csv_files = sorted(p.glob("*.csv"))
            if not csv_files:
                raise FileNotFoundError(f"No .csv files found in directory: {input_path}")
            read_target = [str(f) for f in csv_files]
        else:
            if p.stat().st_size == 0:
                raise ValueError(f"Input file is empty (0 bytes): {input_path}")
            read_target = str(p)
    else:
        read_target = input_path

    raw_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .csv(read_target)
        .withColumn("_source_file", F.col("_metadata.file_name"))
    )
    return raw_df


def run_pipeline(spark: SparkSession, config: PipelineConfig) -> RunResult:
    """Execute Bronze -> Silver/Rejected -> Gold and always append a run-log entry."""
    ensure_namespace(spark, config)
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)

    rows_in = 0
    rows_clean = 0
    rows_duplicate = 0
    rows_rejected = 0
    data_delay_hours: float | None = None

    try:
        raw_df = _read_raw_csv(spark, config)
        bronze_df = cache_if_supported(
            build_bronze_df(raw_df, run_id=run_id, ingested_at=started_at), config
        )
        try:
            rows_in = bronze_df.count()
            if rows_in == 0:
                raise ValueError(
                    f"Input path '{config.input_path}' contains 0 data rows."
                )

            source_files = [
                r["_source_file"]
                for r in bronze_df.select("_source_file").distinct().collect()
            ]
            write_idempotent_by_source_file(
                spark, config, "ais_bronze", bronze_df, source_files, rows_in
            )

            valid_silver_df, rejected_df = split_silver_and_rejected(
                bronze_df, reference_time=started_at
            )
            rejected_cached = cache_if_supported(rejected_df, config)
            try:
                rows_rejected = rejected_cached.count()
                write_idempotent_by_source_file(
                    spark,
                    config,
                    "ais_rejected",
                    rejected_cached,
                    source_files,
                    rows_rejected,
                )
            finally:
                release_cache(rejected_cached, config)

            deduped_df, within_batch_dups = deduplicate_silver_batch(
                valid_silver_df, use_cache=config.use_cache
            )

            max_ts_row = deduped_df.agg(F.max("base_date_time").alias("max_ts")).collect()[0]
            max_ts = max_ts_row["max_ts"]
            if max_ts is not None:
                if max_ts.tzinfo is None:
                    max_ts = max_ts.replace(tzinfo=timezone.utc)
                data_delay_hours = round(
                    (started_at - max_ts).total_seconds() / 3600.0, 2
                )

            rows_clean, already_in_silver = merge_silver(spark, config, deduped_df)
            rows_duplicate = within_batch_dups + already_in_silver
        finally:
            release_cache(bronze_df, config)

        reconciled = rows_clean + rows_duplicate + rows_rejected
        if reconciled != rows_in:
            raise AssertionError(
                f"Row count reconciliation failed: rows_in={rows_in} != "
                f"rows_clean({rows_clean}) + rows_duplicate({rows_duplicate}) + "
                f"rows_rejected({rows_rejected}) = {reconciled}"
            )

        # Rebuild Gold summaries deterministically from full Silver table
        full_silver = cache_if_supported(read_delta(spark, config, "ais_silver"), config)
        try:
            overwrite_gold(
                spark, config, "gold_ships_per_day", build_gold_ships_per_day(full_silver)
            )
            overwrite_gold(
                spark,
                config,
                "gold_avg_speed_by_vessel_type",
                build_gold_avg_speed_by_vessel_type(full_silver),
            )
            overwrite_gold(
                spark,
                config,
                "gold_hourly_traffic",
                build_gold_hourly_traffic(full_silver),
            )
            overwrite_gold(
                spark,
                config,
                "gold_regional_activity",
                build_gold_regional_activity(full_silver),
            )
        finally:
            release_cache(full_silver, config)

        finished_at = datetime.now(timezone.utc)
        duration_sec = round((finished_at - started_at).total_seconds(), 2)

        record = {
            "run_id": run_id,
            "started_at": started_at,
            "finished_at": finished_at,
            "run_duration_sec": duration_sec,
            "source_path": config.input_path,
            "status": "SUCCESS",
            "rows_in": rows_in,
            "rows_clean": rows_clean,
            "rows_duplicate": rows_duplicate,
            "rows_rejected": rows_rejected,
            "data_delay_hours": data_delay_hours,
            "error_message": None,
        }
        append_run_log(spark, config, record)

        return RunResult(
            run_id=run_id,
            status="SUCCESS",
            source_path=config.input_path,
            rows_in=rows_in,
            rows_clean=rows_clean,
            rows_duplicate=rows_duplicate,
            rows_rejected=rows_rejected,
            run_duration_sec=duration_sec,
            data_delay_hours=data_delay_hours,
            error_message=None,
        )

    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        duration_sec = round((finished_at - started_at).total_seconds(), 2)
        error_msg = f"{type(exc).__name__}: {exc}"
        record = {
            "run_id": run_id,
            "started_at": started_at,
            "finished_at": finished_at,
            "run_duration_sec": duration_sec,
            "source_path": config.input_path,
            "status": "FAILED",
            "rows_in": rows_in,
            "rows_clean": rows_clean,
            "rows_duplicate": rows_duplicate,
            "rows_rejected": rows_rejected,
            "data_delay_hours": data_delay_hours,
            "error_message": error_msg[:1000],
        }
        append_run_log(spark, config, record)
        raise
