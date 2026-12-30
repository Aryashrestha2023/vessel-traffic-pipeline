"""Idempotent Delta Lake I/O supporting both local paths and Unity Catalog."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ais_pipeline.config import PipelineConfig
from ais_pipeline.schemas import RUN_LOG_SCHEMA


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def cache_if_supported(df: DataFrame, config: PipelineConfig) -> DataFrame:
    return df.cache() if config.use_cache else df


def release_cache(df: DataFrame, config: PipelineConfig) -> None:
    if config.use_cache:
        df.unpersist()


def ensure_namespace(spark: SparkSession, config: PipelineConfig) -> None:
    """Ensure the local warehouse directory or Unity Catalog schema exists."""
    if config.mode == "local":
        Path(config.warehouse_dir).mkdir(parents=True, exist_ok=True)
    else:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{config.schema}")


def table_exists(spark: SparkSession, config: PipelineConfig, table_name: str) -> bool:
    """Check whether a Delta table already exists in the configured backend."""
    ref = config.table_ref(table_name)
    if config.mode == "local":
        return DeltaTable.isDeltaTable(spark, ref)
    return spark.catalog.tableExists(ref)


def read_delta(spark: SparkSession, config: PipelineConfig, table_name: str) -> DataFrame:
    """Read a Delta table by path (local) or 3-part name (Unity Catalog)."""
    ref = config.table_ref(table_name)
    if config.mode == "local":
        return spark.read.format("delta").load(ref)
    return spark.read.table(ref)


def _get_delta_table(
    spark: SparkSession, config: PipelineConfig, table_name: str
) -> DeltaTable:
    ref = config.table_ref(table_name)
    if config.mode == "local":
        return DeltaTable.forPath(spark, ref)
    return DeltaTable.forName(spark, ref)


def _write_new_delta(
    df: DataFrame,
    config: PipelineConfig,
    table_name: str,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
    options: dict[str, str] | None = None,
) -> None:
    ref = config.table_ref(table_name)
    writer = df.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    if options:
        for key, val in options.items():
            writer = writer.option(key, val)
    if config.mode == "local":
        writer.save(ref)
    else:
        writer.saveAsTable(ref)


def write_idempotent_by_source_file(
    spark: SparkSession,
    config: PipelineConfig,
    table_name: str,
    df: DataFrame,
    source_files: list[str],
    row_count: int,
) -> None:
    """Atomically replace only rows belonging to `source_files` so reruns never duplicate."""
    if not table_exists(spark, config, table_name):
        _write_new_delta(df, config, table_name, mode="overwrite")
        return

    if not source_files:
        return

    predicate = "_source_file IN (" + ", ".join(_sql_quote(f) for f in sorted(set(source_files))) + ")"
    if row_count == 0:
        # Clear any stale rows from an earlier load of the same file(s)
        _get_delta_table(spark, config, table_name).delete(predicate)
        return

    _write_new_delta(
        df,
        config,
        table_name,
        mode="overwrite",
        options={"replaceWhere": predicate},
    )


def merge_silver(
    spark: SparkSession,
    config: PipelineConfig,
    deduped_df: DataFrame,
) -> tuple[int, int]:
    """Merge deduplicated valid rows into `ais_silver` partitioned by `event_date`.

    Returns (rows_clean_inserted, rows_already_in_silver).
    """
    deduped_cached = cache_if_supported(deduped_df, config)
    try:
        total_deduped = deduped_cached.count()
        if not table_exists(spark, config, "ais_silver"):
            _write_new_delta(
                deduped_cached,
                config,
                "ais_silver",
                mode="overwrite",
                partition_by=["event_date"],
            )
            return total_deduped, 0

        existing_keys = read_delta(spark, config, "ais_silver").select(
            "mmsi", "base_date_time"
        )
        already_existing = (
            deduped_cached.select("mmsi", "base_date_time")
            .join(existing_keys, on=["mmsi", "base_date_time"], how="inner")
            .count()
        )
        rows_clean = total_deduped - already_existing

        target = _get_delta_table(spark, config, "ais_silver")
        (
            target.alias("t")
            .merge(
                deduped_cached.alias("s"),
                "t.mmsi = s.mmsi AND t.base_date_time = s.base_date_time",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        return rows_clean, already_existing
    finally:
        release_cache(deduped_cached, config)


def overwrite_gold(
    spark: SparkSession,
    config: PipelineConfig,
    table_name: str,
    df: DataFrame,
) -> None:
    """Atomically overwrite a Gold summary table from the full Silver table."""
    _write_new_delta(
        df,
        config,
        table_name,
        mode="overwrite",
        options={"overwriteSchema": "true"},
    )


def append_run_log(
    spark: SparkSession,
    config: PipelineConfig,
    record: dict[str, Any],
) -> None:
    """Append one audit record (SUCCESS or FAILED) to `pipeline_run_log`."""
    row_tuple = (
        record["run_id"],
        record["started_at"],
        record["finished_at"],
        float(record["run_duration_sec"]),
        record["source_path"],
        record["status"],
        int(record["rows_in"]),
        int(record["rows_clean"]),
        int(record["rows_duplicate"]),
        int(record["rows_rejected"]),
        None if record["data_delay_hours"] is None else float(record["data_delay_hours"]),
        record["error_message"],
    )
    log_df = spark.createDataFrame([row_tuple], schema=RUN_LOG_SCHEMA)
    _write_new_delta(log_df, config, "pipeline_run_log", mode="append")
