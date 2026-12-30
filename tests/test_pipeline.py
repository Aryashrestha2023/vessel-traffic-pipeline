"""Integration tests for full medallion run, idempotent reruns, and failure logging."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from ais_pipeline import cli
from ais_pipeline.config import PipelineConfig
from ais_pipeline.io_delta import read_delta
from ais_pipeline.pipeline import run_pipeline

HEADER = (
    "mmsi,base_date_time,longitude,latitude,sog,cog,heading,vessel_name,imo,"
    "call_sign,vessel_type,status,length,width,draft,cargo,transceiver\n"
)

SAMPLE_ROWS_DAY1 = (
    HEADER
    + "368164470,2026-01-01 00:00:03,-76.31518,36.84956,8.4,149.6,150,EASTERN BRANCH,,WDL7894,52,0,20,8,2.3,52,A\n"
    + "372973000,2026-01-01 01:00:00,-79.55075,25.77296,15.8,180.0,180,MSC PINA,IMO9123456,3FGH,71,0,294,32,12.0,71,A\n"
    + "372973000,2026-01-01 01:00:00,-79.55075,25.77296,15.8,180.0,180,MSC PINA,IMO9123456,3FGH,71,0,294,32,12.0,71,A\n"  # exact dup
    + "123456789,2026-01-01 00:03:52,-80.18397,25.79029,0.0,,,TURN TWO,,,37,,12,4,,,B\n"  # invalid MMSI
    + "366953930,2026-01-01 00:05:00,-200.0,95.0,0.0,,,BAD COORDS,,,52,0,27,16,4.0,52,A\n"  # invalid coords
)

SAMPLE_ROWS_DAY2 = (
    HEADER
    + "369053000,2026-01-02 00:10:00,-75.95622,36.92122,9.9,150.5,150,LIBERTY ISLAND,IMO9224831,WDFP,80,0,99,18,6.5,80,A\n"
)


def test_full_run_and_idempotent_rerun(spark: SparkSession, tmp_path: Path) -> None:
    day1 = tmp_path / "ais-2026-01-01.csv"
    day1.write_text(SAMPLE_ROWS_DAY1, encoding="utf-8")
    wh = str(tmp_path / "warehouse")

    cfg = PipelineConfig(mode="local", input_path=str(day1), warehouse_dir=wh)

    # First run
    res1 = run_pipeline(spark, cfg)
    assert res1.status == "SUCCESS"
    assert res1.rows_in == 5
    assert res1.rows_clean == 2
    assert res1.rows_duplicate == 1
    assert res1.rows_rejected == 2
    assert res1.rows_clean + res1.rows_duplicate + res1.rows_rejected == res1.rows_in
    assert res1.data_delay_hours is not None and res1.data_delay_hours > 0

    assert read_delta(spark, cfg, "ais_bronze").count() == 5
    assert read_delta(spark, cfg, "ais_silver").count() == 2
    assert read_delta(spark, cfg, "ais_rejected").count() == 2
    assert read_delta(spark, cfg, "gold_ships_per_day").count() == 1
    assert read_delta(spark, cfg, "gold_avg_speed_by_vessel_type").count() == 2
    assert read_delta(spark, cfg, "pipeline_run_log").count() == 1

    # Second run on the exact same file: zero new silver rows, zero bronze/rejected dupes
    res2 = run_pipeline(spark, cfg)
    assert res2.status == "SUCCESS"
    assert res2.rows_in == 5
    assert res2.rows_clean == 0
    assert res2.rows_duplicate == 3  # 1 within-batch + 2 already in silver
    assert res2.rows_rejected == 2
    assert res2.rows_clean + res2.rows_duplicate + res2.rows_rejected == res2.rows_in

    assert read_delta(spark, cfg, "ais_bronze").count() == 5
    assert read_delta(spark, cfg, "ais_silver").count() == 2
    assert read_delta(spark, cfg, "ais_rejected").count() == 2
    assert read_delta(spark, cfg, "pipeline_run_log").count() == 2

    # Third run with a second day's file: appends new silver row & updates gold
    day2 = tmp_path / "ais-2026-01-02.csv"
    day2.write_text(SAMPLE_ROWS_DAY2, encoding="utf-8")
    cfg2 = PipelineConfig(mode="local", input_path=str(day2), warehouse_dir=wh)
    res3 = run_pipeline(spark, cfg2)
    assert res3.rows_clean == 1
    assert read_delta(spark, cfg2, "ais_silver").count() == 3
    assert read_delta(spark, cfg2, "gold_ships_per_day").count() == 2


def test_broken_input_logs_failed_run(spark: SparkSession, tmp_path: Path) -> None:
    broken = tmp_path / "broken.csv"
    broken.write_text("bad_col1,bad_col2\nfoo,bar\n", encoding="utf-8")
    wh = str(tmp_path / "warehouse")
    cfg = PipelineConfig(mode="local", input_path=str(broken), warehouse_dir=wh)

    with pytest.raises(ValueError, match="missing required AIS columns"):
        run_pipeline(spark, cfg)

    logs = read_delta(spark, cfg, "pipeline_run_log").collect()
    assert len(logs) == 1
    assert logs[0]["status"] == "FAILED"
    assert "missing required AIS columns" in logs[0]["error_message"]
    assert logs[0]["rows_in"] == 0


def test_empty_file_logs_failed_run(spark: SparkSession, tmp_path: Path) -> None:
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    wh = str(tmp_path / "warehouse")
    cfg = PipelineConfig(mode="local", input_path=str(empty), warehouse_dir=wh)

    with pytest.raises(ValueError, match="empty"):
        run_pipeline(spark, cfg)

    logs = read_delta(spark, cfg, "pipeline_run_log").collect()
    assert len(logs) == 1
    assert logs[0]["status"] == "FAILED"
    assert "empty" in logs[0]["error_message"].lower()


@pytest.fixture
def serverless_like_spark(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> SparkSession:
    """Local session that rejects DataFrame caching, like serverless environment version 2."""

    def reject(*args: object, **kwargs: object) -> None:
        raise RuntimeError("[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE is not supported")

    df_class = type(spark.range(1))
    assert issubclass(df_class, DataFrame)
    for method in ("cache", "persist", "unpersist"):
        monkeypatch.setattr(df_class, method, reject)

    location = (tmp_path / "ais_uc_test").as_uri()
    spark.sql(f"CREATE SCHEMA spark_catalog.ais_uc_test LOCATION '{location}'")
    yield spark
    spark.sql("DROP SCHEMA spark_catalog.ais_uc_test CASCADE")


def _job_args(input_path: Path) -> list[str]:
    return [
        "ais-pipeline-job",
        "--mode", "unity_catalog",
        "--input-path", input_path.as_posix(),
        "--catalog", "spark_catalog",
        "--schema", "ais_uc_test",
        "--show-summary",
    ]  # fmt: skip


def test_job_entry_point_loads_tables_without_caching(
    serverless_like_spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    volume = tmp_path / "raw_ais"
    volume.mkdir()
    (volume / "ais-2026-01-01.csv").write_text(SAMPLE_ROWS_DAY1, encoding="utf-8")
    (volume / "ais-2026-01-02.csv").write_text(SAMPLE_ROWS_DAY2, encoding="utf-8")
    monkeypatch.setattr("sys.argv", _job_args(volume))

    cli.job_main()
    cli.job_main()

    cfg = PipelineConfig(
        mode="unity_catalog", input_path="", catalog="spark_catalog", schema="ais_uc_test"
    )
    assert read_delta(serverless_like_spark, cfg, "ais_bronze").count() == 6
    assert read_delta(serverless_like_spark, cfg, "ais_silver").count() == 3
    assert read_delta(serverless_like_spark, cfg, "ais_rejected").count() == 2
    logs = read_delta(serverless_like_spark, cfg, "pipeline_run_log").orderBy("started_at").collect()
    assert [(r["status"], r["rows_clean"], r["rows_duplicate"]) for r in logs] == [
        ("SUCCESS", 3, 1),
        ("SUCCESS", 0, 4),
    ]


def test_job_entry_point_raises_when_pipeline_fails(
    serverless_like_spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = tmp_path / "broken.csv"
    broken.write_text("bad_col1,bad_col2\nfoo,bar\n", encoding="utf-8")
    monkeypatch.setattr("sys.argv", _job_args(broken))

    with pytest.raises(RuntimeError, match="AIS pipeline failed"):
        cli.job_main()
