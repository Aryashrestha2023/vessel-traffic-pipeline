"""Unit tests for AIS schema normalization, validation/quarantine rules, and dedup."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

from ais_pipeline.schemas import RAW_COLUMNS
from ais_pipeline.transforms import (
    build_bronze_df,
    deduplicate_silver_batch,
    normalize_raw_columns,
    split_silver_and_rejected,
)

REF_TIME = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)


def _row(**overrides: str | None) -> tuple[str | None, ...]:
    base = {
        "mmsi": "368164470",
        "base_date_time": "2026-01-01 00:00:03",
        "longitude": "-76.31518",
        "latitude": "36.84956",
        "sog": "8.4",
        "cog": "149.6",
        "heading": "150",
        "vessel_name": "EASTERN BRANCH",
        "imo": "IMO9224831",
        "call_sign": "WDL7894",
        "vessel_type": "52",
        "status": "0",
        "length": "20",
        "width": "8",
        "draft": "2.3",
        "cargo": "52",
        "transceiver": "A",
    }
    base.update(overrides)
    return tuple(base[c] for c in RAW_COLUMNS)


def test_valid_rows_and_quarantine_reasons(spark: SparkSession) -> None:
    rows = [
        _row(),  # valid
        _row(mmsi="123456789", vessel_name="TURN TWO"),  # real placeholder MMSI (MID 123 < 201)
        _row(mmsi="941218891", vessel_name="SCANDIA BUOY 1"),  # non-ship prefix 9
        _row(mmsi="333333333"),  # repeated placeholder MMSI
        _row(mmsi="", base_date_time="2026-01-01 00:01:00"),  # missing MMSI
        _row(latitude="95.5", base_date_time="2026-01-01 00:02:00"),  # lat > 90
        _row(longitude="-190.0", base_date_time="2026-01-01 00:03:00"),  # lon < -180
        _row(latitude="0.0", longitude="0.0", base_date_time="2026-01-01 00:04:00"),  # Null Island
        _row(base_date_time="not-a-timestamp"),  # unparseable timestamp
        _row(base_date_time="2005-01-01 00:00:00"),  # pre-2009 timestamp
        _row(base_date_time="2030-01-01 00:00:00"),  # future timestamp
        _row(sog="102.3", base_date_time="2026-01-01 00:05:00"),  # AIS sentinel speed
        _row(sog="-2.0", base_date_time="2026-01-01 00:06:00"),  # negative speed
        _row(mmsi="bad", latitude="999", base_date_time="oops"),  # multiple reasons
        _row(sog="", heading="511", base_date_time="2026-01-01 00:07:00"),  # blank sog ok; 511 heading -> null
    ]
    raw_df = spark.createDataFrame(rows, schema=list(RAW_COLUMNS))
    bronze_df = build_bronze_df(raw_df, run_id="test-run", ingested_at=REF_TIME)
    valid_df, rejected_df = split_silver_and_rejected(bronze_df, reference_time=REF_TIME)

    valid = valid_df.orderBy("base_date_time").collect()
    rejected = rejected_df.collect()

    assert len(valid) == 2
    assert valid[0]["vessel_category"] == "Tug & Tow"
    assert valid[0]["heading"] == 150
    assert valid[1]["sog"] is None
    assert valid[1]["heading"] is None  # 511 = AIS "not available"

    assert len(rejected) == 13
    reasons = [r["rejection_reason"] for r in rejected]
    assert reasons.count("missing_or_invalid_mmsi") == 4
    assert reasons.count("invalid_coordinates") == 3
    assert reasons.count("invalid_timestamp") == 3
    assert reasons.count("invalid_speed") == 2
    assert "missing_or_invalid_mmsi;invalid_timestamp;invalid_coordinates" in reasons


def test_legacy_pascal_case_columns_normalized(spark: SparkSession) -> None:
    legacy_df = spark.createDataFrame(
        [("368164470", "2024-06-15T12:30:00", "36.85", "-76.31", "6.2", "70")],
        ["MMSI", "BaseDateTime", "LAT", "LON", "SOG", "VesselType"],
    )
    bronze = build_bronze_df(legacy_df, run_id="legacy", ingested_at=REF_TIME)
    valid, rejected = split_silver_and_rejected(bronze, reference_time=REF_TIME)
    assert rejected.count() == 0
    row = valid.collect()[0]
    assert row["mmsi"] == "368164470"
    assert row["vessel_category"] == "Cargo"
    assert row["sog"] == pytest.approx(6.2)


def test_missing_required_columns_raises(spark: SparkSession) -> None:
    broken_df = spark.createDataFrame([("foo", "bar")], ["col_a", "col_b"])
    with pytest.raises(ValueError, match="missing required AIS columns"):
        normalize_raw_columns(broken_df)


def test_deduplicate_silver_batch(spark: SparkSession) -> None:
    rows = [
        _row(mmsi="372973000", base_date_time="2026-01-01 01:00:00", vessel_name="MSC PINA"),
        _row(mmsi="372973000", base_date_time="2026-01-01 01:00:00", vessel_name="MSC PINA"),
        _row(mmsi="372973000", base_date_time="2026-01-01 01:01:00", vessel_name="MSC PINA"),
    ]
    raw_df = spark.createDataFrame(rows, schema=list(RAW_COLUMNS))
    bronze_df = build_bronze_df(raw_df, run_id="dedup", ingested_at=REF_TIME)
    valid_df, _ = split_silver_and_rejected(bronze_df, reference_time=REF_TIME)
    deduped, dup_count = deduplicate_silver_batch(valid_df)

    assert dup_count == 1
    assert deduped.count() == 2
