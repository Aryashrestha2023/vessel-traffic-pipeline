"""Explicit schemas and USCG/NOAA AIS reference lookups."""

from __future__ import annotations

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Current NOAA MarineCadastre csv2 (2025-2026) column names
RAW_COLUMNS: tuple[str, ...] = (
    "mmsi",
    "base_date_time",
    "longitude",
    "latitude",
    "sog",
    "cog",
    "heading",
    "vessel_name",
    "imo",
    "call_sign",
    "vessel_type",
    "status",
    "length",
    "width",
    "draft",
    "cargo",
    "transceiver",
)

# Legacy pre-2025 NOAA MarineCadastre CSV header names mapped to canonical names
LEGACY_COLUMN_MAP: dict[str, str] = {
    "MMSI": "mmsi",
    "BaseDateTime": "base_date_time",
    "LON": "longitude",
    "LAT": "latitude",
    "SOG": "sog",
    "COG": "cog",
    "Heading": "heading",
    "VesselName": "vessel_name",
    "IMO": "imo",
    "CallSign": "call_sign",
    "VesselType": "vessel_type",
    "Status": "status",
    "Length": "length",
    "Width": "width",
    "Draft": "draft",
    "Cargo": "cargo",
    "TransceiverClass": "transceiver",
}

REQUIRED_COLUMNS: frozenset[str] = frozenset(
    {"mmsi", "base_date_time", "longitude", "latitude"}
)

BRONZE_SCHEMA = StructType(
    [StructField(col, StringType(), True) for col in RAW_COLUMNS]
    + [
        StructField("_source_file", StringType(), False),
        StructField("_source_row_num", LongType(), False),
        StructField("_ingested_at", TimestampType(), False),
        StructField("_run_id", StringType(), False),
    ]
)

SILVER_SCHEMA = StructType(
    [
        StructField("mmsi", StringType(), False),
        StructField("base_date_time", TimestampType(), False),
        StructField("event_date", DateType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("sog", DoubleType(), True),
        StructField("cog", DoubleType(), True),
        StructField("heading", IntegerType(), True),
        StructField("vessel_name", StringType(), True),
        StructField("imo", StringType(), True),
        StructField("call_sign", StringType(), True),
        StructField("vessel_type", IntegerType(), True),
        StructField("vessel_category", StringType(), False),
        StructField("status", IntegerType(), True),
        StructField("length", DoubleType(), True),
        StructField("width", DoubleType(), True),
        StructField("draft", DoubleType(), True),
        StructField("cargo", IntegerType(), True),
        StructField("transceiver", StringType(), True),
        StructField("_source_file", StringType(), False),
        StructField("_ingested_at", TimestampType(), False),
        StructField("_run_id", StringType(), False),
    ]
)

REJECTED_SCHEMA = StructType(
    list(BRONZE_SCHEMA.fields) + [StructField("rejection_reason", StringType(), False)]
)

RUN_LOG_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("finished_at", TimestampType(), False),
        StructField("run_duration_sec", DoubleType(), False),
        StructField("source_path", StringType(), False),
        StructField("status", StringType(), False),
        StructField("rows_in", LongType(), False),
        StructField("rows_clean", LongType(), False),
        StructField("rows_duplicate", LongType(), False),
        StructField("rows_rejected", LongType(), False),
        StructField("data_delay_hours", DoubleType(), True),
        StructField("error_message", StringType(), True),
    ]
)


def vessel_type_reference_rows() -> list[tuple[int, str]]:
    """Return official USCG/ITU AIS vessel type code -> category lookup rows."""
    rows: list[tuple[int, str]] = []
    for code in range(0, 100):
        if code == 30:
            cat = "Fishing"
        elif code in (31, 32, 52):
            cat = "Tug & Tow"
        elif code in (33, 34, 35):
            cat = "Dredging / Ops"
        elif code in (36, 37):
            cat = "Pleasure & Sailing"
        elif code in (50, 51, 53, 55):
            cat = "Pilot / SAR / Law"
        elif code in (56, 57):
            cat = "Local / Utility"
        elif 40 <= code <= 49:
            cat = "High-Speed Craft"
        elif 60 <= code <= 69:
            cat = "Passenger"
        elif 70 <= code <= 79:
            cat = "Cargo"
        elif 80 <= code <= 89:
            cat = "Tanker"
        elif 90 <= code <= 99:
            cat = "Other Vessel"
        else:
            cat = "Unknown / Unspecified"
        rows.append((code, cat))
    return rows
