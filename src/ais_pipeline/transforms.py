"""Pure PySpark transformations for the AIS medallion pipeline.

Every function in this module takes DataFrames and returns DataFrames (or counts)
with no environment-specific paths, so identical code runs locally and on Databricks.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

from ais_pipeline.schemas import LEGACY_COLUMN_MAP, RAW_COLUMNS, REQUIRED_COLUMNS

REPEATED_PLACEHOLDER_MMSIS = (
    "222222222",
    "333333333",
    "444444444",
    "555555555",
    "666666666",
    "777777777",
)


def normalize_raw_columns(raw_df: DataFrame) -> DataFrame:
    """Normalize NOAA legacy PascalCase headers to canonical snake_case and validate."""
    renamed = raw_df
    existing = set(renamed.columns)
    for legacy_name, canonical_name in LEGACY_COLUMN_MAP.items():
        if legacy_name in existing and canonical_name not in existing:
            renamed = renamed.withColumnRenamed(legacy_name, canonical_name)
            existing.remove(legacy_name)
            existing.add(canonical_name)

    # Also lowercase any remaining case variants of canonical columns
    lower_lookup = {c.lower(): c for c in renamed.columns}
    for canonical in RAW_COLUMNS:
        if canonical not in renamed.columns and canonical in lower_lookup:
            renamed = renamed.withColumnRenamed(lower_lookup[canonical], canonical)

    missing = sorted(REQUIRED_COLUMNS - set(renamed.columns))
    if missing:
        found_user_cols = sorted(c for c in renamed.columns if c != "_source_file")
        raise ValueError(
            f"Input CSV is missing required AIS columns: {missing}. "
            f"Found columns: {found_user_cols}"
        )

    select_exprs = []
    for col_name in RAW_COLUMNS:
        if col_name in renamed.columns:
            select_exprs.append(F.col(col_name).cast(StringType()).alias(col_name))
        else:
            select_exprs.append(F.lit(None).cast(StringType()).alias(col_name))

    if "_source_file" in renamed.columns:
        select_exprs.append(F.col("_source_file").cast(StringType()).alias("_source_file"))

    return renamed.select(*select_exprs)


def build_bronze_df(
    raw_df: DataFrame,
    run_id: str,
    ingested_at: datetime,
    default_source_file: str = "unknown.csv",
) -> DataFrame:
    """Preserve raw columns as strings and attach load metadata."""
    normalized = normalize_raw_columns(raw_df)
    if "_source_file" in normalized.columns:
        source_col = F.coalesce(F.col("_source_file"), F.lit(default_source_file))
    else:
        source_col = F.lit(default_source_file)

    return normalized.select(
        *[F.col(c) for c in RAW_COLUMNS],
        source_col.alias("_source_file"),
        F.monotonically_increasing_id().alias("_source_row_num"),
        F.lit(ingested_at).alias("_ingested_at"),
        F.lit(run_id).alias("_run_id"),
    )


def vessel_category_expr(vessel_type_col: F.Column) -> F.Column:
    """Map USCG/ITU numeric AIS vessel_type code to a human-readable category."""
    vt = vessel_type_col
    return (
        F.when(vt == 30, F.lit("Fishing"))
        .when(vt.isin(31, 32, 52), F.lit("Tug & Tow"))
        .when(vt.isin(33, 34, 35), F.lit("Dredging / Ops"))
        .when(vt.isin(36, 37), F.lit("Pleasure & Sailing"))
        .when(vt.isin(50, 51, 53, 55), F.lit("Pilot / SAR / Law"))
        .when(vt.isin(56, 57), F.lit("Local / Utility"))
        .when((vt >= 40) & (vt <= 49), F.lit("High-Speed Craft"))
        .when((vt >= 60) & (vt <= 69), F.lit("Passenger"))
        .when((vt >= 70) & (vt <= 79), F.lit("Cargo"))
        .when((vt >= 80) & (vt <= 89), F.lit("Tanker"))
        .when((vt >= 90) & (vt <= 99), F.lit("Other Vessel"))
        .otherwise(F.lit("Unknown / Unspecified"))
    )


def split_silver_and_rejected(
    bronze_df: DataFrame,
    reference_time: datetime | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Validate bronze rows, returning (valid_silver_df, rejected_df).

    Validation rules:
    - missing_or_invalid_mmsi: blank, non-9-digit, ITU MID outside 201..775, or
      repeated-digit placeholder.
    - invalid_timestamp: unparseable base_date_time, before 2009-01-01, or more
      than 1 day in the future.
    - invalid_coordinates: missing/unparseable lat/lon, outside [-90, 90] /
      [-180, 180], or exact (0.0, 0.0) GPS fault.
    - invalid_speed: non-empty sog that is unparseable, < 0, or >= 102.2 knots
      (AIS 'not available' sentinel).
    """
    ref_utc = reference_time or datetime.now(timezone.utc)
    max_allowed_ts = ref_utc + timedelta(days=1)

    mmsi_clean = F.trim(F.col("mmsi"))
    mmsi_mid = F.expr("try_cast(substring(trim(mmsi), 1, 3) as int)")
    parsed_ts = F.coalesce(
        F.expr("try_to_timestamp(trim(base_date_time), 'yyyy-MM-dd HH:mm:ss')"),
        F.expr("try_to_timestamp(trim(base_date_time), \"yyyy-MM-dd'T'HH:mm:ss\")"),
        F.expr("try_to_timestamp(trim(base_date_time))"),
    )
    parsed_lat = F.expr("try_cast(trim(latitude) as double)")
    parsed_lon = F.expr("try_cast(trim(longitude) as double)")
    sog_raw_trimmed = F.trim(F.col("sog"))
    parsed_sog = F.expr("try_cast(trim(sog) as double)")

    mmsi_invalid = (
        mmsi_clean.isNull()
        | (~mmsi_clean.rlike("^[0-9]{9}$"))
        | mmsi_mid.isNull()
        | (mmsi_mid < 201)
        | (mmsi_mid > 775)
        | mmsi_clean.isin(*REPEATED_PLACEHOLDER_MMSIS)
    )
    ts_invalid = (
        parsed_ts.isNull()
        | (parsed_ts < F.lit("2009-01-01 00:00:00").cast("timestamp"))
        | (parsed_ts > F.lit(max_allowed_ts))
    )
    coord_invalid = (
        parsed_lat.isNull()
        | parsed_lon.isNull()
        | (parsed_lat < -90.0)
        | (parsed_lat > 90.0)
        | (parsed_lon < -180.0)
        | (parsed_lon > 180.0)
        | ((parsed_lat == 0.0) & (parsed_lon == 0.0))
    )
    speed_invalid = (
        sog_raw_trimmed.isNotNull()
        & (sog_raw_trimmed != "")
        & (parsed_sog.isNull() | (parsed_sog < 0.0) | (parsed_sog >= 102.2))
    )

    reasons_array = F.array_compact(
        F.array(
            F.when(mmsi_invalid, F.lit("missing_or_invalid_mmsi")),
            F.when(ts_invalid, F.lit("invalid_timestamp")),
            F.when(coord_invalid, F.lit("invalid_coordinates")),
            F.when(speed_invalid, F.lit("invalid_speed")),
        )
    )

    scored = bronze_df.withColumn(
        "rejection_reason",
        F.when(F.size(reasons_array) > 0, F.concat_ws(";", reasons_array)),
    )

    bronze_cols = list(RAW_COLUMNS) + [
        "_source_file",
        "_source_row_num",
        "_ingested_at",
        "_run_id",
    ]
    rejected_df = scored.filter(F.col("rejection_reason").isNotNull()).select(
        *bronze_cols, "rejection_reason"
    )

    parsed_vtype = F.expr("try_cast(trim(vessel_type) as int)")
    parsed_heading = F.expr("try_cast(trim(heading) as int)")
    clean_heading = F.when(
        (parsed_heading >= 0) & (parsed_heading <= 359), parsed_heading
    ).cast(IntegerType())

    valid_silver_df = (
        scored.filter(F.col("rejection_reason").isNull())
        .select(
            mmsi_clean.alias("mmsi"),
            parsed_ts.alias("base_date_time"),
            F.to_date(parsed_ts).alias("event_date"),
            parsed_lat.alias("latitude"),
            parsed_lon.alias("longitude"),
            parsed_sog.alias("sog"),
            F.expr("try_cast(trim(cog) as double)").alias("cog"),
            clean_heading.alias("heading"),
            F.nullif(F.trim(F.col("vessel_name")), F.lit("")).alias("vessel_name"),
            F.nullif(F.trim(F.col("imo")), F.lit("")).alias("imo"),
            F.nullif(F.trim(F.col("call_sign")), F.lit("")).alias("call_sign"),
            parsed_vtype.alias("vessel_type"),
            vessel_category_expr(parsed_vtype).alias("vessel_category"),
            F.expr("try_cast(trim(status) as int)").alias("status"),
            F.expr("try_cast(trim(length) as double)").alias("length"),
            F.expr("try_cast(trim(width) as double)").alias("width"),
            F.expr("try_cast(trim(draft) as double)").alias("draft"),
            F.expr("try_cast(trim(cargo) as int)").alias("cargo"),
            F.nullif(F.trim(F.col("transceiver")), F.lit("")).alias("transceiver"),
            F.col("_source_file"),
            F.col("_source_row_num"),
            F.col("_ingested_at"),
            F.col("_run_id"),
        )
    )

    return valid_silver_df, rejected_df


def deduplicate_silver_batch(
    valid_silver_df: DataFrame, use_cache: bool = True
) -> tuple[DataFrame, int]:
    """Deduplicate valid silver rows within a batch on (mmsi, base_date_time)."""
    window = Window.partitionBy("mmsi", "base_date_time").orderBy(
        F.col("_source_file").asc(), F.col("_source_row_num").asc()
    )
    ranked = valid_silver_df.withColumn("_rn", F.row_number().over(window))
    if use_cache:
        ranked = ranked.cache()
    try:
        total_valid = ranked.count()
        deduped = ranked.filter(F.col("_rn") == 1).drop("_rn", "_source_row_num")
        unique_count = deduped.count()
        within_batch_dups = total_valid - unique_count
        # Materialize detached DataFrame before unpersisting ranked?
        # Return filtered expression without unpersisting until caller consumes or let Spark recompute safely.
    finally:
        if use_cache:
            ranked.unpersist()

    deduped_clean = (
        valid_silver_df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_source_row_num")
    )
    return deduped_clean, within_batch_dups


def build_gold_ships_per_day(silver_df: DataFrame) -> DataFrame:
    """Gold summary 1: unique vessels and traffic stats per UTC day."""
    return (
        silver_df.groupBy("event_date")
        .agg(
            F.countDistinct("mmsi").alias("distinct_vessels"),
            F.count("*").alias("position_reports"),
            F.countDistinct(F.when(F.col("sog") >= 0.5, F.col("mmsi"))).alias(
                "moving_vessels"
            ),
            F.round(F.avg("sog"), 2).alias("avg_sog_knots"),
            F.round(F.max("sog"), 2).alias("max_sog_knots"),
        )
        .orderBy("event_date")
    )


def build_gold_avg_speed_by_vessel_type(silver_df: DataFrame) -> DataFrame:
    """Gold summary 2: speed and fleet counts by vessel category and AIS code."""
    return (
        silver_df.groupBy("vessel_category", "vessel_type")
        .agg(
            F.countDistinct("mmsi").alias("distinct_vessels"),
            F.count("*").alias("position_reports"),
            F.round(F.avg("sog"), 2).alias("avg_sog_knots"),
            F.round(
                F.avg(F.when(F.col("sog") >= 0.5, F.col("sog"))), 2
            ).alias("avg_moving_sog_knots"),
            F.round(F.expr("percentile_approx(sog, 0.5)"), 2).alias("median_sog_knots"),
            F.round(F.max("sog"), 2).alias("max_sog_knots"),
        )
        .orderBy(F.col("position_reports").desc())
    )


def build_gold_hourly_traffic(silver_df: DataFrame) -> DataFrame:
    """Gold summary 3: hourly vessel density and average speed (UTC)."""
    return (
        silver_df.withColumn("event_hour_utc", F.hour("base_date_time"))
        .groupBy("event_date", "event_hour_utc")
        .agg(
            F.countDistinct("mmsi").alias("distinct_vessels"),
            F.count("*").alias("position_reports"),
            F.round(F.avg("sog"), 2).alias("avg_sog_knots"),
        )
        .orderBy("event_date", "event_hour_utc")
    )


def build_gold_regional_activity(silver_df: DataFrame) -> DataFrame:
    """Gold summary 4: coarse 1-degree geographic bins across U.S. coastal corridors."""
    lat_bin = F.floor(F.col("latitude")).cast(IntegerType())
    lon_bin = F.floor(F.col("longitude")).cast(IntegerType())
    region = (
        F.when((F.col("latitude") >= 52.0) & (F.col("longitude") <= -130.0), F.lit("Alaska"))
        .when((F.col("latitude") <= 23.0) & (F.col("longitude") <= -150.0), F.lit("Hawaii / Pacific"))
        .when((F.col("latitude") >= 24.0) & (F.col("latitude") <= 31.0) & (F.col("longitude") >= -98.0) & (F.col("longitude") <= -81.0), F.lit("Gulf Coast"))
        .when((F.col("latitude") >= 41.0) & (F.col("latitude") <= 49.0) & (F.col("longitude") >= -93.0) & (F.col("longitude") <= -76.0), F.lit("Great Lakes / Inland"))
        .when((F.col("longitude") >= -82.0) & (F.col("longitude") <= -66.0), F.lit("East Coast"))
        .when((F.col("longitude") >= -126.0) & (F.col("longitude") <= -116.0), F.lit("West Coast"))
        .otherwise(F.lit("Inland / Other"))
    )
    return (
        silver_df.withColumn("lat_bin", lat_bin)
        .withColumn("lon_bin", lon_bin)
        .withColumn("region_label", region)
        .groupBy("region_label", "lat_bin", "lon_bin")
        .agg(
            F.countDistinct("mmsi").alias("distinct_vessels"),
            F.count("*").alias("position_reports"),
            F.round(F.avg("sog"), 2).alias("avg_sog_knots"),
        )
        .orderBy(F.col("position_reports").desc())
    )
