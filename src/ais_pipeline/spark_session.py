"""Shared SparkSession factory for local Delta and Databricks runtimes."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str = "ais-vessel-traffic-pipeline",
    shuffle_partitions: int = 4,
) -> SparkSession:
    """Reuse the active SparkSession on Databricks, or build a local Delta session."""
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_databricks_session() -> SparkSession:
    """Return the session Databricks provides, without local master or Delta settings."""
    return SparkSession.builder.getOrCreate()
