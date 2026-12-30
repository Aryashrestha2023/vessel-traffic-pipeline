"""Shared local Spark + Delta pytest fixture."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from ais_pipeline.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = get_spark_session(app_name="ais-pipeline-tests", shuffle_partitions=2)
    yield session
    session.stop()
