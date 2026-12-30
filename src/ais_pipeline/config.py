"""Configuration for running the same pipeline locally or on Databricks."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

StorageMode = Literal["local", "unity_catalog"]

TABLE_NAMES = (
    "ais_bronze",
    "ais_silver",
    "ais_rejected",
    "gold_ships_per_day",
    "gold_avg_speed_by_vessel_type",
    "gold_hourly_traffic",
    "gold_regional_activity",
    "pipeline_run_log",
)


@dataclass(frozen=True)
class PipelineConfig:
    """Target storage and input settings for a pipeline run."""

    mode: StorageMode
    input_path: str
    warehouse_dir: str = "warehouse"
    catalog: str = "workspace"
    schema: str = "ais_dev"

    def table_ref(self, table_name: str) -> str:
        """Return a local Delta path or a Unity Catalog 3-part table name."""
        if self.mode == "local":
            return str(Path(self.warehouse_dir).resolve() / table_name)
        return f"{self.catalog}.{self.schema}.{table_name}"

    @property
    def use_cache(self) -> bool:
        """Cache only locally: serverless environment versions below 5 reject `df.cache()`."""
        return self.mode == "local"

    @property
    def namespace(self) -> str:
        if self.mode == "local":
            return str(Path(self.warehouse_dir).resolve())
        return f"{self.catalog}.{self.schema}"
