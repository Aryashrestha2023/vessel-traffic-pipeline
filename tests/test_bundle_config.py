"""Static validation tests for Databricks Asset Bundle, AI/BI dashboard, and Azure DevOps YAML."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_databricks_bundle_free_edition_compatibility() -> None:
    bundle = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert bundle["bundle"]["name"] == "ais_vessel_traffic_pipeline"
    assert bundle["targets"]["dev"]["variables"]["schema"] == "ais_dev"
    assert bundle["targets"]["prod"]["variables"]["schema"] == "ais_prod"

    job_cfg = yaml.safe_load(
        (REPO_ROOT / "resources/ais_pipeline_job.yml").read_text(encoding="utf-8")
    )
    job = job_cfg["resources"]["jobs"]["ais_medallion_job"]

    # Free Edition is serverless-only: no job_clusters or existing_cluster_id
    assert "job_clusters" not in job
    assert job["max_concurrent_runs"] <= 5
    assert job["schedule"]["quartz_cron_expression"]
    assert job["email_notifications"]["on_failure"]

    task = job["tasks"][0]
    assert "existing_cluster_id" not in task
    assert "job_cluster_key" not in task
    assert task["environment_key"] == "ais_serverless_env"
    assert task["max_retries"] >= 1

    # Verify wheel filename matches pyproject.toml package name & version
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    pkg_norm = pyproject["project"]["name"].replace("-", "_")
    version = pyproject["project"]["version"]
    expected_whl = f"{pkg_norm}-{version}-py3-none-any.whl"
    deps = job["environments"][0]["spec"]["dependencies"]
    assert any(expected_whl in d for d in deps), f"Expected {expected_whl} in {deps}"


def test_dashboard_lvdash_json_structure() -> None:
    dash_path = REPO_ROOT / "dashboards/ais_operations.lvdash.json"
    dash = json.loads(dash_path.read_text(encoding="utf-8"))
    assert len(dash["datasets"]) >= 5
    assert len(dash["pages"]) >= 1

    all_sql = " ".join(ds["query"] for ds in dash["datasets"])
    for expected_table in (
        "pipeline_run_log",
        "gold_ships_per_day",
        "gold_avg_speed_by_vessel_type",
        "gold_regional_activity",
        "ais_rejected",
    ):
        assert expected_table in all_sql

    dash_res = yaml.safe_load(
        (REPO_ROOT / "resources/ais_dashboard.yml").read_text(encoding="utf-8")
    )["resources"]["dashboards"]["ais_operations_dashboard"]
    assert dash_res["dataset_catalog"] == "${var.catalog}"
    assert dash_res["dataset_schema"] == "${var.schema}"


def test_azure_devops_pipeline_yaml() -> None:
    ado = yaml.safe_load((REPO_ROOT / "azure-pipelines.yml").read_text(encoding="utf-8"))
    stage_names = [s["stage"] for s in ado["stages"]]
    assert stage_names == ["Test", "ValidateAndDeployDev", "DeployProd"]
    raw_text = (REPO_ROOT / "azure-pipelines.yml").read_text(encoding="utf-8")
    assert "dapi" not in raw_text  # no leaked Databricks PAT tokens
