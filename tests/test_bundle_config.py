"""Static validation tests for Databricks Asset Bundle, AI/BI dashboard, and Azure DevOps YAML."""

from __future__ import annotations

import importlib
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

    # A local path lets the CLI upload the wheel it just built and fill in the workspace path
    deps = job["environments"][0]["spec"]["dependencies"]
    assert deps == ["../dist/*.whl"]


def test_job_entry_point_exists_in_wheel_metadata() -> None:
    project = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    job = yaml.safe_load(
        (REPO_ROOT / "resources/ais_pipeline_job.yml").read_text(encoding="utf-8")
    )["resources"]["jobs"]["ais_medallion_job"]
    wheel_task = job["tasks"][0]["python_wheel_task"]

    assert wheel_task["package_name"] == project["name"].replace("-", "_")
    assert wheel_task["entry_point"] in project["scripts"]
    module_name, function_name = project["scripts"][wheel_task["entry_point"]].split(":")
    assert callable(getattr(importlib.import_module(module_name), function_name))


def test_deployed_schema_matches_schema_used_by_job_and_dashboard() -> None:
    bundle = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text(encoding="utf-8"))
    schema = yaml.safe_load(
        (REPO_ROOT / "resources/ais_unity_catalog.yml").read_text(encoding="utf-8")
    )["resources"]["schemas"]["ais_schema"]
    assert schema["name"] == "${var.schema}"

    # `mode: development` would otherwise deploy dev_<user>_ais_dev
    assert bundle["targets"]["dev"]["mode"] == "development"
    assert bundle["experimental"]["skip_name_prefix_for_schema"] is True


def test_prod_target_sets_root_path() -> None:
    bundle = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text(encoding="utf-8"))
    prod = bundle["targets"]["prod"]
    assert prod["mode"] == "production"
    assert prod["workspace"]["root_path"].startswith("/Workspace/Users/")
    assert "${bundle.target}" in prod["workspace"]["root_path"]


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

    # Gold rows are already averages, so averaging them again ignores how many reports each covers
    assert "AVG(avg_" not in all_sql

    dash_res = yaml.safe_load(
        (REPO_ROOT / "resources/ais_dashboard.yml").read_text(encoding="utf-8")
    )["resources"]["dashboards"]["ais_operations_dashboard"]
    assert dash_res["dataset_catalog"] == "${var.catalog}"
    assert dash_res["dataset_schema"] == "${var.schema}"


def test_dashboard_widgets_match_lakeview_format() -> None:
    """Databricks shows "Invalid widget definition" when `spec.version` is wrong for the widget type.

    Versions and required encodings come from the widget reference in
    https://github.com/databricks/databricks-agent-skills (databricks-aibi-dashboards).
    """
    versions = {"counter": 2, "table": 2, "bar": 3}
    encoding_keys = {"counter": {"value"}, "table": {"columns"}, "bar": {"x", "y"}}
    dash = json.loads(
        (REPO_ROOT / "dashboards/ais_operations.lvdash.json").read_text(encoding="utf-8")
    )
    datasets = {ds["name"] for ds in dash["datasets"]}
    widgets = [item["widget"] for page in dash["pages"] for item in page["layout"]]
    assert len({w["name"] for w in widgets}) == len(widgets)

    for widget in widgets:
        name = widget["name"]
        if "textbox_spec" in widget:
            assert "spec" not in widget, name
            continue

        spec = widget["spec"]
        widget_type = spec["widgetType"]
        assert spec["version"] == versions[widget_type], name
        assert set(spec) == {"version", "widgetType", "frame", "encodings"}, name
        assert set(spec["encodings"]) == encoding_keys[widget_type], name

        if widget_type == "table":
            encodings = spec["encodings"]["columns"]
            assert all(set(column) == {"fieldName", "displayName"} for column in encodings), name
        else:
            encodings = list(spec["encodings"].values())
        if widget_type == "bar":
            assert all(e["scale"]["type"] for e in encodings), name

        (query,) = [q["query"] for q in widget["queries"]]
        assert query["datasetName"] in datasets, name
        assert [e["fieldName"] for e in encodings] == [f["name"] for f in query["fields"]], name


def test_azure_devops_pipeline_yaml() -> None:
    ado = yaml.safe_load((REPO_ROOT / "azure-pipelines.yml").read_text(encoding="utf-8"))
    stage_names = [s["stage"] for s in ado["stages"]]
    assert stage_names == ["Test", "ValidateAndDeployDev", "DeployProd"]
    raw_text = (REPO_ROOT / "azure-pipelines.yml").read_text(encoding="utf-8")
    assert "dapi" not in raw_text  # no leaked Databricks PAT tokens
