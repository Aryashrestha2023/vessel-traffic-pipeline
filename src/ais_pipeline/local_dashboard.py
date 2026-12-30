"""Generate a self-contained local HTML operations dashboard from local Delta tables.

Mirrors the Databricks AI/BI dashboard (`dashboards/ais_operations.lvdash.json`)
so anyone can inspect pipeline health (rows processed, rejected rows, run time,
data delay, failure logs) and Gold vessel-traffic summaries locally without a
Databricks account.
"""

from __future__ import annotations

import argparse
import html
import http.server
import socketserver
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ais_pipeline.config import PipelineConfig
from ais_pipeline.io_delta import read_delta, table_exists
from ais_pipeline.spark_session import get_spark_session


def _svg_horizontal_bars(
    items: list[tuple[str, float, str]],
    bar_color: str = "#2563eb",
    width: int = 540,
) -> str:
    """Render a crisp inline SVG horizontal bar chart with zero external deps."""
    if not items:
        return "<p class='empty'>No data yet.</p>"
    max_val = max((v for _, v, _ in items), default=1.0) or 1.0
    row_h = 34
    label_w = 185
    val_w = 88
    bar_area = width - label_w - val_w - 16
    height = len(items) * row_h + 12

    lines = [
        f'<svg viewBox="0 0 {width} {height}" width="100%" height="{height}" '
        f'role="img" style="display:block;font-family:system-ui,-apple-system,sans-serif;">'
    ]
    for idx, (label, val, formatted) in enumerate(items):
        y = idx * row_h + 6
        bw = max(3.0, (val / max_val) * bar_area)
        esc_label = html.escape(label[:28])
        esc_val = html.escape(formatted)
        lines.append(
            f'<text x="0" y="{y + 17}" fill="#334155" font-size="12.5" font-weight="500">{esc_label}</text>'
        )
        lines.append(
            f'<rect x="{label_w}" y="{y + 4}" width="{bar_area}" height="18" rx="4" fill="#f1f5f9"/>'
        )
        lines.append(
            f'<rect x="{label_w}" y="{y + 4}" width="{bw:.1f}" height="18" rx="4" fill="{bar_color}"/>'
        )
        lines.append(
            f'<text x="{label_w + bar_area + 10}" y="{y + 17}" fill="#0f172a" '
            f'font-size="12.5" font-weight="600">{esc_val}</text>'
        )
    lines.append("</svg>")
    return "\n".join(lines)


def _svg_vertical_bars(
    items: list[tuple[str, float, str]],
    bar_color: str = "#0ea5e9",
    width: int = 540,
    height: int = 210,
) -> str:
    """Render a crisp inline SVG vertical bar chart."""
    if not items:
        return "<p class='empty'>No data yet.</p>"
    max_val = max((v for _, v, _ in items), default=1.0) or 1.0
    pad_top = 28
    pad_bottom = 36
    pad_x = 18
    chart_h = height - pad_top - pad_bottom
    slot_w = (width - 2 * pad_x) / max(len(items), 1)
    bar_w = min(56.0, slot_w * 0.56)

    lines = [
        f'<svg viewBox="0 0 {width} {height}" width="100%" height="{height}" '
        f'role="img" style="display:block;font-family:system-ui,-apple-system,sans-serif;">'
    ]
    # Baseline
    base_y = pad_top + chart_h
    lines.append(
        f'<line x1="{pad_x}" y1="{base_y}" x2="{width - pad_x}" y2="{base_y}" stroke="#cbd5e1" stroke-width="1"/>'
    )
    for idx, (label, val, formatted) in enumerate(items):
        cx = pad_x + slot_w * (idx + 0.5)
        bh = max(4.0, (val / max_val) * chart_h)
        y = base_y - bh
        lines.append(
            f'<rect x="{cx - bar_w / 2:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" rx="5" fill="{bar_color}"/>'
        )
        lines.append(
            f'<text x="{cx:.1f}" y="{y - 7:.1f}" text-anchor="middle" fill="#0f172a" font-size="11.5" font-weight="600">{html.escape(formatted)}</text>'
        )
        lines.append(
            f'<text x="{cx:.1f}" y="{base_y + 20}" text-anchor="middle" fill="#475569" font-size="11.5">{html.escape(label)}</text>'
        )
    lines.append("</svg>")
    return "\n".join(lines)


def _fmt_ts(val: Any) -> str:
    if val is None:
        return "—"
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S UTC")
    return str(val)


def collect_dashboard_data(spark: SparkSession, config: PipelineConfig) -> dict[str, Any]:
    """Read metrics and Gold summaries directly from the Delta tables."""
    data: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "namespace": config.namespace,
        "runs": [],
        "ships_per_day": [],
        "speed_by_category": [],
        "regions": [],
        "rejection_reasons": [],
        "table_counts": {},
    }

    for tbl in (
        "ais_bronze",
        "ais_silver",
        "ais_rejected",
        "gold_ships_per_day",
        "gold_avg_speed_by_vessel_type",
        "pipeline_run_log",
    ):
        if table_exists(spark, config, tbl):
            data["table_counts"][tbl] = read_delta(spark, config, tbl).count()

    if table_exists(spark, config, "pipeline_run_log"):
        runs = (
            read_delta(spark, config, "pipeline_run_log")
            .orderBy(F.col("started_at").desc())
            .collect()
        )
        data["runs"] = [r.asDict() for r in runs]

    if table_exists(spark, config, "gold_ships_per_day"):
        rows = (
            read_delta(spark, config, "gold_ships_per_day")
            .orderBy("event_date")
            .collect()
        )
        data["ships_per_day"] = [r.asDict() for r in rows]

    if table_exists(spark, config, "gold_avg_speed_by_vessel_type"):
        rows = (
            read_delta(spark, config, "gold_avg_speed_by_vessel_type")
            .groupBy("vessel_category")
            .agg(
                F.sum("position_reports").alias("reports"),
                F.round(
                    F.sum(F.col("avg_sog_knots") * F.col("position_reports"))
                    / F.sum("position_reports"),
                    2,
                ).alias("weighted_avg_sog"),
                F.round(
                    F.sum(
                        F.coalesce(F.col("avg_moving_sog_knots"), F.lit(0.0))
                        * F.col("position_reports")
                    )
                    / F.sum("position_reports"),
                    2,
                ).alias("weighted_moving_sog"),
            )
            .orderBy(F.col("weighted_avg_sog").desc())
            .limit(8)
            .collect()
        )
        data["speed_by_category"] = [r.asDict() for r in rows]

    if table_exists(spark, config, "gold_regional_activity"):
        rows = (
            read_delta(spark, config, "gold_regional_activity")
            .groupBy("region_label")
            .agg(
                F.sum("position_reports").alias("reports"),
                F.sum("distinct_vessels").alias("vessel_bin_hits"),
            )
            .orderBy(F.col("reports").desc())
            .collect()
        )
        data["regions"] = [r.asDict() for r in rows]

    if table_exists(spark, config, "ais_rejected"):
        rows = (
            read_delta(spark, config, "ais_rejected")
            .groupBy("rejection_reason")
            .count()
            .orderBy(F.col("count").desc())
            .collect()
        )
        data["rejection_reasons"] = [r.asDict() for r in rows]

    return data


def render_dashboard_html(data: dict[str, Any]) -> str:
    """Render the collected Delta metrics into a clean standalone HTML page."""
    runs = data["runs"]
    success_runs = [r for r in runs if r["status"] == "SUCCESS"]
    failed_runs = [r for r in runs if r["status"] == "FAILED"]

    total_rows_processed = sum(int(r["rows_in"]) for r in runs)
    total_rejected_logged = sum(int(r["rows_rejected"]) for r in runs)
    quarantined_current = data["table_counts"].get("ais_rejected", 0)
    silver_current = data["table_counts"].get("ais_silver", 0)

    latest_success = success_runs[0] if success_runs else None
    latest_run = runs[0] if runs else None

    latest_runtime = (
        f"{latest_success['run_duration_sec']:.2f}s"
        if latest_success is not None
        else "—"
    )
    avg_runtime = (
        f"{sum(r['run_duration_sec'] for r in success_runs) / len(success_runs):.2f}s"
        if success_runs
        else "—"
    )
    latest_delay_val = (
        latest_success["data_delay_hours"]
        if latest_success and latest_success["data_delay_hours"] is not None
        else None
    )
    latest_delay = (
        f"{latest_delay_val:,.1f} hrs ({latest_delay_val / 24.0:,.1f} days)"
        if latest_delay_val is not None
        else "—"
    )
    reject_rate = (
        f"{(quarantined_current / max(data['table_counts'].get('ais_bronze', 1), 1)) * 100:.3f}%"
    )

    # Charts
    ships_chart = _svg_vertical_bars(
        [
            (str(r["event_date"]), float(r["distinct_vessels"]), f"{int(r['distinct_vessels']):,} ships")
            for r in data["ships_per_day"]
        ],
        bar_color="#0284c7",
    )
    speed_chart = _svg_horizontal_bars(
        [
            (
                str(r["vessel_category"]),
                float(r["weighted_avg_sog"] or 0.0),
                f"{float(r['weighted_avg_sog'] or 0.0):.2f} kn",
            )
            for r in data["speed_by_category"]
        ],
        bar_color="#2563eb",
    )
    region_chart = _svg_horizontal_bars(
        [
            (str(r["region_label"]), float(r["reports"]), f"{int(r['reports']):,}")
            for r in data["regions"]
        ],
        bar_color="#0d9488",
    )
    reject_chart = _svg_horizontal_bars(
        [
            (str(r["rejection_reason"]), float(r["count"]), f"{int(r['count']):,}")
            for r in data["rejection_reasons"]
        ],
        bar_color="#dc2626",
    )

    run_rows_html = []
    for r in runs:
        badge_cls = "badge-ok" if r["status"] == "SUCCESS" else "badge-fail"
        delay_str = (
            f"{r['data_delay_hours']:,.1f}h"
            if r["data_delay_hours"] is not None
            else "—"
        )
        reconciled_ok = (
            r["status"] == "SUCCESS"
            and (r["rows_clean"] + r["rows_duplicate"] + r["rows_rejected"] == r["rows_in"])
        )
        rec_label = "Reconciled" if reconciled_ok else "Failed run"
        err_text = html.escape(r["error_message"] or "—")
        p = Path(str(r["source_path"]))
        src_short = html.escape(
            f"{p.parent.name}/{p.name}" if p.name == "raw" and p.parent.name else (p.name or str(r["source_path"]))
        )
        run_rows_html.append(
            f"<tr>"
            f"<td><span class='badge {badge_cls}'>{html.escape(r['status'])}</span></td>"
            f"<td class='mono'>{html.escape(_fmt_ts(r['started_at']))}</td>"
            f"<td class='mono'>{src_short}</td>"
            f"<td class='num'>{int(r['rows_in']):,}</td>"
            f"<td class='num'>{int(r['rows_clean']):,}</td>"
            f"<td class='num'>{int(r['rows_duplicate']):,}</td>"
            f"<td class='num'>{int(r['rows_rejected']):,}</td>"
            f"<td class='num'>{float(r['run_duration_sec']):.2f}s</td>"
            f"<td class='num'>{delay_str}</td>"
            f"<td>{rec_label}</td>"
            f"<td class='err'>{err_text}</td>"
            f"</tr>"
        )

    latest_status_badge = ""
    if latest_run:
        cls = "badge-ok" if latest_run["status"] == "SUCCESS" else "badge-fail"
        latest_status_badge = f"<span class='badge {cls}'>Latest Run: {html.escape(latest_run['status'])}</span>"

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>AIS Vessel Traffic Pipeline — Operations Dashboard</title>
<style>
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    padding: 24px 32px 36px;
    background: #f8fafc;
    color: #0f172a;
    font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    line-height: 1.45;
  }}
  .header {{
    display: flex;
    justify-content: space-between;
    align-items: flex-start;
    margin-bottom: 20px;
    border-bottom: 1px solid #e2e8f0;
    padding-bottom: 14px;
  }}
  .header h1 {{
    margin: 0 0 4px;
    font-size: 22px;
    font-weight: 700;
    letter-spacing: -0.01em;
  }}
  .subtitle {{
    color: #475569;
    font-size: 13px;
  }}
  .kpi-grid {{
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: 14px;
    margin-bottom: 20px;
  }}
  .kpi {{
    background: #ffffff;
    border: 1px solid #e2e8f0;
    border-radius: 10px;
    padding: 14px 16px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  }}
  .kpi-label {{
    font-size: 11.5px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: #64748b;
    font-weight: 600;
    margin-bottom: 6px;
  }}
  .kpi-value {{
    font-size: 23px;
    font-weight: 700;
    color: #0f172a;
  }}
  .kpi-sub {{
    font-size: 12px;
    color: #64748b;
    margin-top: 4px;
  }}
  .card {{
    background: #ffffff;
    border: 1px solid #e2e8f0;
    border-radius: 10px;
    padding: 16px 18px;
    margin-bottom: 18px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  }}
  .card h2 {{
    margin: 0 0 12px;
    font-size: 15px;
    font-weight: 700;
    color: #0f172a;
  }}
  .grid-2 {{
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 16px;
  }}
  table {{
    width: 100%;
    border-collapse: collapse;
    font-size: 12.5px;
  }}
  th {{
    text-align: left;
    padding: 8px 9px;
    border-bottom: 2px solid #e2e8f0;
    color: #475569;
    font-size: 11.5px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    white-space: nowrap;
  }}
  td {{
    padding: 8px 9px;
    border-bottom: 1px solid #f1f5f9;
    vertical-align: top;
  }}
  td.num, th.num {{
    text-align: right;
    font-variant-numeric: tabular-nums;
  }}
  td.mono {{
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 11.8px;
    white-space: nowrap;
  }}
  td.err {{
    max-width: 340px;
    color: #991b1b;
    font-size: 11.8px;
    word-break: break-word;
  }}
  .badge {{
    display: inline-block;
    padding: 2px 8px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.03em;
  }}
  .badge-ok {{
    background: #dcfce7;
    color: #166534;
  }}
  .badge-fail {{
    background: #fee2e2;
    color: #991b1b;
  }}
  .empty {{
    color: #64748b;
    font-size: 13px;
  }}
</style>
</head>
<body>
  <div class="header">
    <div>
      <h1>NOAA AIS Vessel Traffic Pipeline — Operations &amp; Gold Dashboard</h1>
      <div class="subtitle">
        Live Delta Lake tables &middot; Source: NOAA/BOEM MarineCadastre AIS &middot; Generated {html.escape(data['generated_at'])}
      </div>
    </div>
    <div>{latest_status_badge}</div>
  </div>

  <div class="kpi-grid">
    <div class="kpi">
      <div class="kpi-label">Rows Processed (All Runs)</div>
      <div class="kpi-value">{total_rows_processed:,}</div>
      <div class="kpi-sub">Silver table: {silver_current:,} unique rows</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Rejected Rows (Quarantined)</div>
      <div class="kpi-value">{quarantined_current:,}</div>
      <div class="kpi-sub">{reject_rate} of bronze &middot; {total_rejected_logged:,} logged across runs</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Latest Success Run Time</div>
      <div class="kpi-value">{latest_runtime}</div>
      <div class="kpi-sub">Avg across {len(success_runs)} success run(s): {avg_runtime}</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Data Delay (Freshness Lag)</div>
      <div class="kpi-value" style="font-size:18px;padding-top:3px;">{latest_delay}</div>
      <div class="kpi-sub">Run UTC minus latest AIS event timestamp</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Pipeline Run Health</div>
      <div class="kpi-value">{len(success_runs)} OK / {len(failed_runs)} FAIL</div>
      <div class="kpi-sub">{len(runs)} total runs in pipeline_run_log</div>
    </div>
  </div>

  <div class="card">
    <h2>Pipeline Run Log (pipeline_run_log)</h2>
    <table>
      <thead>
        <tr>
          <th>Status</th>
          <th>Started (UTC)</th>
          <th>Source</th>
          <th class="num">Rows In</th>
          <th class="num">Clean</th>
          <th class="num">Duplicate</th>
          <th class="num">Rejected</th>
          <th class="num">Run Time</th>
          <th class="num">Data Delay</th>
          <th>Check</th>
          <th>Error Message</th>
        </tr>
      </thead>
      <tbody>
        {''.join(run_rows_html) if run_rows_html else '<tr><td colspan="11" class="empty">No runs logged yet.</td></tr>'}
      </tbody>
    </table>
  </div>

  <div class="grid-2">
    <div class="card">
      <h2>Distinct Ships per Day (gold_ships_per_day)</h2>
      {ships_chart}
    </div>
    <div class="card">
      <h2>Average Speed by Vessel Category (gold_avg_speed_by_vessel_type)</h2>
      {speed_chart}
    </div>
  </div>

  <div class="grid-2">
    <div class="card">
      <h2>Position Reports by Coastal Corridor (gold_regional_activity)</h2>
      {region_chart}
    </div>
    <div class="card">
      <h2>Quarantined Rows by Rejection Reason (ais_rejected)</h2>
      {reject_chart}
    </div>
  </div>
</body>
</html>
"""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Render the local AIS operations dashboard HTML from Delta tables."
    )
    parser.add_argument(
        "--warehouse-dir",
        default="warehouse",
        help="Path to local Delta warehouse (default: warehouse).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("local_output/dashboard.html"),
        help="Output HTML path (default: local_output/dashboard.html).",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Start a local HTTP server after writing the HTML file.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8050,
        help="Port for --serve (default: 8050).",
    )
    args = parser.parse_args(argv)

    config = PipelineConfig(mode="local", input_path="", warehouse_dir=args.warehouse_dir)
    spark = get_spark_session(app_name="ais-local-dashboard")
    try:
        data = collect_dashboard_data(spark, config)
    finally:
        spark.stop()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(render_dashboard_html(data), encoding="utf-8")
    print(f"Dashboard written to: {args.output.resolve()}")

    if args.serve:
        serve_dir = str(args.output.parent.resolve())
        handler = lambda *h_args, **h_kwargs: http.server.SimpleHTTPRequestHandler(
            *h_args, directory=serve_dir, **h_kwargs
        )
        with socketserver.TCPServer(("127.0.0.1", args.port), handler) as httpd:
            print(f"Serving at http://127.0.0.1:{args.port}/{args.output.name}")
            httpd.serve_forever()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
