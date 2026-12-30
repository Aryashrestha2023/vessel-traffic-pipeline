#!/usr/bin/env python3
"""Download real NOAA MarineCadastre daily AIS vessel traffic files.

NOAA hosts daily U.S. Coast Guard NAIS broadcast point files as zstd-compressed
CSVs at:
    https://noaaocm.blob.core.windows.net/ais/csv2/csv{year}/ais-{YYYY-MM-DD}.csv.zst

Because Databricks Free Edition restricts outbound internet access, run this
script on your own machine and upload the resulting CSV files to your Unity
Catalog volume (for example: /Volumes/workspace/ais_dev/raw_ais/).

Data source: NOAA/BOEM MarineCadastre (https://marinecadastre.gov/ais), CC0 1.0.
"""

from __future__ import annotations

import argparse
import io
import os
import sys
from datetime import date, timedelta
from pathlib import Path

import requests
import zstandard as zstd

NOAA_AIS_URL_TEMPLATE = (
    "https://noaaocm.blob.core.windows.net/ais/csv2/csv{year}/ais-{day}.csv.zst"
)
DEFAULT_START_DATE = "2026-01-01"
DEFAULT_DAYS = 3
DEFAULT_SAMPLE_ROWS = 100_000


def build_noaa_url(day: date) -> str:
    """Return the NOAA MarineCadastre daily CSV.zst URL for a given date."""
    return NOAA_AIS_URL_TEMPLATE.format(year=day.year, day=day.isoformat())


def parse_dates(start_date_str: str, num_days: int, explicit_dates: list[str] | None) -> list[date]:
    """Resolve explicit YYYY-MM-DD dates or a consecutive range."""
    if explicit_dates:
        return [date.fromisoformat(d) for d in explicit_dates]
    start = date.fromisoformat(start_date_str)
    return [start + timedelta(days=offset) for offset in range(num_days)]


def download_sample_day(
    day: date,
    output_dir: Path,
    max_rows: int,
    timeout_sec: int = 60,
) -> tuple[Path, int]:
    """Stream a daily NOAA .csv.zst file and write the first `max_rows` real rows."""
    url = build_noaa_url(day)
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / f"ais-{day.isoformat()}.csv"
    tmp_path = out_path.with_suffix(".csv.tmp")

    rows_written = 0
    try:
        with requests.get(url, stream=True, timeout=(20, timeout_sec)) as response:
            response.raise_for_status()
            dctx = zstd.ZstdDecompressor()
            with dctx.stream_reader(response.raw) as binary_stream:
                text_stream = io.TextIOWrapper(binary_stream, encoding="utf-8", newline="")
                with tmp_path.open("w", encoding="utf-8", newline="") as out_file:
                    header = text_stream.readline()
                    if not header:
                        raise RuntimeError(f"Empty stream from {url}")
                    out_file.write(header)
                    for line in text_stream:
                        out_file.write(line)
                        rows_written += 1
                        if rows_written >= max_rows:
                            break
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    os.replace(tmp_path, out_path)
    return out_path, rows_written


def download_full_day(
    day: date,
    output_dir: Path,
    keep_zst: bool = False,
    timeout_sec: int = 300,
) -> tuple[Path, int]:
    """Download a full daily NOAA .csv.zst archive and decompress it to CSV."""
    url = build_noaa_url(day)
    output_dir.mkdir(parents=True, exist_ok=True)
    zst_path = output_dir / f"ais-{day.isoformat()}.csv.zst"
    csv_path = output_dir / f"ais-{day.isoformat()}.csv"
    tmp_csv = csv_path.with_suffix(".csv.tmp")

    try:
        with requests.get(url, stream=True, timeout=(20, timeout_sec)) as response:
            response.raise_for_status()
            with zst_path.open("wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)

        rows_written = 0
        dctx = zstd.ZstdDecompressor()
        with zst_path.open("rb") as src, dctx.stream_reader(src) as reader:
            text_stream = io.TextIOWrapper(reader, encoding="utf-8", newline="")
            with tmp_csv.open("w", encoding="utf-8", newline="") as dst:
                header = text_stream.readline()
                if not header:
                    raise RuntimeError(f"Empty decompressed file from {url}")
                dst.write(header)
                for line in text_stream:
                    dst.write(line)
                    rows_written += 1
    except Exception:
        if tmp_csv.exists():
            tmp_csv.unlink()
        raise

    os.replace(tmp_csv, csv_path)
    if not keep_zst and zst_path.exists():
        zst_path.unlink()
    return csv_path, rows_written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Download real NOAA MarineCadastre daily AIS CSV files."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/raw"),
        help="Local folder to write CSV files (default: data/raw).",
    )
    parser.add_argument(
        "--start-date",
        default=DEFAULT_START_DATE,
        help=f"First day to download as YYYY-MM-DD (default: {DEFAULT_START_DATE}).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=DEFAULT_DAYS,
        help=f"Number of consecutive days to download (default: {DEFAULT_DAYS}).",
    )
    parser.add_argument(
        "--dates",
        nargs="+",
        default=None,
        help="Explicit list of YYYY-MM-DD dates (overrides --start-date and --days).",
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--sample",
        action="store_true",
        help=(
            "Stream only the first --max-rows-per-day real rows from each day's "
            "NOAA archive without downloading the full ~230 MB file (default mode)."
        ),
    )
    mode_group.add_argument(
        "--full",
        action="store_true",
        help="Download and decompress the complete daily NOAA .csv.zst archive.",
    )
    parser.add_argument(
        "--max-rows-per-day",
        type=int,
        default=DEFAULT_SAMPLE_ROWS,
        help=f"Row cap per day when using --sample (default: {DEFAULT_SAMPLE_ROWS}).",
    )
    parser.add_argument(
        "--keep-zst",
        action="store_true",
        help="With --full, keep the downloaded .csv.zst alongside the extracted .csv.",
    )
    args = parser.parse_args(argv)

    days = parse_dates(args.start_date, args.days, args.dates)
    use_full = args.full

    print("Source: NOAA/BOEM MarineCadastre AIS archive (https://marinecadastre.gov/ais)")
    print(f"Mode:   {'FULL daily files' if use_full else f'REAL SAMPLE ({args.max_rows_per_day:,} rows/day)'}")
    print(f"Output: {args.output_dir.resolve()}")
    print()

    total_rows = 0
    for day in days:
        url = build_noaa_url(day)
        print(f"Fetching {day.isoformat()} from {url} ...")
        try:
            if use_full:
                path, count = download_full_day(day, args.output_dir, keep_zst=args.keep_zst)
            else:
                path, count = download_sample_day(day, args.output_dir, max_rows=args.max_rows_per_day)
        except requests.RequestException as exc:
            print(
                f"ERROR: Could not download real NOAA AIS data from {url}: {exc}\n"
                "Check your internet connection or verify the date exists on\n"
                f"https://noaaocm.blob.core.windows.net/ais/csv2/csv{day.year}/index.html",
                file=sys.stderr,
            )
            return 1

        size_mb = path.stat().st_size / (1024 * 1024)
        total_rows += count
        print(f"  Saved {path.name}: {count:,} real rows ({size_mb:.2f} MB)")

    print()
    print(f"Done. Downloaded {total_rows:,} real AIS rows across {len(days)} day(s).")
    print(
        "Databricks Free Edition tip: outbound internet is restricted in Free Edition.\n"
        "Upload these CSV files manually (or via `databricks fs cp`) to your Unity Catalog volume:\n"
        "  /Volumes/workspace/ais_dev/raw_ais/"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
