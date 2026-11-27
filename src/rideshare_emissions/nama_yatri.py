from __future__ import annotations

import hashlib
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from .config import Paths

logger = logging.getLogger(__name__)

EMISSIONS_FACTOR_G_CO2_PER_KM = 121.3
EMISSIONS_FACTOR_SOURCE = (
    "ICCT India passenger-car fleet average for FY 2020-21; used as a proxy"
)
EMISSIONS_SCOPE = (
    "Estimated tailpipe CO2 from reported distance; excludes deadhead and upstream emissions"
)

COUNT_COLUMNS = (
    "search_for_estimates",
    "search_which_got_estimates",
    "search_for_quotes",
    "search_which_got_quotes",
    "bookings_generated",
    "ongoing_trips",
    "completed_trips",
    "cancelled_trips",
)

MEASURE_COLUMNS = ("avg_dist_per_trip", "avg_fare", "driver_earning", "total_distance")

RATE_DEFINITIONS = {
    "search_to_estimate_ratio": ("search_which_got_estimates", "search_for_estimates"),
    "estimate_to_quote_search_ratio": ("search_for_quotes", "search_which_got_estimates"),
    "quote_acceptance_ratio": ("search_which_got_quotes", "search_for_quotes"),
    "quotes_to_booking_rate": ("bookings_generated", "search_which_got_quotes"),
    "booking_cancellation_ratio": ("cancelled_trips", "bookings_generated"),
    "conversation_rate": ("completed_trips", "search_for_estimates"),
}

REQUIRED_COLUMNS = (
    "ac_code",
    "ac_name",
    *COUNT_COLUMNS,
    *MEASURE_COLUMNS,
    *RATE_DEFINITIONS,
)


def _data_root(paths: Paths | None = None) -> Path:
    return (paths or Paths()).data / "nama_yatri"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(
        json.dumps(
            {"created_at_utc": datetime.now(UTC).isoformat(), **payload},
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )


def _normalize_and_validate(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.copy()
    frame.columns = (
        frame.columns.astype(str)
        .str.strip()
        .str.lower()
        .str.replace(r"[^a-z0-9]+", "_", regex=True)
        .str.strip("_")
    )
    duplicate_columns = frame.columns[frame.columns.duplicated()].unique().tolist()
    if duplicate_columns:
        raise ValueError(f"CSV has duplicate columns after name normalization: {duplicate_columns}")

    missing = set(REQUIRED_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"Namma Yatri CSV is missing required columns: {sorted(missing)}")

    for column in ("ac_code", "ac_name"):
        frame[column] = frame[column].astype("string").str.strip()
        if frame[column].isna().any() or frame[column].eq("").any():
            raise ValueError(f"Namma Yatri CSV contains blank values in {column}")
    if frame["ac_code"].duplicated().any():
        duplicates = frame.loc[frame["ac_code"].duplicated(keep=False), "ac_code"].tolist()
        raise ValueError(f"Namma Yatri CSV contains duplicate AC_CODE values: {duplicates}")

    for column in COUNT_COLUMNS:
        values = pd.to_numeric(frame[column], errors="coerce")
        invalid = values.isna() | values.lt(0) | values.mod(1).ne(0)
        if invalid.any():
            raise ValueError(f"Namma Yatri column {column} must contain nonnegative whole numbers")
        frame[column] = values.astype("int64")

    for column in MEASURE_COLUMNS:
        original = frame[column]
        values = pd.to_numeric(original, errors="coerce")
        invalid = original.isna() | values.isna() | ~np.isfinite(values.astype(float))
        if invalid.any() or values.lt(0).any():
            raise ValueError(f"Namma Yatri column {column} must contain finite nonnegative numbers")
        frame[column] = values.astype(float)

    for rate, (numerator, denominator) in RATE_DEFINITIONS.items():
        original = frame[rate]
        values = pd.to_numeric(original, errors="coerce")
        if (original.notna() & values.isna()).any():
            raise ValueError(f"Namma Yatri column {rate} contains non-numeric values")
        if values.dropna().lt(0).any() or not np.isfinite(values.dropna().astype(float)).all():
            raise ValueError(f"Namma Yatri column {rate} must contain finite nonnegative ratios")

        calculated = frame[numerator].div(frame[denominator].replace(0, np.nan))
        mismatch = original.notna() & (
            calculated.isna() | (values - calculated).abs().gt(0.00011)
        )
        if mismatch.any():
            raise ValueError(
                f"Namma Yatri column {rate} does not match its count-derived value "
                f"for {int(mismatch.sum())} areas"
            )
        frame[rate] = values.astype(float)
        frame[f"calculated_{rate}"] = calculated.astype(float)

    return frame


def ingest_nama_yatri_csv(source: Path, paths: Paths | None = None) -> int:
    """Store an immutable raw snapshot of the Namma Yatri CSV as Bronze Parquet."""
    source = Path(source)
    root = _data_root(paths)
    bronze_dir = root / "bronze"
    manifests_dir = root / "manifests"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    manifests_dir.mkdir(parents=True, exist_ok=True)

    source_hash = _sha256(source)
    bronze_path = bronze_dir / f"nama-yatri-{source_hash[:12]}.parquet"
    frame = pd.read_csv(source, low_memory=False)
    if not bronze_path.exists():
        frame.to_parquet(bronze_path, index=False)
    (root / "latest_bronze.json").write_text(
        json.dumps({"file": bronze_path.name}, indent=2),
        encoding="utf-8",
    )
    _write_json(
        manifests_dir / f"ingestion-{source_hash[:12]}.json",
        {
            "source": str(source),
            "source_sha256": source_hash,
            "rows": len(frame),
            "bronze_file": bronze_path.name,
        },
    )
    logger.info("Namma Yatri Bronze ingestion complete: rows=%d file=%s", len(frame), bronze_path)
    return len(frame)


def build_nama_yatri_lakehouse(paths: Paths | None = None) -> dict[str, Any]:
    """Validate the latest Bronze snapshot and build Silver, Gold, and DuckDB views."""
    root = _data_root(paths)
    bronze_dir = root / "bronze"
    silver_dir = root / "silver"
    gold_dir = root / "gold"
    manifests_dir = root / "manifests"
    for directory in (silver_dir, gold_dir, manifests_dir):
        directory.mkdir(parents=True, exist_ok=True)

    pointer_path = root / "latest_bronze.json"
    if not pointer_path.exists():
        raise FileNotFoundError("No Namma Yatri Bronze snapshot found; run nama-yatri ingestion first")
    bronze_name = json.loads(pointer_path.read_text(encoding="utf-8")).get("file")
    if not bronze_name or Path(bronze_name).name != bronze_name:
        raise ValueError("Namma Yatri latest Bronze pointer is invalid")
    bronze_path = bronze_dir / bronze_name
    if not bronze_path.exists():
        raise FileNotFoundError(f"Namma Yatri Bronze snapshot is missing: {bronze_path}")

    logger.info("Building Namma Yatri Silver and Gold from %s", bronze_path)
    areas = _normalize_and_validate(pd.read_parquet(bronze_path))
    silver_path = silver_dir / "areas.parquet"
    areas.to_parquet(silver_path, index=False)

    area_metrics = areas.sort_values(
        ["bookings_generated", "ac_code"], ascending=[False, True], kind="stable"
    ).reset_index(drop=True)
    area_metrics["emissions_factor_g_co2_per_km"] = EMISSIONS_FACTOR_G_CO2_PER_KM
    area_metrics["estimated_tailpipe_co2_kg"] = (
        area_metrics["total_distance"] * EMISSIONS_FACTOR_G_CO2_PER_KM / 1000
    )
    area_path = gold_dir / "area_metrics.parquet"
    area_metrics.to_parquet(area_path, index=False)

    summary: dict[str, Any] = {"area_count": len(areas)}
    for column in COUNT_COLUMNS:
        summary[f"total_{column}"] = int(areas[column].sum())
    summary["total_driver_earning"] = float(areas["driver_earning"].sum())
    summary["total_distance"] = float(areas["total_distance"].sum())
    summary["emissions_factor_g_co2_per_km"] = EMISSIONS_FACTOR_G_CO2_PER_KM
    summary["emissions_factor_source"] = EMISSIONS_FACTOR_SOURCE
    summary["emissions_scope"] = EMISSIONS_SCOPE
    summary["total_estimated_tailpipe_co2_kg"] = (
        summary["total_distance"] * EMISSIONS_FACTOR_G_CO2_PER_KM / 1000
    )
    summary["mean_area_avg_dist_per_trip"] = float(areas["avg_dist_per_trip"].mean())
    summary["mean_area_avg_fare"] = float(areas["avg_fare"].mean())
    for rate, (numerator, denominator) in RATE_DEFINITIONS.items():
        denominator_total = summary[f"total_{denominator}"]
        summary[rate] = (
            summary[f"total_{numerator}"] / denominator_total if denominator_total else None
        )

    summary_path = gold_dir / "summary.parquet"
    pd.DataFrame([summary]).to_parquet(summary_path, index=False)

    database_path = root / "nama_yatri.duckdb"
    connection = duckdb.connect(str(database_path))
    try:
        for view_name, parquet_path in (
            ("gold_nama_yatri_areas", area_path),
            ("gold_nama_yatri_summary", summary_path),
        ):
            parquet = str(parquet_path.resolve()).replace("\\", "/").replace("'", "''")
            connection.execute(
                f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM read_parquet('{parquet}')"
            )
    finally:
        connection.close()

    quality = {
        "input_rows": len(areas),
        "unique_ac_codes": bool(areas["ac_code"].is_unique),
        "missing_source_rates": {
            rate: int(areas[rate].isna().sum()) for rate in RATE_DEFINITIONS
        },
        "zero_denominator_areas": {
            rate: int(areas[denominator].eq(0).sum())
            for rate, (_, denominator) in RATE_DEFINITIONS.items()
        },
    }
    _write_json(
        manifests_dir / "latest_build.json",
        {
            "bronze_file": bronze_path.name,
            "silver_file": str(silver_path),
            "gold_tables": ["area_metrics", "summary"],
            "quality": quality,
        },
    )
    logger.info(
        "Namma Yatri Gold build complete: areas=%d database=%s",
        len(area_metrics),
        database_path,
    )
    return {
        "rows": len(area_metrics),
        "summary": summary,
        "quality": quality,
        "gold_tables": ["area_metrics", "summary"],
    }


def run_nama_yatri_pipeline(source: Path, paths: Paths | None = None) -> dict[str, Any]:
    """Ingest one Namma Yatri CSV snapshot and build its analytics."""
    ingested_rows = ingest_nama_yatri_csv(source, paths)
    result = build_nama_yatri_lakehouse(paths)
    return {"ingested_rows": ingested_rows, **result}


def read_nama_yatri_summary(paths: Paths | None = None) -> dict[str, Any]:
    path = _data_root(paths) / "gold" / "summary.parquet"
    if not path.exists():
        raise FileNotFoundError("Namma Yatri Gold data not found; run the Namma Yatri pipeline first")
    frame = pd.read_parquet(path)
    return json.loads(frame.to_json(orient="records"))[0]


def read_nama_yatri_areas(
    paths: Paths | None = None, limit: int | None = None
) -> list[dict[str, Any]]:
    path = _data_root(paths) / "gold" / "area_metrics.parquet"
    if not path.exists():
        raise FileNotFoundError("Namma Yatri Gold data not found; run the Namma Yatri pipeline first")
    frame = pd.read_parquet(path)
    if limit is not None:
        frame = frame.head(limit)
    return json.loads(frame.to_json(orient="records"))
