import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from rideshare_emissions.config import Paths
from rideshare_emissions.nama_yatri import (
    build_nama_yatri_lakehouse,
    ingest_nama_yatri_csv,
    run_nama_yatri_pipeline,
)


def _area(
    code: str,
    name: str,
    search_for_estimates: int,
    search_which_got_estimates: int,
    search_for_quotes: int,
    search_which_got_quotes: int,
    bookings_generated: int,
    completed_trips: int,
    cancelled_trips: int,
    driver_earning: int,
    total_distance: float,
) -> dict:
    ongoing_trips = 0
    counts = {
        "search_for_estimates": search_for_estimates,
        "search_which_got_estimates": search_which_got_estimates,
        "search_for_quotes": search_for_quotes,
        "search_which_got_quotes": search_which_got_quotes,
        "bookings_generated": bookings_generated,
        "ongoing_trips": ongoing_trips,
        "completed_trips": completed_trips,
        "cancelled_trips": cancelled_trips,
    }
    rates = {
        "search_to_estimate_ratio": ("search_which_got_estimates", "search_for_estimates"),
        "estimate_to_quote_search_ratio": ("search_for_quotes", "search_which_got_estimates"),
        "quote_acceptance_ratio": ("search_which_got_quotes", "search_for_quotes"),
        "quotes_to_booking_rate": ("bookings_generated", "search_which_got_quotes"),
        "booking_cancellation_ratio": ("cancelled_trips", "bookings_generated"),
        "conversation_rate": ("completed_trips", "search_for_estimates"),
    }
    row = {
        "AC_CODE": code,
        "AC_NAME": name,
        **counts,
        "avg_dist_per_trip": 5.0,
        "avg_fare": 100.0,
        "driver_earning": driver_earning,
        "total_distance": total_distance,
    }
    for rate, (numerator, denominator) in rates.items():
        divisor = counts[denominator]
        row[rate] = round(counts[numerator] / divisor, 4) if divisor else None
    return row


def test_nama_yatri_pipeline_builds_gold_and_duckdb_views(tmp_path: Path):
    source = tmp_path / "nama_yatri.csv"
    pd.DataFrame(
        [
            _area("150", "Yelahanka", 100, 90, 95, 60, 55, 30, 24, 10000, 500),
            _area("ca_0", "Other", 10, 10, 12, 6, 5, 3, 2, 5000, 100),
            _area("210", "No quotes", 10, 10, 0, 0, 0, 0, 0, 0, 0),
        ]
    ).to_csv(source, index=False)
    paths = Paths(tmp_path / "project")

    result = run_nama_yatri_pipeline(source, paths)

    assert result["ingested_rows"] == 3
    assert result["rows"] == 3
    assert result["summary"]["total_bookings_generated"] == 60
    assert result["summary"]["total_completed_trips"] == 33
    assert result["summary"]["total_distance"] == 600
    assert result["summary"]["emissions_factor_g_co2_per_km"] == 121.3
    assert result["summary"]["total_estimated_tailpipe_co2_kg"] == 72.78
    assert result["quality"]["missing_source_rates"]["quote_acceptance_ratio"] == 1

    areas = pd.read_parquet(paths.data / "nama_yatri" / "gold" / "area_metrics.parquet")
    assert areas.iloc[0]["ac_code"] == "150"
    assert areas.iloc[0]["estimated_tailpipe_co2_kg"] == 60.65
    ratio = areas.loc[
        areas["ac_code"] == "ca_0", "calculated_estimate_to_quote_search_ratio"
    ].item()
    assert ratio > 1
    assert areas.loc[areas["ac_code"] == "210", "calculated_quote_acceptance_ratio"].isna().all()

    database_path = paths.data / "nama_yatri" / "nama_yatri.duckdb"
    with duckdb.connect(str(database_path), read_only=True) as connection:
        assert connection.execute("SELECT COUNT(*) FROM gold_nama_yatri_areas").fetchone()[0] == 3
        assert connection.execute("SELECT area_count FROM gold_nama_yatri_summary").fetchone()[0] == 3


def test_nama_yatri_build_requires_bronze_snapshot(tmp_path: Path):
    with pytest.raises(FileNotFoundError, match="Bronze snapshot"):
        build_nama_yatri_lakehouse(Paths(tmp_path / "empty"))


def test_nama_yatri_ingestion_preserves_snapshot_and_hash_pointer(tmp_path: Path):
    source = tmp_path / "nama_yatri.csv"
    pd.DataFrame(
        [_area("150", "Yelahanka", 100, 90, 95, 60, 55, 30, 24, 10000, 500)]
    ).to_csv(source, index=False)
    paths = Paths(tmp_path / "project")

    assert ingest_nama_yatri_csv(source, paths) == 1

    root = paths.data / "nama_yatri"
    pointer = json.loads((root / "latest_bronze.json").read_text(encoding="utf-8"))
    assert (root / "bronze" / pointer["file"]).exists()
