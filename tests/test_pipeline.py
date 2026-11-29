import logging
from pathlib import Path

import pandas as pd
import pytest

from rideshare_emissions.config import Paths
from rideshare_emissions.pipeline import (
    _canonical_frame,
    build_lakehouse,
    ingest_local_csv,
    ingest_socrata_range,
)
from rideshare_emissions.scenario import ScenarioEngine


def test_canonical_frame_normalizes_chicago_display_exports(tmp_path: Path):
    files = []
    for name, day in (("old", "2025-01-25T00:00:00.000"), ("new", "10/02/2026 11:45:00 PM")):
        path = tmp_path / f"{name}.parquet"
        pd.DataFrame({
            "trip_id": [name],
            "trip_start_timestamp": [day],
            "trip_end_timestamp": [day],
            "trip_seconds": ["600" if name == "old" else "1,000"],
            "fare": [10 if name == "old" else "$32.5"],
            "trip_total": [12 if name == "old" else "$56.82"],
        }).to_parquet(path, index=False)
        files.append(path)

    canonical = _canonical_frame(files).set_index("trip_id")
    for column in ("trip_start_timestamp", "trip_end_timestamp"):
        assert canonical.loc["old", column] == pd.Timestamp("2025-01-25")
        assert canonical.loc["new", column] == pd.Timestamp("2026-10-02 23:45")
    assert canonical["trip_seconds"].tolist() == [600, 1000]
    assert canonical["fare"].tolist() == [10, 32.5]
    assert canonical["trip_total"].tolist() == [12, 56.82]


def test_local_csv_normalizes_display_style_column_names(tmp_path: Path):
    source = tmp_path / "trips.csv"
    pd.DataFrame(
        {
            "Trip ID": ["trip-1"],
            "Trip Start Timestamp": ["2026-10-01 08:15:00"],
            "Trip End Timestamp": ["2026-10-01 08:25:00"],
            "Trip Seconds": [600],
            "Trip Miles": [2.5],
        }
    ).to_csv(source, index=False)

    paths = Paths(tmp_path / "project")
    assert ingest_local_csv(source, paths) == 1

    bronze_path = next(paths.bronze.glob("year=2026/month=10/trips-*.parquet"))
    bronze = pd.read_parquet(bronze_path)
    assert {"trip_id", "trip_start_timestamp", "trip_miles"}.issubset(bronze.columns)


def test_socrata_ingestion_includes_both_range_dates(tmp_path: Path, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="rideshare_emissions.pipeline")
    requested_params = []
    api_rows = [
        {"trip_id": "a", "trip_start_timestamp": "2026-10-01T00:00:00"},
        {"trip_id": "b", "trip_start_timestamp": "2026-10-02T23:59:59"},
    ]

    class Response:
        def __init__(self, rows):
            self.rows = rows

        def raise_for_status(self):
            pass

        def json(self):
            return self.rows

    def fake_get(url, params, timeout):
        requested_params.append(params)
        offset = params["$offset"]
        return Response(api_rows[offset : offset + params["$limit"]])

    monkeypatch.setattr("requests.get", fake_get)
    rows = ingest_socrata_range(
        "dataset",
        "2026-10-01",
        "2026-10-02",
        Paths(tmp_path),
        limit=1,
    )

    assert rows == 2
    assert requested_params[0]["$where"] == (
        "trip_start_timestamp >= '2026-10-01T00:00:00' AND "
        "trip_start_timestamp < '2026-10-03T00:00:00'"
    )
    assert [params["$offset"] for params in requested_params] == [0, 1, 2]
    assert "Starting Socrata ingestion" in caplog.text
    assert "Fetched Socrata page" in caplog.text
    assert "Socrata ingestion complete" in caplog.text


def test_socrata_ingestion_rejects_reversed_date_range(tmp_path: Path):
    with pytest.raises(ValueError, match="End date"):
        ingest_socrata_range(
            "dataset", "2026-10-02", "2026-10-01", Paths(tmp_path)
        )


def test_pipeline_deduplicates_and_quality_gates(tmp_path: Path):
    source = tmp_path / "trips.csv"
    pd.DataFrame(
        {
            "trip_id": ["a", "a", "b", "c"],
            "trip_start_timestamp": ["2025-01-01 10:00"] * 4,
            "trip_end_timestamp": ["2025-01-01 10:10"] * 4,
            "trip_seconds": [600, 600, 0, 600],
            "trip_miles": [3.0, 3.0, 3.0, 4.0],
            "pickup_community_area": [1, 1, 1, 2],
            "dropoff_community_area": [2, 2, 2, 3],
            "fare": [10, 10, 10, 12],
            "trip_total": [12, 12, 12, 14],
            "shared_trip_authorized": [False] * 4,
            "shared_trip_match": [False] * 4,
            "trips_pooled": [1] * 4,
            "pickup_centroid_latitude": [41.9] * 4,
            "pickup_centroid_longitude": [-87.7] * 4,
            "dropoff_centroid_latitude": [41.8] * 4,
            "dropoff_centroid_longitude": [-87.6] * 4,
        }
    ).to_csv(source, index=False)
    root = tmp_path / "project"
    (root / "config").mkdir(parents=True)
    (root / "data" / "reference").mkdir(parents=True)
    repository = Path(__file__).resolve().parents[1]
    (root / "config" / "assumptions.json").write_bytes(
        (repository / "config" / "assumptions.json").read_bytes()
    )
    for name in ("emission_factors.csv", "zones.csv"):
        (root / "data" / "reference" / name).write_bytes(
            (repository / "data" / "reference" / name).read_bytes()
        )
    paths = Paths(root)
    ingest_local_csv(source, paths)
    result = build_lakehouse(paths, root / "config" / "assumptions.json")
    assert result["quality"]["duplicate_trip_ids_removed"] == 1
    assert result["quality"]["drop_counts"]["nonpositive_seconds"] == 1
    assert result["rows"] == 2
    assert (paths.gold / "zone_hour.parquet").exists()
    deadhead = pd.read_parquet(paths.gold / "deadhead_model.parquet")
    assert deadhead["deadhead_ratio_p05"].le(deadhead["deadhead_ratio_p50"]).all()
    assert deadhead["deadhead_ratio_p50"].le(deadhead["deadhead_ratio_p95"]).all()
    pooling = pd.read_parquet(paths.gold / "pooling_scenarios.parquet")
    assert len(pooling) == 3
    engine = ScenarioEngine(paths, root / "config" / "assumptions.json")
    scenario = engine.calculate(ev_share=1.0, pooling_adoption=0.5)
    assert scenario["results"]["projected_co2_kg_p50"] < scenario["results"][
        "baseline_co2_kg_p50"
    ]
