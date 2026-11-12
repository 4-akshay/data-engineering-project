from pathlib import Path

import pandas as pd

from rideshare_emissions.config import Paths
from rideshare_emissions.pipeline import build_lakehouse, ingest_local_csv
from rideshare_emissions.scenario import ScenarioEngine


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
