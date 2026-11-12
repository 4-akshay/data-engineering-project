from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .config import Paths, load_assumptions
from .pooling import adoption_savings, simulate_pooling


def _factor_for_ev_share(ev_share: float, factors: dict[str, float], base_mix: dict[str, float]) -> float:
    ev_share = float(np.clip(ev_share, 0.0, 1.0))
    non_ev = 1.0 - ev_share
    original_non_ev = base_mix["gasoline"] + base_mix["hybrid"]
    gasoline_share = non_ev * base_mix["gasoline"] / original_non_ev
    hybrid_share = non_ev * base_mix["hybrid"] / original_non_ev
    return (
        gasoline_share * factors["gasoline"]
        + hybrid_share * factors["hybrid"]
        + ev_share * factors["ev"]
    )


class ScenarioEngine:
    def __init__(self, paths: Paths | None = None, config_path: Path | None = None):
        self.paths = paths or Paths()
        self.assumptions = load_assumptions(config_path)
        trip_path = self.paths.gold / "trips.parquet"
        if not trip_path.exists():
            raise FileNotFoundError("Gold data not found. Run the pipeline before serving scenarios.")
        self.trips = pd.read_parquet(trip_path)
        factor_table = pd.read_csv(self.paths.reference / "emission_factors.csv")
        self.factors = factor_table.set_index("vehicle_type")["g_co2_per_mile"].to_dict()
        pooling = self.assumptions["pooling"]
        self.pool_result = simulate_pooling(
            self.trips,
            max_wait_minutes=pooling["max_wait_minutes"],
            max_detour_ratio=pooling["max_detour_ratio"],
        )

    def calculate(self, ev_share: float, pooling_adoption: float) -> dict[str, Any]:
        ev_share = float(np.clip(ev_share, 0.0, 1.0))
        pooling_adoption = float(np.clip(pooling_adoption, 0.0, 1.0))
        factor = _factor_for_ev_share(ev_share, self.factors, self.assumptions["fleet_mix"])
        saved_miles = adoption_savings(
            self.pool_result,
            pooling_adoption,
            self.assumptions["pooling"]["shared_miles_reduction"],
        )
        results: dict[str, float] = {}
        for percentile in ("p05", "p50", "p95"):
            total_miles = float(self.trips[f"total_miles_{percentile}"].sum())
            baseline_factor = _factor_for_ev_share(
                self.assumptions["fleet_mix"]["ev"], self.factors, self.assumptions["fleet_mix"]
            )
            baseline = total_miles * baseline_factor
            projected = max(total_miles - saved_miles, 0) * factor
            results[f"baseline_co2_kg_{percentile}"] = baseline / 1000
            results[f"projected_co2_kg_{percentile}"] = projected / 1000
            results[f"savings_co2_kg_{percentile}"] = (baseline - projected) / 1000
        return {
            "assumption_set_id": self.assumptions["assumption_set_id"],
            "scenario": {"ev_share": ev_share, "pooling_adoption": pooling_adoption},
            "results": results,
            "pooling": {
                key: value for key, value in self.pool_result.items() if key != "matched_trip_ids"
            } | {"scenario_miles_saved": saved_miles},
            "emission_factor_g_per_mile": factor,
            "limitations": self.assumptions["limitations"],
        }

    def by_zone(self, ev_share: float, pooling_adoption: float) -> list[dict[str, Any]]:
        factor = _factor_for_ev_share(ev_share, self.factors, self.assumptions["fleet_mix"])
        base_factor = _factor_for_ev_share(
            self.assumptions["fleet_mix"]["ev"], self.factors, self.assumptions["fleet_mix"]
        )
        multiplier = factor / base_factor
        pool_multiplier = 1 - (
            self.assumptions["pooling"]["shared_miles_reduction"]
            * np.clip(pooling_adoption, 0.0, 1.0)
            * self.pool_result["simulated_match_rate"]
        )
        grouped = self.trips.groupby(
            ["pickup_community_area", "name"], dropna=False
        ).agg(
            trips=("trip_id", "count"),
            co2_kg_p05=("co2_g_p05", lambda values: values.sum() / 1000),
            co2_kg_p50=("co2_g_p50", lambda values: values.sum() / 1000),
            co2_kg_p95=("co2_g_p95", lambda values: values.sum() / 1000),
            latitude=("pickup_centroid_latitude", "median"),
            longitude=("pickup_centroid_longitude", "median"),
        ).reset_index()
        for column in ("co2_kg_p05", "co2_kg_p50", "co2_kg_p95"):
            grouped[column] *= multiplier * pool_multiplier
        return grouped.replace({np.nan: None}).to_dict(orient="records")


@lru_cache(maxsize=1)
def get_engine() -> ScenarioEngine:
    return ScenarioEngine()

