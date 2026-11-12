from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd


def simulate_pooling(
    trips: pd.DataFrame,
    max_wait_minutes: int = 15,
    max_detour_ratio: float = 0.20,
) -> dict[str, Any]:
    """Estimate matchable trips using a deterministic windowed greedy OD matcher.

    Coarse source timestamps do not allow route reconstruction. Compatibility therefore
    requires the same origin/destination zones, a bounded time window, and similar trip miles.
    """
    required = {
        "trip_id", "trip_start_timestamp", "pickup_community_area",
        "dropoff_community_area", "trip_miles", "shared_trip_match",
    }
    missing = required - set(trips.columns)
    if missing:
        raise ValueError(f"Pooling input missing columns: {sorted(missing)}")
    work = trips.dropna(
        subset=["pickup_community_area", "dropoff_community_area", "trip_start_timestamp"]
    ).copy()
    work["trip_start_timestamp"] = pd.to_datetime(work["trip_start_timestamp"])
    work = work.sort_values(
        ["pickup_community_area", "dropoff_community_area", "trip_start_timestamp", "trip_id"]
    )
    matched_ids: set[str] = set()
    matched_passenger_miles = 0.0
    pairs = 0
    for _, group in work.groupby(["pickup_community_area", "dropoff_community_area"]):
        records = list(group.itertuples())
        index = 0
        while index + 1 < len(records):
            first = records[index]
            second = records[index + 1]
            wait = (second.trip_start_timestamp - first.trip_start_timestamp).total_seconds() / 60
            distance_ratio = abs(first.trip_miles - second.trip_miles) / max(
                first.trip_miles, second.trip_miles, 0.01
            )
            if wait <= max_wait_minutes and distance_ratio <= max_detour_ratio:
                matched_ids.update([str(first.trip_id), str(second.trip_id)])
                matched_passenger_miles += float(first.trip_miles + second.trip_miles)
                pairs += 1
                index += 2
            else:
                index += 1
    observed = work["shared_trip_match"].fillna(False).astype(bool)
    return {
        "eligible_trips": len(work),
        "matched_trips": len(matched_ids),
        "matched_pairs": pairs,
        "simulated_match_rate": len(matched_ids) / len(work) if len(work) else 0.0,
        "observed_match_rate": float(observed.mean()) if len(work) else 0.0,
        "matched_passenger_miles": matched_passenger_miles,
        "matched_trip_ids": matched_ids,
        "max_wait_minutes": max_wait_minutes,
        "max_detour_ratio": max_detour_ratio,
    }


def adoption_savings(
    match_result: dict[str, Any],
    adoption: float,
    shared_miles_reduction: float,
) -> float:
    """Return deterministic miles saved for the requested share of feasible matches."""
    return float(
        match_result["matched_passenger_miles"]
        * np.clip(adoption, 0.0, 1.0)
        * np.clip(shared_miles_reduction, 0.0, 1.0)
    )

