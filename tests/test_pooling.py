import pandas as pd

from rideshare_emissions.pooling import adoption_savings, simulate_pooling


def test_windowed_matcher_respects_od_time_and_distance():
    trips = pd.DataFrame(
        {
            "trip_id": ["a", "b", "c"],
            "trip_start_timestamp": pd.to_datetime(
                ["2025-01-01 10:00", "2025-01-01 10:10", "2025-01-01 10:12"]
            ),
            "pickup_community_area": [1, 1, 1],
            "dropoff_community_area": [2, 2, 3],
            "trip_miles": [5.0, 5.5, 5.0],
            "shared_trip_match": [False, True, False],
        }
    )
    result = simulate_pooling(trips, max_wait_minutes=15, max_detour_ratio=0.2)
    assert result["matched_pairs"] == 1
    assert result["matched_trips"] == 2
    assert result["simulated_match_rate"] == 2 / 3
    assert adoption_savings(result, 0.5, 0.4) == 2.1

