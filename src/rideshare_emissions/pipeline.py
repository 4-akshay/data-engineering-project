from __future__ import annotations

import hashlib
import json
import logging
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler

from .config import Paths, ensure_directories, load_assumptions
from .pooling import adoption_savings, simulate_pooling

logger = logging.getLogger(__name__)

CANONICAL_ALIASES = {
    "trip_id": ["trip_id"],
    "trip_start_timestamp": ["trip_start_timestamp", "trip_start_time"],
    "trip_end_timestamp": ["trip_end_timestamp", "trip_end_time"],
    "trip_seconds": ["trip_seconds", "duration_seconds"],
    "trip_miles": ["trip_miles", "miles"],
    "pickup_census_tract": ["pickup_census_tract", "pickup_tract"],
    "dropoff_census_tract": ["dropoff_census_tract", "dropoff_tract"],
    "pickup_community_area": ["pickup_community_area", "pickup_area"],
    "dropoff_community_area": ["dropoff_community_area", "dropoff_area"],
    "fare": ["fare"],
    "trip_total": ["trip_total", "total"],
    "shared_trip_authorized": ["shared_trip_authorized", "shared_authorized"],
    "shared_trip_match": ["shared_trip_match", "shared_match"],
    "trips_pooled": ["trips_pooled"],
    "pickup_centroid_latitude": ["pickup_centroid_latitude", "pickup_latitude"],
    "pickup_centroid_longitude": ["pickup_centroid_longitude", "pickup_longitude"],
    "dropoff_centroid_latitude": ["dropoff_centroid_latitude", "dropoff_latitude"],
    "dropoff_centroid_longitude": ["dropoff_centroid_longitude", "dropoff_longitude"],
}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_manifest(paths: Paths, name: str, payload: dict[str, Any]) -> None:
    payload = {"created_at_utc": datetime.now(UTC).isoformat(), **payload}
    (paths.manifests / f"{name}.json").write_text(
        json.dumps(payload, indent=2, default=str), encoding="utf-8"
    )


def ingest_local_csv(source: Path, paths: Paths | None = None) -> int:
    """Copy a source CSV into immutable year/month-partitioned bronze Parquet."""
    paths = paths or Paths()
    ensure_directories(paths)
    frame = pd.read_csv(source, low_memory=False)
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
    timestamp_name = next(
        (name for name in CANONICAL_ALIASES["trip_start_timestamp"] if name in frame.columns), None
    )
    if not timestamp_name:
        raise ValueError("Source has no recognized trip start timestamp")
    timestamps = pd.to_datetime(frame[timestamp_name], format="mixed", errors="coerce")
    if timestamps.isna().any():
        raise ValueError(f"Source contains {int(timestamps.isna().sum())} invalid timestamps")
    frame["source_year"] = timestamps.dt.year.astype("int16")
    frame["source_month"] = timestamps.dt.month.astype("int8")
    for (year, month), partition in frame.groupby(["source_year", "source_month"], sort=True):
        destination = paths.bronze / f"year={year}" / f"month={month:02d}"
        destination.mkdir(parents=True, exist_ok=True)
        output = destination / f"trips-{_sha256(source)[:12]}.parquet"
        partition.drop(columns=["source_year", "source_month"]).to_parquet(output, index=False)
    _write_manifest(
        paths,
        "bronze_ingestion",
        {"source": str(source), "source_sha256": _sha256(source), "rows": len(frame)},
    )
    return len(frame)


def ingest_socrata_range(
    dataset_id: str,
    start_date: str,
    end_date: str,
    paths: Paths | None = None,
    limit: int = 50000,
) -> int:
    """Pull an inclusive date range from Chicago Socrata with paginated `$where` filters."""
    import requests

    paths = paths or Paths()
    start_day = datetime.strptime(start_date, "%Y-%m-%d").date()
    end_day = datetime.strptime(end_date, "%Y-%m-%d").date()
    if start_day.isoformat() != start_date or end_day.isoformat() != end_date:
        raise ValueError("Dates must use YYYY-MM-DD format")
    if end_day < start_day:
        raise ValueError("End date must be on or after start date")
    start = pd.Timestamp(start_day)
    end = pd.Timestamp(end_day) + pd.Timedelta(days=1)
    url = f"https://data.cityofchicago.org/resource/{dataset_id}.json"
    logger.info(
        "Starting Socrata ingestion: dataset_id=%s date_range=%s..%s page_size=%d",
        dataset_id,
        start_date,
        end_date,
        limit,
    )
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        params = {
            "$where": (
                f"trip_start_timestamp >= '{start:%Y-%m-%dT00:00:00}' AND "
                f"trip_start_timestamp < '{end:%Y-%m-%dT00:00:00}'"
            ),
            "$limit": limit,
            "$offset": offset,
            "$order": "trip_start_timestamp,trip_id",
        }
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()
        page = response.json()
        rows.extend(page)
        logger.info(
            "Fetched Socrata page: offset=%d page_rows=%d total_rows=%d",
            offset,
            len(page),
            len(rows),
        )
        if len(page) < limit:
            break
        offset += limit
    if not rows:
        logger.info(
            "No Socrata rows found: dataset_id=%s date_range=%s..%s",
            dataset_id,
            start_date,
            end_date,
        )
        return 0
    staging = paths.data / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    csv_path = staging / f"socrata-{dataset_id}-{start_date}-to-{end_date}.csv"
    pd.DataFrame(rows).to_csv(csv_path, index=False)
    try:
        ingested_rows = ingest_local_csv(csv_path, paths)
        logger.info(
            "Socrata ingestion complete: dataset_id=%s date_range=%s..%s rows=%d",
            dataset_id,
            start_date,
            end_date,
            ingested_rows,
        )
        return ingested_rows
    finally:
        csv_path.unlink(missing_ok=True)


def ingest_weather_csv(source: Path, paths: Paths | None = None) -> int:
    """Ingest observed hourly weather with timestamp, temperature, rain and snow columns."""
    paths = paths or Paths()
    ensure_directories(paths)
    frame = pd.read_csv(source)
    required = {"timestamp", "temperature_c", "rain_mm", "snow_mm"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"Weather source missing columns: {sorted(missing)}")
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], errors="raise").dt.floor("h")
    frame.to_parquet(paths.bronze / "weather.parquet", index=False)
    _write_manifest(paths, "weather_ingestion", {"source": str(source), "rows": len(frame)})
    return len(frame)


def ingest_zone_data(
    boundaries_source: str | Path,
    demographics_source: Path | None = None,
    paths: Paths | None = None,
) -> int:
    """Ingest community-area GeoJSON and optional area-level demographic enrichment.

    The demographic CSV must use `community_area` as its join key. Other columns are
    retained unchanged so releases from different years can be versioned without a schema
    rewrite.
    """
    import requests

    paths = paths or Paths()
    ensure_directories(paths)
    if str(boundaries_source).startswith(("https://", "http://")):
        response = requests.get(str(boundaries_source), timeout=60)
        response.raise_for_status()
        payload = response.json()
        source_label = str(boundaries_source)
    else:
        boundary_path = Path(boundaries_source)
        payload = json.loads(boundary_path.read_text(encoding="utf-8"))
        source_label = str(boundary_path)
    if payload.get("type") != "FeatureCollection" or not payload.get("features"):
        raise ValueError("Boundary source is not a populated GeoJSON FeatureCollection")
    (paths.reference / "community_areas.geojson").write_text(
        json.dumps(payload, separators=(",", ":")), encoding="utf-8"
    )
    demographics_rows = 0
    if demographics_source:
        demographics = pd.read_csv(demographics_source)
        if "community_area" not in demographics.columns:
            raise ValueError("Demographic source must contain community_area")
        demographics.to_parquet(paths.reference / "zone_demographics.parquet", index=False)
        demographics_rows = len(demographics)
    _write_manifest(
        paths,
        "zone_ingestion",
        {
            "boundaries_source": source_label,
            "boundary_features": len(payload["features"]),
            "demographics_source": str(demographics_source) if demographics_source else None,
            "demographics_rows": demographics_rows,
        },
    )
    return len(payload["features"])


def _canonical_frame(bronze_files: list[Path]) -> pd.DataFrame:
    frames = [pd.read_parquet(path) for path in bronze_files]
    raw = pd.concat(frames, ignore_index=True)
    canonical: dict[str, pd.Series] = {}
    for target, aliases in CANONICAL_ALIASES.items():
        present = [name for name in aliases if name in raw.columns]
        if not present:
            canonical[target] = pd.Series(pd.NA, index=raw.index)
            continue
        combined = raw[present[0]]
        for alias in present[1:]:
            combined = combined.combine_first(raw[alias])
        canonical[target] = combined
    frame = pd.DataFrame(canonical)
    for column in ("trip_start_timestamp", "trip_end_timestamp"):
        frame[column] = pd.to_datetime(frame[column], format="mixed", errors="coerce")
    # Chicago display exports group thousands in trip durations, for example "1,000".
    frame["trip_seconds"] = frame["trip_seconds"].replace(
        {r"^([+-]?\d{1,3}),(\d{3})$": r"\1\2"}, regex=True
    )
    # The same exports prefix monetary values with a dollar sign.
    for column in ("fare", "trip_total"):
        frame[column] = frame[column].replace({r"^\$(?=\d)": ""}, regex=True)
    numeric = [
        "trip_seconds", "trip_miles", "pickup_census_tract", "dropoff_census_tract",
        "pickup_community_area", "dropoff_community_area", "fare", "trip_total",
        "trips_pooled", "pickup_centroid_latitude", "pickup_centroid_longitude",
        "dropoff_centroid_latitude", "dropoff_centroid_longitude",
    ]
    for column in numeric:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    for column in ("shared_trip_authorized", "shared_trip_match"):
        frame[column] = frame[column].astype("string").str.lower().isin(["true", "1", "yes"])
    return frame


def build_lakehouse(paths: Paths | None = None, config_path: Path | None = None) -> dict[str, Any]:
    """Build quality-gated silver and gold tables from all bronze partitions."""
    paths = paths or Paths()
    ensure_directories(paths)
    assumptions = load_assumptions(config_path)
    quality = assumptions["quality"]
    bronze_files = sorted(paths.bronze.glob("year=*/month=*/trips-*.parquet"))
    if not bronze_files:
        raise FileNotFoundError("No bronze trip partitions found; run ingest first")
    raw = _canonical_frame(bronze_files)
    input_rows = len(raw)
    duplicate_count = int(raw.duplicated("trip_id", keep="first").sum())
    raw = raw.drop_duplicates("trip_id", keep="first")
    speed = raw["trip_miles"] / (raw["trip_seconds"] / 3600)
    rules = {
        "invalid_id_or_timestamp": raw["trip_id"].isna() | raw["trip_start_timestamp"].isna(),
        "nonpositive_miles": raw["trip_miles"].fillna(0) < quality["min_trip_miles"],
        "nonpositive_seconds": raw["trip_seconds"].fillna(0) < quality["min_trip_seconds"],
        "extreme_speed": speed.fillna(np.inf) > quality["max_speed_mph"],
    }
    drop_counts = {name: int(mask.sum()) for name, mask in rules.items()}
    invalid = pd.concat(rules, axis=1).any(axis=1)
    silver = raw.loc[~invalid].copy()
    silver["speed_mph"] = silver["trip_miles"] / (silver["trip_seconds"] / 3600)
    silver["fare_per_mile"] = silver["fare"] / silver["trip_miles"]
    silver["pool_flag"] = silver["shared_trip_match"].fillna(False)
    silver["time_bucket"] = silver["trip_start_timestamp"].dt.floor("15min")
    silver["trip_hour"] = silver["trip_start_timestamp"].dt.floor("h")
    silver["pickup_zone_key"] = silver["pickup_census_tract"].astype("Int64").astype("string")
    fallback = silver["pickup_community_area"].astype("Int64").astype("string")
    silver["pickup_zone_key"] = silver["pickup_zone_key"].fillna("CA-" + fallback)
    silver["dropoff_zone_key"] = silver["dropoff_census_tract"].astype("Int64").astype("string")
    fallback = silver["dropoff_community_area"].astype("Int64").astype("string")
    silver["dropoff_zone_key"] = silver["dropoff_zone_key"].fillna("CA-" + fallback)

    weather_path = paths.bronze / "weather.parquet"
    if weather_path.exists():
        weather = pd.read_parquet(weather_path)
        weather["timestamp"] = pd.to_datetime(weather["timestamp"]).dt.floor("h")
        silver = silver.merge(weather, how="left", left_on="trip_hour", right_on="timestamp")
        join_rate = float(silver["temperature_c"].notna().mean())
    else:
        for column in ("temperature_c", "rain_mm", "snow_mm"):
            silver[column] = np.nan
        join_rate = 0.0
    dq = {
        "input_rows": input_rows,
        "duplicate_trip_ids_removed": duplicate_count,
        "drop_counts": drop_counts,
        "silver_rows": len(silver),
        "weather_join_rate": join_rate,
        "checks": {
            "unique_trip_id": bool(silver["trip_id"].is_unique),
            "positive_miles": bool((silver["trip_miles"] > 0).all()),
            "positive_seconds": bool((silver["trip_seconds"] > 0).all()),
            "speed_within_threshold": bool((silver["speed_mph"] <= quality["max_speed_mph"]).all()),
            "weather_join_threshold": join_rate >= quality["min_weather_join_rate"],
        },
    }
    if not all(dq["checks"].values()):
        _write_manifest(paths, "data_quality_failed", dq)
        raise RuntimeError(f"Silver quality gate failed: {dq['checks']}")
    silver.to_parquet(paths.silver / "trips.parquet", index=False)
    _write_manifest(paths, "data_quality", dq)
    return _build_gold(silver, paths, assumptions, dq)


def _build_gold(
    silver: pd.DataFrame, paths: Paths, assumptions: dict[str, Any], dq: dict[str, Any]
) -> dict[str, Any]:
    deadhead = assumptions["deadhead"]
    factors = pd.read_csv(paths.reference / "emission_factors.csv")
    factor_map = factors.set_index("vehicle_type")["g_co2_per_mile"].to_dict()
    base_mix = assumptions["fleet_mix"]
    base_factor = sum(base_mix[name] * factor_map[name] for name in base_mix)

    weather_event = (
        silver["rain_mm"].fillna(0).gt(0) | silver["snow_mm"].fillna(0).gt(0)
    ).astype(float)
    density_source = silver.assign(weather_event=weather_event)
    density = density_source.groupby(
        ["pickup_community_area", "trip_hour"], dropna=False
    ).agg(trip_density=("trip_id", "size"), weather_event=("weather_event", "max")).reset_index()
    median_density = max(float(density["trip_density"].median()), 1.0)
    density["density_multiplier"] = np.clip(
        (median_density / density["trip_density"].clip(lower=1)) ** deadhead["density_elasticity"],
        0.65, 1.65,
    )
    density["density_multiplier"] *= 1 + (
        deadhead["weather_adjustment"] * density["weather_event"]
    )
    rng = np.random.default_rng(assumptions["random_seed"])
    draws = rng.triangular(
        deadhead["baseline_low"], deadhead["baseline_ratio"], deadhead["baseline_high"],
        size=deadhead["draws"],
    )
    density["deadhead_ratio_p05"] = density["density_multiplier"] * np.quantile(draws, 0.05)
    density["deadhead_ratio_p50"] = density["density_multiplier"] * np.quantile(draws, 0.50)
    density["deadhead_ratio_p95"] = density["density_multiplier"] * np.quantile(draws, 0.95)
    for column in ("deadhead_ratio_p05", "deadhead_ratio_p50", "deadhead_ratio_p95"):
        density[column] = density[column].clip(0.05, 0.80)
    trips = silver.merge(density, on=["pickup_community_area", "trip_hour"], how="left")
    for suffix in ("p05", "p50", "p95"):
        ratio = trips[f"deadhead_ratio_{suffix}"]
        trips[f"deadhead_miles_{suffix}"] = trips["trip_miles"] * ratio / (1 - ratio)
        trips[f"total_miles_{suffix}"] = trips["trip_miles"] + trips[f"deadhead_miles_{suffix}"]
        trips[f"co2_g_{suffix}"] = trips[f"total_miles_{suffix}"] * base_factor

    def classify(row: pd.Series) -> str:
        if row.get("airport_flag", 0) == 1:
            return "airport"
        if row["trip_miles"] < 2:
            return "short"
        if row["trip_start_timestamp"].hour < 5:
            return "late_night"
        return "other"

    zones = pd.read_csv(paths.reference / "zones.csv")
    trips = trips.merge(
        zones[["community_area", "name", "airport_flag", "downtown_flag"]],
        how="left", left_on="pickup_community_area", right_on="community_area",
    )
    trips["trip_type"] = trips.apply(classify, axis=1)

    features = trips[["trip_miles", "speed_mph", "fare_per_mile", "deadhead_ratio_p50"]].replace(
        [np.inf, -np.inf], np.nan
    ).fillna(0)
    cluster_count = min(4, len(features))
    if cluster_count >= 2:
        trips["segment_id"] = KMeans(
            n_clusters=cluster_count, random_state=assumptions["random_seed"], n_init=10
        ).fit_predict(StandardScaler().fit_transform(features))
    else:
        trips["segment_id"] = 0

    zone_hour = trips.groupby(
        ["pickup_community_area", "name", "trip_hour", "trip_type"], dropna=False
    ).agg(
        trip_count=("trip_id", "count"),
        passenger_miles=("trip_miles", "sum"),
        co2_g_p05=("co2_g_p05", "sum"),
        co2_g_p50=("co2_g_p50", "sum"),
        co2_g_p95=("co2_g_p95", "sum"),
        latitude=("pickup_centroid_latitude", "median"),
        longitude=("pickup_centroid_longitude", "median"),
    ).reset_index()
    od = trips.groupby(
        ["pickup_community_area", "dropoff_community_area"], dropna=False
    ).agg(
        trip_count=("trip_id", "count"), passenger_miles=("trip_miles", "sum"),
        observed_pool_rate=("pool_flag", "mean"), co2_g_p50=("co2_g_p50", "sum"),
    ).reset_index()
    segments = trips.groupby("segment_id").agg(
        trip_count=("trip_id", "count"), mean_miles=("trip_miles", "mean"),
        mean_speed_mph=("speed_mph", "mean"), mean_deadhead_ratio=("deadhead_ratio_p50", "mean"),
        co2_g_p50=("co2_g_p50", "sum"),
    ).reset_index()
    segments["emissions_share"] = segments["co2_g_p50"] / segments["co2_g_p50"].sum()

    pooling_config = assumptions["pooling"]
    pool_result = simulate_pooling(
        trips,
        max_wait_minutes=pooling_config["max_wait_minutes"],
        max_detour_ratio=pooling_config["max_detour_ratio"],
    )
    total_passenger_miles = max(float(trips["trip_miles"].sum()), 0.01)
    pooling_rows = []
    for adoption in pooling_config["adoption_levels"]:
        miles_saved = adoption_savings(
            pool_result, adoption, pooling_config["shared_miles_reduction"]
        )
        share_saved = miles_saved / total_passenger_miles
        pooling_rows.append(
            {
                "adoption": adoption,
                "miles_saved": miles_saved,
                "co2_kg_saved_p05": trips["co2_g_p05"].sum() * share_saved / 1000,
                "co2_kg_saved_p50": trips["co2_g_p50"].sum() * share_saved / 1000,
                "co2_kg_saved_p95": trips["co2_g_p95"].sum() * share_saved / 1000,
                "simulated_match_rate": pool_result["simulated_match_rate"],
                "observed_match_rate": pool_result["observed_match_rate"],
            }
        )
    pooling_scenarios = pd.DataFrame(pooling_rows)

    trips.to_parquet(paths.gold / "trips.parquet", index=False)
    zone_hour.to_parquet(paths.gold / "zone_hour.parquet", index=False)
    od.to_parquet(paths.gold / "od_matrix.parquet", index=False)
    segments.to_parquet(paths.gold / "segments.parquet", index=False)
    density.to_parquet(paths.gold / "deadhead_model.parquet", index=False)
    pooling_scenarios.to_parquet(paths.gold / "pooling_scenarios.parquet", index=False)
    con = duckdb.connect(str(paths.database))
    try:
        for name in (
            "trips", "zone_hour", "od_matrix", "segments", "deadhead_model",
            "pooling_scenarios",
        ):
            parquet = str((paths.gold / f"{name}.parquet").resolve()).replace("\\", "/")
            con.execute(f"CREATE OR REPLACE VIEW gold_{name} AS SELECT * FROM read_parquet('{parquet}')")
    finally:
        con.close()
    manifest = {
        "assumption_set_id": assumptions["assumption_set_id"],
        "random_seed": assumptions["random_seed"],
        "rows": len(trips),
        "base_emission_factor_g_per_mile": base_factor,
        "quality": dq,
        "gold_tables": [
            "trips", "zone_hour", "od_matrix", "segments", "deadhead_model",
            "pooling_scenarios",
        ],
    }
    _write_manifest(paths, "gold_build", manifest)
    return manifest


def clean_outputs(paths: Paths | None = None) -> None:
    paths = paths or Paths()
    for target in (paths.bronze, paths.silver, paths.gold, paths.manifests):
        if target.exists():
            shutil.rmtree(target)
    paths.database.unlink(missing_ok=True)
