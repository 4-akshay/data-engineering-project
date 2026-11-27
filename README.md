# Ride-Hail Data Pipelines and Analytics

Local analytics pipelines for the supplied Chicago ride-hail extract and Namma Yatri's
area-level trip aggregates. Chicago's pipeline builds partitioned Bronze, quality-gated Silver,
and analytical Gold Parquet data, models deadhead uncertainty, and serves scenarios through
FastAPI and Streamlit. Namma Yatri's separate pipeline validates area-level measures, builds
funnel and area summaries, and serves them through DuckDB, FastAPI, and a dedicated dashboard.

## Quick start

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
rideshare run --source data-october.csv
uvicorn rideshare_emissions.api:app --reload
```

In another terminal:

```powershell
.venv\Scripts\Activate.ps1
streamlit run src/rideshare_emissions/dashboard.py
```

API documentation is available at `http://localhost:8000/docs`; the dashboard is at
`http://localhost:8501`.

The Namma Yatri dashboard can be run separately with
`streamlit run src/rideshare_emissions/nama_yatri_dashboard.py`.

## Commands

```powershell
# End-to-end local build
rideshare run --source data-october.csv

# Optionally add observed hourly weather before the build
rideshare run --source data-october.csv --weather data/weather.csv

# Date-bounded Chicago Socrata ingestion ($where filter plus pagination)
rideshare ingest --dataset-id 6dvr-xwnh --start-date 2026-10-01 --end-date 2026-10-02
rideshare zones
rideshare build

# Namma Yatri area-level snapshot pipeline
rideshare nama-yatri --source nama_yatri_data.csv
rideshare nama-yatri-build

# Traceable scenario output; MLflow is used if installed
rideshare scenario --ev-share 0.50 --pooling-adoption 0.25

# Validation
pytest -q
ruff check src tests
```

Weather CSVs must contain `timestamp`, `temperature_c`, `rain_mm`, and `snow_mm`. Promotion
to gold stops if any configured silver quality check fails. Rule-level row-drop counts and
source hashes are written to `data/manifests/`.

## Outputs

| Layer | Artifacts |
|---|---|
| Bronze | Immutable trip Parquet partitions under `year=YYYY/month=MM`; optional hourly weather |
| Silver | Deduplicated canonical trips, speed/fare/pooling fields, weather join, tract-to-area fallback |
| Gold | Trip emissions intervals, zone-hour aggregates, OD matrix, deadhead model, profile segments |
| Serving | `/v1/scenarios/emissions`, `/v1/scenarios/zones`, interactive community-area map |

The DuckDB database exposes `gold_trips`, `gold_zone_hour`, `gold_od_matrix`, `gold_segments`,
`gold_deadhead_model`, and `gold_pooling_scenarios` views over the Parquet outputs.

Namma Yatri is stored separately under `data/nama_yatri/`: the source snapshot is kept in
Bronze, normalized and validated area rows in Silver, and area metrics plus an overall summary
in Gold. Its local DuckDB database is `data/nama_yatri/nama_yatri.duckdb`, with
`gold_nama_yatri_areas` and `gold_nama_yatri_summary` views. FastAPI exposes
`/v1/nama-yatri/areas` and `/v1/nama-yatri/summary`.

This source is an area-level snapshot, not individual trip records, and has no reporting date.
The pipeline keeps its area identifiers and source metrics, validates the supplied funnel ratios
against their count columns, and adds count-weighted overall ratios. It treats `total_distance`
as kilometers, as confirmed for this dataset, and calculates estimated tailpipe CO2 by area and
overall as `total_distance_km * 121.3 g CO2/km / 1,000`. The factor is the
[ICCT India passenger-car fleet average for FY 2020-21](https://theicct.org/wp-content/uploads/2021/12/India-PV-FC-workingpaper-FINAL.pdf),
used as a proxy because this source has no vehicle-type or fuel breakdown. It is not a measured
Namma Yatri fleet factor, and the estimate excludes deadhead distance and upstream fuel-cycle
emissions. Fare units remain as supplied.

## Using Gold data in Power BI

The Chicago pipeline commands above build the Gold Parquet files under `data/gold/`. To load
them into Power BI Desktop:

1. Build or refresh the outputs from the project root:

   ```powershell
   rideshare run --source data-october.csv
   ```

2. In Power BI Desktop, select **Home > Get data > More > File > Parquet** and choose the
   relevant `.parquet` files from `data/gold/`. Import each Gold table separately, then create
   relationships and report visuals in Power BI.
3. After rebuilding the pipeline, select **Refresh** in Power BI Desktop to reload the files.

The local DuckDB views are not required for this workflow; Parquet is the direct interchange
format. A report published to Power BI Service needs an on-premises data gateway to refresh
from local files, or the Parquet outputs must be moved to cloud storage accessible to Power BI.
Power BI does not execute the Streamlit Python scenario engine; matching its EV-share and
pooling controls requires implementing the calculations in Power BI or importing precomputed
scenario outputs.

## Assumptions and traceability

All adjustable values are versioned in `config/assumptions.json`, and every response includes
`assumption_set_id`. The default 40% deadhead calibration is based on the conservative 40.8%
estimate from Henao and Marshall's Denver study. That study used one driver and does not
validate transfer to Chicago, so the model samples a 30–50% triangular range and reports
5th/50th/95th percentile intervals. See the [primary USDOT report](https://rosap.ntl.bts.gov/view/dot/42496).

The gasoline default of 400 g CO₂/mile follows the
[EPA typical passenger vehicle estimate](https://www.epa.gov/greenvehicles/greenhouse-gas-emissions-typical-passenger-vehicle).
Hybrid and EV values are explicit configurable proxies because the PRD does not specify a
vehicle mix, model-year distribution, charging grid region, or eGRID subregion. They must be
replaced before policy use.

The supplied extract spans January 2025 through May 2026, despite its filename and mostly
January 2025 content. No observed weather or demographic file was supplied. The pipeline
supports both inputs, but its default quality threshold allows a missing weather join; the
dashboard maps observed zone centroids. `rideshare zones` retrieves official City of Chicago
community-area GeoJSON for downstream spatial analysis. Demographic enrichment is accepted as
a CSV keyed by `community_area`; it is not invented when no authoritative crosswalk is supplied.

Pooling is a deterministic, windowed greedy match on identical OD areas, maximum wait, and
trip-distance similarity. Coarse timestamps and zones prevent route-level detour validation.
Scenario savings scale only the feasible matched mileage and remain projections, not causal
estimates.

## Architecture

```text
CSV / Socrata / weather / reference tables
                 │
                 ▼
      partitioned bronze Parquet
                 │ canonical schema + quality gate
                 ▼
           silver trips Parquet
                 │ DuckDB-oriented gold build
                 ▼
  trips ─ zone/hour ─ OD ─ segments ─ deadhead
                 │
          ┌──────┴──────┐
          ▼             ▼
       FastAPI       Streamlit
```

Airflow can load `airflow/dags/rideshare_emissions_dag.py`. Install the optional MLOps extra
with `pip install -e ".[mlops]"` to write experiment parameters and metrics to MLflow;
otherwise the same run data is persisted as a local versioned manifest.

