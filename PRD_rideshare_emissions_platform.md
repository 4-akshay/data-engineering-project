# PRD: Ride-Hail Emissions Lakehouse and Scenario Platform

**Status:** Draft v0.1
**Basis:** Four-layer architecture outline (Sources, Lakehouse, Models, Serving/MLOps)

---

## 1. Overview

A data platform that ingests public ride-hail trip data, estimates vehicle emissions per trip (including empty "deadhead" miles that the data does not record), and exposes the results through a dashboard and API. Users can run what-if scenarios on fleet electrification and ride pooling.

**Inference (not stated in the outline):** the field names (`trip_id`, `shared_trip_match`, community areas, `$where` filters, 15-minute timestamps) match the City of Chicago Transportation Network Providers trips dataset on the Socrata platform. This PRD assumes that source. Confirm before build.

## 2. Problem Statement

Trip data records only occupied (passenger) miles. Emissions depend on total miles, including deadhead miles driven without a passenger. Deadhead is unobserved, so any emissions estimate rests on an assumption. The platform must make that assumption explicit, bounded, and adjustable rather than hidden.

## 3. Goals and Non-Goals

### Goals
- G1. Build a reproducible, partitioned bronze/silver/gold pipeline over trip, weather, emission-factor, and zone data.
- G2. Estimate per-trip and aggregate CO₂ with deadhead modeled as a function of zone-hour demand density.
- G3. Report all emissions results as intervals, not point estimates.
- G4. Identify where emissions concentrate (short trips, airport runs, late-night low-density hours).
- G5. Simulate pooling potential under detour/wait constraints and compare to observed `shared_trip_match` rates.
- G6. Serve scenarios through an interactive map dashboard and a REST API.

### Non-Goals
- Real-time or streaming ingestion.
- Vehicle-level telemetry or driver-level analysis (the source data does not support it).
- Lifecycle (manufacturing, battery) emissions; scope is tailpipe plus grid electricity only.
- Causal claims about policy effects. Outputs are scenario projections.

## 4. Users

| User | Need |
|---|---|
| Transport/climate analyst | Zone- and hour-level emissions with uncertainty |
| Policy reviewer | Scenario savings for electrification and pooling |
| Data scientist/maintainer | Reproducible pipeline, versioned assumptions |

## 5. Key Assumptions and Items to Verify

| ID | Statement | Type | Action |
|---|---|---|---|
| A1 | Roughly 40% of ride-hail vehicle miles are deadhead | **Assumption, unverified** | Locate published studies, cite, and record the exact figure and scope (city, year) before use |
| A2 | Lower zone-hour trip density implies more cruising; higher density implies shorter pickups | Hypothesis | Encode as a monotonic constraint; test for consistency with any available validation data |
| A3 | EPA g CO₂/mile factors are representative for gasoline, hybrid, and EV (grid-based) | Assumption | Document the source year and the grid region used for EV |
| A4 | A post-2023 schema change exists in the trip data | From outline | Inspect actual schema versions; document differences |
| A5 | 15-minute timestamps and zone/tract fields are coarse enough to limit matching precision | Inference | Quantify the effect on pooling results as a limitation |

## 6. Functional Requirements

### Layer 1: Sources

| ID | Requirement |
|---|---|
| FR-1.1 | Pull trip data month by month using `$where` date filters; write partitioned Parquet. |
| FR-1.2 | Handle the schema change at ingestion so downstream layers see one canonical schema. |
| FR-1.3 | Ingest hourly weather (temperature, rain, snow), keyed to time and location. |
| FR-1.4 | Store EPA emission factors (g CO₂/mile) for gasoline, hybrid, and EV (grid-based) as a versioned reference table. |
| FR-1.5 | Ingest zone data: community area boundaries, census demographics, airport and downtown flags. |

### Layer 2: Lakehouse

| ID | Requirement |
|---|---|
| FR-2.1 | **Bronze:** retain raw data unchanged, partitioned by year and month. |
| FR-2.2 | **Silver:** deduplicate on `trip_id`. |
| FR-2.3 | **Silver:** remove impossible rows (0 miles, 0 seconds, extreme speeds); thresholds configurable and logged. |
| FR-2.4 | **Silver:** where census tract is null, fall back to community area. |
| FR-2.5 | **Silver:** data-quality tests via Great Expectations or dbt; failures block promotion to gold. |
| FR-2.6 | **Gold:** zone × hour aggregates. |
| FR-2.7 | **Gold:** origin-destination (OD) matrix. |
| FR-2.8 | **Gold:** trip-level table with derived fields (speed, fare per mile, pool flag, time bucket). |
| FR-2.9 | Airflow orchestrates runs; DuckDB is the default processing engine. Spark is optional, only if a scale demonstration is wanted. |

### Layer 3: Models

**3a. Deadhead model**

| ID | Requirement |
|---|---|
| FR-3.1 | Use the cited baseline deadhead ratio (A1) as the calibration anchor. |
| FR-3.2 | Model how the ratio varies with zone-hour features (e.g., trip density, weather, time bucket). Candidate approaches: gradient-boosted model with monotonic constraints, or Bayesian hierarchical model. |
| FR-3.3 | Run Monte Carlo sensitivity analysis over a plausible range of baseline ratios. |
| FR-3.4 | Report outputs as intervals (e.g., percentile bounds), never as bare point estimates. |

**3b. Emissions engine**

| ID | Requirement |
|---|---|
| FR-3.5 | Per trip: passenger miles from data, deadhead miles from the model; total miles × emission factor × fleet-mix scenario. |
| FR-3.6 | Aggregate by zone, hour, and trip type. |
| FR-3.7 | Cluster trip profiles (k-means or GMM) to identify high-emission segments; report segment definitions and share of total emissions. |

**3c. Pooling simulator**

| ID | Requirement |
|---|---|
| FR-3.8 | Using 15-minute timestamps and OD pairs, run a greedy or windowed matching algorithm under configurable detour and wait limits. |
| FR-3.9 | Compare simulated pooling with actual `shared_trip_match` rates. |
| FR-3.10 | Report miles and CO₂ saved at multiple adoption levels, with intervals. |

### Layer 4: Serving and MLOps

| ID | Requirement |
|---|---|
| FR-4.1 | Streamlit dashboard: map of emissions by community area. |
| FR-4.2 | Dashboard sliders for fleet electrification share and pooling adoption; results update with intervals shown. |
| FR-4.3 | FastAPI scenario endpoints: accept scenario parameters, return projected savings with intervals. |
| FR-4.4 | MLflow tracks experiments and versions assumption sets (baseline ratio, emission factors, matching limits). Every reported result must be traceable to an assumption-set version. |

## 7. Non-Functional Requirements

- **Reproducibility:** a full rerun from bronze yields identical gold outputs given the same assumption-set version and random seeds.
- **Transparency:** assumptions and limitations are visible in the dashboard and API responses.
- **Performance:** DuckDB-based gold builds should complete on a single machine; target runtimes to be set after the first full-volume run.
- **Data quality:** silver promotion gated by passing tests; row-drop counts reported per rule.
- **Licensing/compliance:** respect the data portal's terms and rate limits.

## 8. Success Metrics

| Metric | Target |
|---|---|
| Pipeline reproducibility | Full rerun matches prior outputs |
| Silver quality tests | 100% pass before gold promotion |
| Deadhead model | Monotonic relationship holds; sensitivity intervals reported for all headline numbers |
| Emission concentration | Top segments quantified with their share of total emissions |
| Pooling simulation | Savings reported at ≥3 adoption levels, compared against observed pooling rates |
| API/dashboard | Scenario results returned with intervals and assumption-set ID |

Numeric performance targets are intentionally left open until baseline measurements exist.

## 9. Risks and Limitations

| Risk | Impact | Mitigation |
|---|---|---|
| Deadhead is unobserved; baseline (A1) may not transfer to this city/period | All emissions totals shift | Cite sources, run Monte Carlo, present intervals |
| Model cannot be validated against ground-truth deadhead | Overconfidence in model shape | State this limitation; avoid point estimates; test sensitivity of conclusions to the baseline |
| Coarse time (15-min) and location (zone/tract) fields | Pooling simulator may over- or understate feasible matches | Document as a limitation; test sensitivity to window size |
| Schema change handling errors | Silent data inconsistency | Schema tests in silver; compare pre/post-change distributions |
| Emission factors are averages | Mix and speed effects not captured | Document; optionally adjust for speed using weather/speed features if justified |
| Weather join mismatch (time/location) | Noisy features | Validate join coverage in data-quality tests |

## 10. Delivery Phases

1. **Ingest and bronze:** monthly pulls, partitioned Parquet, schema-change handling.
2. **Silver and gold:** cleaning rules, quality tests, aggregates, OD matrix, trip table.
3. **Deadhead and emissions:** baseline citation, model, Monte Carlo, emissions aggregation, clustering.
4. **Pooling simulator:** matching algorithm, comparison to observed rates, adoption scenarios.
5. **Serving and MLOps:** MLflow tracking, FastAPI, Streamlit dashboard, documentation.

## 11. Open Questions

1. What is the verified deadhead figure, and which study, city, and year does it come from?
2. What exact date range of trips is in scope?
3. Which EPA datasets and which grid region define the EV factor?
4. What are the pooling constraints (maximum detour, maximum wait) to simulate?
5. Is Spark in scope, or is DuckDB-only acceptable?
6. Will any independent data exist to validate the deadhead model?
