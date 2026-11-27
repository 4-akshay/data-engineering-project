from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from .config import Paths
from .nama_yatri import build_nama_yatri_lakehouse, run_nama_yatri_pipeline
from .pipeline import (
    build_lakehouse,
    ingest_local_csv,
    ingest_socrata_range,
    ingest_weather_csv,
    ingest_zone_data,
)
from .scenario import ScenarioEngine
from .tracking import log_run


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(prog="rideshare")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run = subparsers.add_parser("run", help="Ingest a local CSV and build silver/gold")
    run.add_argument("--source", type=Path, required=True)
    run.add_argument("--weather", type=Path)
    run.add_argument("--config", type=Path)

    nama_yatri = subparsers.add_parser(
        "nama-yatri", help="Ingest and build analytics from a Namma Yatri aggregate CSV"
    )
    nama_yatri.add_argument("--source", type=Path, required=True)

    subparsers.add_parser("nama-yatri-build", help="Rebuild Namma Yatri analytics from Bronze")

    ingest = subparsers.add_parser("ingest", help="Ingest an inclusive date range from Socrata")
    ingest.add_argument("--dataset-id", default="6dvr-xwnh")
    ingest.add_argument("--start-date", required=True, help="First date to include (YYYY-MM-DD)")
    ingest.add_argument("--end-date", required=True, help="Last date to include (YYYY-MM-DD)")

    build = subparsers.add_parser("build", help="Build silver/gold from bronze")
    build.add_argument("--config", type=Path)

    zones = subparsers.add_parser("zones", help="Ingest zone boundaries and demographics")
    zones.add_argument(
        "--boundaries",
        default="https://data.cityofchicago.org/resource/igwz-8jzy.geojson?$limit=100",
    )
    zones.add_argument("--demographics", type=Path)

    scenario = subparsers.add_parser("scenario", help="Evaluate a scenario")
    scenario.add_argument("--ev-share", type=float, default=0.05)
    scenario.add_argument("--pooling-adoption", type=float, default=0.0)

    args = parser.parse_args()
    paths = Paths()
    if args.command == "run":
        rows = ingest_local_csv(args.source, paths)
        if args.weather:
            ingest_weather_csv(args.weather, paths)
        result = build_lakehouse(paths, args.config)
        print(json.dumps({"ingested_rows": rows, **result}, indent=2, default=str))
    elif args.command == "nama-yatri":
        print(json.dumps(run_nama_yatri_pipeline(args.source, paths), indent=2, default=str))
    elif args.command == "nama-yatri-build":
        print(json.dumps(build_nama_yatri_lakehouse(paths), indent=2, default=str))
    elif args.command == "ingest":
        rows = ingest_socrata_range(args.dataset_id, args.start_date, args.end_date, paths)
        print(
            json.dumps(
                {
                    "ingested_rows": rows,
                    "start_date": args.start_date,
                    "end_date": args.end_date,
                },
                indent=2,
            )
        )
    elif args.command == "build":
        print(json.dumps(build_lakehouse(paths, args.config), indent=2, default=str))
    elif args.command == "zones":
        count = ingest_zone_data(args.boundaries, args.demographics, paths)
        print(json.dumps({"boundary_features": count}, indent=2))
    elif args.command == "scenario":
        engine = ScenarioEngine(paths)
        result = engine.calculate(args.ev_share, args.pooling_adoption)
        metrics = {
            key: value for key, value in result["results"].items() if isinstance(value, float)
        }
        result["run_id"] = log_run(
            {"assumption_set_id": result["assumption_set_id"], **result["scenario"]}, metrics, paths
        )
        print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()

