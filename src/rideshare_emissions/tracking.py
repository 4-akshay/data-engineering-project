from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from .config import Paths


def log_run(parameters: dict[str, Any], metrics: dict[str, float], paths: Paths | None = None) -> str:
    """Log to MLflow when installed, with a versioned local manifest as a reliable fallback."""
    paths = paths or Paths()
    try:
        import mlflow

        mlflow.set_experiment("rideshare-emissions")
        with mlflow.start_run() as run:
            mlflow.log_params(parameters)
            mlflow.log_metrics(metrics)
            return run.info.run_id
    except ImportError:
        paths.manifests.mkdir(parents=True, exist_ok=True)
        run_id = datetime.now(UTC).strftime("local-%Y%m%dT%H%M%S%fZ")
        path = paths.manifests / f"experiment-{run_id}.json"
        path.write_text(
            json.dumps({"run_id": run_id, "parameters": parameters, "metrics": metrics}, indent=2),
            encoding="utf-8",
        )
        return run_id

