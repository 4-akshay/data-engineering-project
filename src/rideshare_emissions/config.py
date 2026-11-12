from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Paths:
    root: Path = ROOT

    @property
    def data(self) -> Path:
        return self.root / "data"

    @property
    def bronze(self) -> Path:
        return self.data / "bronze"

    @property
    def silver(self) -> Path:
        return self.data / "silver"

    @property
    def gold(self) -> Path:
        return self.data / "gold"

    @property
    def reference(self) -> Path:
        return self.data / "reference"

    @property
    def manifests(self) -> Path:
        return self.data / "manifests"

    @property
    def database(self) -> Path:
        return self.data / "rideshare.duckdb"


def load_assumptions(path: Path | None = None) -> dict[str, Any]:
    config_path = path or ROOT / "config" / "assumptions.json"
    with config_path.open(encoding="utf-8") as handle:
        return json.load(handle)


def ensure_directories(paths: Paths) -> None:
    for path in (paths.bronze, paths.silver, paths.gold, paths.manifests):
        path.mkdir(parents=True, exist_ok=True)
