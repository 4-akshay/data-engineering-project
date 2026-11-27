from __future__ import annotations

from typing import Annotated

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse, RedirectResponse

from .config import load_assumptions
from .nama_yatri import read_nama_yatri_areas, read_nama_yatri_summary
from .scenario import get_engine

app = FastAPI(
    title="Ride-Hail Analytics API",
    version="0.1.0",
    description="Chicago ride-hail scenarios and Namma Yatri area-level trip analytics.",
)


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.exception_handler(FileNotFoundError)
async def missing_data_handler(_, exc: FileNotFoundError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(exc)})


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "assumption_set_id": load_assumptions()["assumption_set_id"]}


@app.get("/v1/scenarios/emissions")
def emissions_scenario(
    ev_share: Annotated[float, Query(ge=0, le=1)] = 0.05,
    pooling_adoption: Annotated[float, Query(ge=0, le=1)] = 0.0,
) -> dict:
    return get_engine().calculate(ev_share, pooling_adoption)


@app.get("/v1/scenarios/zones")
def zone_scenario(
    ev_share: Annotated[float, Query(ge=0, le=1)] = 0.05,
    pooling_adoption: Annotated[float, Query(ge=0, le=1)] = 0.0,
) -> dict:
    engine = get_engine()
    return {
        "assumption_set_id": engine.assumptions["assumption_set_id"],
        "zones": engine.by_zone(ev_share, pooling_adoption),
        "limitations": engine.assumptions["limitations"],
    }


@app.get("/v1/nama-yatri/summary")
def nama_yatri_summary() -> dict:
    return read_nama_yatri_summary()


@app.get("/v1/nama-yatri/areas")
def nama_yatri_areas(
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict:
    areas = read_nama_yatri_areas(limit=limit)
    return {"count": len(areas), "areas": areas}

