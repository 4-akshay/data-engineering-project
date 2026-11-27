from fastapi.testclient import TestClient

from rideshare_emissions.api import app, root


def test_root_redirects_to_docs():
    response = root()
    assert response.status_code == 307
    assert response.headers["location"] == "/docs"


def test_openapi_exposes_scenario_routes():
    paths = app.openapi()["paths"]
    assert "/v1/scenarios/emissions" in paths
    assert "/v1/scenarios/zones" in paths
    assert "/v1/nama-yatri/summary" in paths
    assert "/v1/nama-yatri/areas" in paths


def test_nama_yatri_routes_return_area_analytics(monkeypatch):
    monkeypatch.setattr(
        "rideshare_emissions.api.read_nama_yatri_summary",
        lambda: {"area_count": 1, "total_bookings_generated": 20},
    )
    monkeypatch.setattr(
        "rideshare_emissions.api.read_nama_yatri_areas",
        lambda limit=None: [{"ac_code": "150", "ac_name": "Yelahanka"}][:limit],
    )
    client = TestClient(app)

    summary = client.get("/v1/nama-yatri/summary")
    areas = client.get("/v1/nama-yatri/areas?limit=1")

    assert summary.json()["total_bookings_generated"] == 20
    assert areas.json() == {
        "count": 1,
        "areas": [{"ac_code": "150", "ac_name": "Yelahanka"}],
    }
