from rideshare_emissions.api import app, root


def test_root_redirects_to_docs():
    response = root()
    assert response.status_code == 307
    assert response.headers["location"] == "/docs"


def test_openapi_exposes_scenario_routes():
    paths = app.openapi()["paths"]
    assert "/v1/scenarios/emissions" in paths
    assert "/v1/scenarios/zones" in paths
