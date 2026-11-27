from __future__ import annotations

import json

import pandas as pd
import plotly.express as px
import streamlit as st

from rideshare_emissions.scenario import ScenarioEngine

st.set_page_config(page_title="Chicago Ride-Hail Emissions", page_icon="🌱", layout="wide")
st.title("Chicago ride-hail emissions")
st.caption("Scenario projections include uncertainty from the unobserved deadhead-mile assumption.")

try:
    engine = ScenarioEngine()
except FileNotFoundError as exc:
    st.error(str(exc))
    st.code("rideshare run --source data-october.csv")
    st.stop()

with st.sidebar:
    st.header("Scenario")
    ev_share = st.slider("Electric fleet share", 0, 100, 5, format="%d%%") / 100
    pooling = st.slider("Pooling adoption", 0, 100, 0, format="%d%%") / 100
    st.caption(f"Assumption set: `{engine.assumptions['assumption_set_id']}`")

scenario = engine.calculate(ev_share, pooling)
results = scenario["results"]
left, middle, right = st.columns(3)
left.metric("Projected CO₂", f"{results['projected_co2_kg_p50']:,.0f} kg")
middle.metric("CO₂ savings", f"{results['savings_co2_kg_p50']:,.0f} kg")
right.metric("Feasible simulated pool rate", f"{scenario['pooling']['simulated_match_rate']:.1%}")
st.caption(
    "Projected interval: "
    f"{results['projected_co2_kg_p05']:,.0f}–{results['projected_co2_kg_p95']:,.0f} kg CO₂"
)

zones = pd.DataFrame(engine.by_zone(ev_share, pooling)).dropna(subset=["latitude", "longitude"])
st.subheader("Emissions by pickup community area")
if not zones.empty:
    boundary_path = engine.paths.reference / "community_areas.geojson"
    if boundary_path.exists():
        boundaries = json.loads(boundary_path.read_text(encoding="utf-8"))
        zones["area_id"] = zones["pickup_community_area"].astype("Int64").astype("string")
        figure = px.choropleth_map(
            zones,
            geojson=boundaries,
            locations="area_id",
            featureidkey="properties.area_num_1",
            color="co2_kg_p50",
            hover_name="name",
            hover_data={"trips": True, "co2_kg_p05": ":.1f", "co2_kg_p95": ":.1f"},
            color_continuous_scale="YlOrRd",
            zoom=8.8,
            center={"lat": 41.84, "lon": -87.68},
            height=560,
            labels={"co2_kg_p50": "CO₂ kg (median)"},
        )
    else:
        figure = px.scatter_map(
            zones,
            lat="latitude",
            lon="longitude",
            size="co2_kg_p50",
            color="co2_kg_p50",
            hover_name="name",
            hover_data={"trips": True, "co2_kg_p05": ":.1f", "co2_kg_p95": ":.1f"},
            color_continuous_scale="YlOrRd",
            size_max=35,
            zoom=9,
            height=560,
            labels={"co2_kg_p50": "CO₂ kg (median)"},
        )
    figure.update_layout(map_style="carto-positron", margin={"l": 0, "r": 0, "t": 0, "b": 0})
    st.plotly_chart(figure, width="stretch")

with st.expander("Assumptions and limitations", expanded=True):
    st.write(engine.assumptions["deadhead"]["citation"])
    for limitation in scenario["limitations"]:
        st.markdown(f"- {limitation}")

