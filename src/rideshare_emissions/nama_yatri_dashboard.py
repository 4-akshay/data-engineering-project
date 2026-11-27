from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from rideshare_emissions.nama_yatri import read_nama_yatri_areas, read_nama_yatri_summary

st.set_page_config(page_title="Namma Yatri Trip Analytics", layout="wide")
st.title("Namma Yatri area-level trip analytics")
st.caption(
    "This CSV is an area-level snapshot without a reporting date. Distance is treated as "
    "kilometers, as confirmed for this dataset; fare units are shown as supplied."
)
st.markdown(
    "Estimated tailpipe CO2 uses **121.3 g CO2/km**, the ICCT India passenger-car fleet "
    "average for FY 2020-21, as a proxy. The source has no vehicle or fuel breakdown, so this "
    "is not a measured Namma Yatri fleet factor; estimates exclude deadhead and upstream "
    "fuel-cycle emissions. [ICCT source](https://theicct.org/wp-content/uploads/2021/12/"
    "India-PV-FC-workingpaper-FINAL.pdf)"
)

try:
    summary = read_nama_yatri_summary()
    areas = pd.DataFrame(read_nama_yatri_areas())
except FileNotFoundError as exc:
    st.error(str(exc))
    st.code("rideshare nama-yatri --source nama_yatri_data.csv")
    st.stop()

first, second, third, fourth, fifth = st.columns(5)
first.metric("Areas", f"{summary['area_count']:,}")
second.metric("Bookings generated", f"{summary['total_bookings_generated']:,.0f}")
third.metric("Completed trips", f"{summary['total_completed_trips']:,.0f}")
fourth.metric("Driver earnings (source units)", f"{summary['total_driver_earning']:,.0f}")
fifth.metric(
    "Estimated tailpipe CO2",
    f"{summary['total_estimated_tailpipe_co2_kg']:,.0f} kg",
)

funnel_columns = [
    ("search_for_estimates", "Searches"),
    ("search_which_got_estimates", "Estimates received"),
    ("search_for_quotes", "Quote searches"),
    ("search_which_got_quotes", "Quotes received"),
    ("bookings_generated", "Bookings"),
    ("completed_trips", "Completed"),
]
funnel = pd.DataFrame(
    [
        {"stage": label, "count": summary[f"total_{column}"]}
        for column, label in funnel_columns
    ]
)
st.subheader("Reported request-to-trip stages")
st.plotly_chart(
    px.bar(funnel, x="stage", y="count", labels={"stage": "Stage", "count": "Count"}),
    width="stretch",
)

st.subheader("Top areas by completed trips")
top_areas = areas.nlargest(10, "completed_trips").sort_values("completed_trips")
st.plotly_chart(
    px.bar(
        top_areas,
        x="completed_trips",
        y="ac_name",
        orientation="h",
        labels={"ac_name": "Area", "completed_trips": "Completed trips"},
    ),
    width="stretch",
)

st.subheader("Estimated tailpipe CO2 by area")
top_emissions = areas.nlargest(10, "estimated_tailpipe_co2_kg").sort_values(
    "estimated_tailpipe_co2_kg"
)
st.plotly_chart(
    px.bar(
        top_emissions,
        x="estimated_tailpipe_co2_kg",
        y="ac_name",
        orientation="h",
        labels={"ac_name": "Area", "estimated_tailpipe_co2_kg": "Estimated CO2 (kg)"},
    ),
    width="stretch",
)

st.subheader("Area metrics")
st.dataframe(areas, hide_index=True, width="stretch")
