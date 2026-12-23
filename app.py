"""Tableau-style Real-Time Geospatial Supply Chain & Data Quality Dashboard."""

from __future__ import annotations

import json
import pandas as pd
import plotly.express as px
import streamlit as st

from src.pipeline import (
    CORRIDOR_KPIS_PATH,
    DB_PATH,
    QUALITY_REPORT_PATH,
    run_geospatial_pipeline,
)
from src.warehouse import query_all_events, query_latest_shipments

st.set_page_config(
    page_title="Geospatial Supply Chain Streaming Ops",
    page_icon="🛰️",
    layout="wide",
)


@st.cache_resource
def bootstrap_stream() -> None:
    if not DB_PATH.exists() or not QUALITY_REPORT_PATH.exists() or not CORRIDOR_KPIS_PATH.exists():
        run_geospatial_pipeline(force_regenerate=False)


bootstrap_stream()

st.title("Real-Time Geospatial Supply Chain & Data Quality Platform")
st.caption(
    "Kafka GPS Telemetry Stream · Great Expectations Quality Gate · "
    "PySpark GIS Anomaly Detection · Redshift/BigQuery SQL Marts"
)

latest_df = query_latest_shipments(DB_PATH)
all_events_df = query_all_events(DB_PATH)
corridor_df = pd.DataFrame(json.loads(CORRIDOR_KPIS_PATH.read_text(encoding="utf-8")))
quality_report = json.loads(QUALITY_REPORT_PATH.read_text(encoding="utf-8"))

# Top KPI Strip
total_shipments = len(latest_df)
total_events = len(all_events_df)
active_alerts = int((latest_df["is_anomaly"] == 1).sum())
avg_sla = float(corridor_df["sla_compliance_pct"].mean()) if not corridor_df.empty else 0.0

k1, k2, k3, k4 = st.columns(4)
k1.metric("Active Fleet Shipments", f"{total_shipments}")
k2.metric("Kafka Events Processed", f"{total_events:,}")
k3.metric("Active GIS Anomaly Alerts", f"{active_alerts}")
k4.metric("Avg Corridor SLA Compliance", f"{avg_sla:.1f}%")

tab1, tab2, tab3 = st.tabs(
    [
        "Live US GIS Fleet Map",
        "Corridor SLA & Anomaly Analytics",
        "Kafka Stream & Great Expectations Audit",
    ]
)

with tab1:
    regions = ["All"] + sorted(latest_df["region"].unique().tolist())
    selected_region = st.selectbox("Filter by US Region", regions, index=0)
    filtered_latest = latest_df if selected_region == "All" else latest_df[latest_df["region"] == selected_region]

    fig_map = px.scatter_geo(
        filtered_latest,
        lat="latitude",
        lon="longitude",
        color="anomaly_type",
        size="eta_delay_min",
        size_max=22,
        hover_name="shipment_id",
        hover_data={
            "vehicle_id": True,
            "corridor_id": True,
            "origin_city": True,
            "dest_city": True,
            "cargo_type": True,
            "speed_mph": True,
            "cargo_temp_f": True,
            "geofence_deviation_miles": True,
            "eta_delay_min": True,
        },
        scope="usa",
        title="Live US Freight Telemetry & Geospatial Anomaly Map",
        color_discrete_map={
            "ON_TIME": "#00b894",
            "SEVERE_DELAY": "#fdcb6e",
            "GEOFENCE_DEVIATION": "#e17055",
            "COLD_CHAIN_EXCURSION": "#d63031",
        },
    )
    fig_map.update_layout(height=480, margin=dict(l=0, r=0, t=40, b=0))
    st.plotly_chart(fig_map, use_container_width=True)

    st.subheader("Latest Shipment Telemetry State")
    st.dataframe(
        filtered_latest[
            [
                "shipment_id",
                "vehicle_id",
                "corridor_id",
                "region",
                "cargo_type",
                "speed_mph",
                "cargo_temp_f",
                "eta_delay_min",
                "geofence_deviation_miles",
                "anomaly_type",
                "severity",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )

with tab2:
    c_left, c_right = st.columns(2)
    with c_left:
        fig_sla = px.bar(
            corridor_df,
            x="sla_compliance_pct",
            y="corridor_id",
            orientation="h",
            color="sla_compliance_pct",
            color_continuous_scale="RdYlGn",
            title="Corridor SLA Compliance (%)",
            hover_data=["origin_city", "dest_city", "cargo_type"],
        )
        fig_sla.update_layout(height=360, showlegend=False)
        st.plotly_chart(fig_sla, use_container_width=True)

    with c_right:
        anom_counts = (
            all_events_df[all_events_df["is_anomaly"] == 1]
            .groupby("anomaly_type", as_index=False)["event_id"]
            .count()
            .rename(columns={"event_id": "event_count"})
        )
        fig_anom = px.pie(
            anom_counts,
            names="anomaly_type",
            values="event_count",
            title="Streaming Anomaly Breakdown",
            hole=0.45,
        )
        fig_anom.update_layout(height=360)
        st.plotly_chart(fig_anom, use_container_width=True)

    st.subheader("Corridor SLA Mart (`gold.mart_corridor_sla`)")
    st.dataframe(corridor_df, use_container_width=True, hide_index=True)

with tab3:
    q1, q2, q3 = st.columns(3)
    q1.metric("Quality Gate Status", "PASSED" if quality_report["success"] else "FAILED")
    q2.metric("Expectations Passed", f"{quality_report['passed_count']} / {quality_report['passed_count'] + quality_report['failed_count']}")
    q3.metric("Validated GPS Events", f"{quality_report['row_count']:,}")

    st.subheader("Great Expectations Stream Contract Results")
    st.dataframe(pd.DataFrame(quality_report["results"]), use_container_width=True, hide_index=True)

    st.subheader("Recent Kafka Events (`supply_chain.gps.telemetry.v1`)")
    st.dataframe(all_events_df.tail(25), use_container_width=True, hide_index=True)
