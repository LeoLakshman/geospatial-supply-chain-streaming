"""Geospatial GIS enrichment, Haversine distance, and Spark-style anomaly engine."""

from __future__ import annotations

import math
import pandas as pd


def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate great-circle distance in miles between two WGS84 coordinates."""
    r_miles = 3958.8
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lam = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lam / 2.0) ** 2
    return round(2.0 * r_miles * math.atan2(math.sqrt(a), math.sqrt(1.0 - a)), 2)


def classify_telemetry_anomalies(df: pd.DataFrame) -> pd.DataFrame:
    """Enrich streaming GPS events with GIS anomaly flags and severity scores."""
    out = df.copy()

    def _detect(row: pd.Series) -> tuple[str, str]:
        is_cold = "Cold-Chain" in str(row["cargo_type"])
        if is_cold and float(row["cargo_temp_f"]) > 42.0:
            return "COLD_CHAIN_EXCURSION", "CRITICAL"
        if float(row["geofence_deviation_miles"]) > 10.0:
            return "GEOFENCE_DEVIATION", "HIGH"
        if int(row["eta_delay_min"]) >= 30:
            return "SEVERE_DELAY", "MEDIUM"
        return "ON_TIME", "NORMAL"

    classified = out.apply(_detect, axis=1)
    out["anomaly_type"] = [c[0] for c in classified]
    out["severity"] = [c[1] for c in classified]
    out["is_anomaly"] = (out["anomaly_type"] != "ON_TIME").astype(int)
    return out


def compute_corridor_kpis(enriched_df: pd.DataFrame) -> pd.DataFrame:
    """Compute Spark-style corridor and regional SLA aggregations."""
    latest = (
        enriched_df.sort_values("event_timestamp")
        .groupby("shipment_id", as_index=False)
        .last()
    )
    corridor_agg = (
        enriched_df.groupby(["corridor_id", "region", "origin_city", "dest_city", "cargo_type"], as_index=False)
        .agg(
            total_events=("event_id", "count"),
            avg_speed_mph=("speed_mph", "mean"),
            max_delay_min=("eta_delay_min", "max"),
            max_geofence_dev_miles=("geofence_deviation_miles", "max"),
            anomaly_events=("is_anomaly", "sum"),
        )
    )
    ship_counts = (
        latest.groupby("corridor_id", as_index=False)
        .agg(
            active_shipments=("shipment_id", "nunique"),
            on_time_shipments=("is_anomaly", lambda s: int((s == 0).sum())),
        )
    )
    merged = corridor_agg.merge(ship_counts, on="corridor_id", how="left")
    merged["avg_speed_mph"] = merged["avg_speed_mph"].round(1)
    merged["sla_compliance_pct"] = (
        (merged["on_time_shipments"] / merged["active_shipments"].clip(lower=1)) * 100.0
    ).round(1)
    return merged.sort_values("sla_compliance_pct", ascending=True).reset_index(drop=True)
