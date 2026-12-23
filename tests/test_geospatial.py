"""Tests for GIS anomaly detection, Haversine distance, and DuckDB warehouse."""

from src.kafka_stream import generate_kafka_telemetry_stream
from src.spark_geospatial import (
    classify_telemetry_anomalies,
    compute_corridor_kpis,
    haversine_miles,
)
from src.warehouse import build_geospatial_warehouse, query_latest_shipments


def test_haversine_houston_to_dallas():
    dist = haversine_miles(29.7604, -95.3698, 32.7767, -96.7970)
    assert 220.0 <= dist <= 245.0


def test_anomaly_classification_and_warehouse(tmp_path):
    raw_df = generate_kafka_telemetry_stream(events_per_corridor=60)
    enriched = classify_telemetry_anomalies(raw_df)
    assert "COLD_CHAIN_EXCURSION" in set(enriched["anomaly_type"])
    assert "GEOFENCE_DEVIATION" in set(enriched["anomaly_type"])

    kpis = compute_corridor_kpis(enriched)
    assert len(kpis) == 6

    db_path = tmp_path / "geo.duckdb"
    counts = build_geospatial_warehouse(enriched, db_path)
    assert counts["active_shipments"] == 24

    latest = query_latest_shipments(db_path, region="South Central")
    assert len(latest) == 4
