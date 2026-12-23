"""Tests for Great Expectations geospatial stream quality gate."""

from src.kafka_stream import generate_kafka_telemetry_stream
from src.quality import run_geospatial_quality_suite


def test_geospatial_quality_passes_on_valid_stream():
    df = generate_kafka_telemetry_stream(events_per_corridor=40)
    report = run_geospatial_quality_suite(df)
    assert report.success is True
    assert report.failed_count == 0


def test_geospatial_quality_catches_out_of_bounds_lat():
    df = generate_kafka_telemetry_stream(events_per_corridor=40)
    df.loc[0, "latitude"] = -80.0
    report = run_geospatial_quality_suite(df)
    assert report.success is False
    assert report.failed_count >= 1
