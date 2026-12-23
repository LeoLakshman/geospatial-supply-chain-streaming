"""Dagster asset definitions for Geospatial Supply Chain Streaming."""

from dagster import asset, define_asset_job, Definitions
from src.kafka_stream import generate_kafka_telemetry_stream
from src.pipeline import DB_PATH, QUALITY_REPORT_PATH, STREAM_JSONL_PATH, run_geospatial_pipeline
from src.quality import run_geospatial_quality_suite


@asset
def kafka_gps_stream():
    df = generate_kafka_telemetry_stream(output_jsonl=STREAM_JSONL_PATH)
    return {"events": len(df)}


@asset(deps=[kafka_gps_stream])
def geospatial_quality_gate():
    df = generate_kafka_telemetry_stream()
    report = run_geospatial_quality_suite(df, report_path=QUALITY_REPORT_PATH)
    if not report.success:
        raise ValueError("Geospatial quality gate failed")
    return report.to_dict()


@asset(deps=[geospatial_quality_gate])
def corridor_sla_warehouse():
    return run_geospatial_pipeline(force_regenerate=False)


geospatial_job = define_asset_job("geospatial_streaming_job", selection="*")
defs = Definitions(
    assets=[kafka_gps_stream, geospatial_quality_gate, corridor_sla_warehouse],
    jobs=[geospatial_job],
)
