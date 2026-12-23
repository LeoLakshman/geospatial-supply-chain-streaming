"""End-to-end Kafka -> Great Expectations -> Spark GIS -> DuckDB Lakehouse runner."""

from __future__ import annotations

import json
from pathlib import Path
from src.kafka_stream import generate_kafka_telemetry_stream
from src.quality import run_geospatial_quality_suite
from src.spark_geospatial import classify_telemetry_anomalies, compute_corridor_kpis
from src.warehouse import build_geospatial_warehouse

BASE_DIR = Path(__file__).resolve().parent.parent
STREAM_JSONL_PATH = BASE_DIR / "data" / "stream" / "kafka_telemetry.jsonl"
DB_PATH = BASE_DIR / "data" / "warehouse" / "geospatial_lakehouse.duckdb"
QUALITY_REPORT_PATH = BASE_DIR / "data" / "reports" / "quality_report.json"
CORRIDOR_KPIS_PATH = BASE_DIR / "data" / "reports" / "corridor_kpis.json"


def run_geospatial_pipeline(force_regenerate: bool = False) -> dict[str, object]:
    """Run Kafka telemetry generation, quality gate, GIS anomaly scoring, and warehouse build."""
    raw_df = generate_kafka_telemetry_stream(output_jsonl=STREAM_JSONL_PATH)
    quality_report = run_geospatial_quality_suite(raw_df, report_path=QUALITY_REPORT_PATH)
    if not quality_report.success:
        raise RuntimeError(f"Geospatial quality gate failed: {quality_report.failed_count} checks failed.")

    enriched_df = classify_telemetry_anomalies(raw_df)
    corridor_kpis = compute_corridor_kpis(enriched_df)
    CORRIDOR_KPIS_PATH.parent.mkdir(parents=True, exist_ok=True)
    CORRIDOR_KPIS_PATH.write_text(corridor_kpis.to_json(orient="records", indent=2), encoding="utf-8")

    wh_counts = build_geospatial_warehouse(enriched_df, DB_PATH)
    anomaly_count = int(enriched_df["is_anomaly"].sum())

    return {
        "quality_success": quality_report.success,
        "quality_passed": quality_report.passed_count,
        "warehouse": wh_counts,
        "corridors": len(corridor_kpis),
        "anomaly_events": anomaly_count,
    }


if __name__ == "__main__":
    print(json.dumps(run_geospatial_pipeline(force_regenerate=True), indent=2))
