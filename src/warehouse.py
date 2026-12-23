"""DuckDB Medallion Lakehouse for Geospatial Supply Chain Telemetry.

Mirrors Amazon Redshift / Google BigQuery SQL marts locally via DuckDB.
"""

from __future__ import annotations

from pathlib import Path
import duckdb
import pandas as pd


def build_geospatial_warehouse(enriched_df: pd.DataFrame, db_path: Path | str) -> dict[str, int]:
    """Materialize Bronze, Silver, and Gold geospatial tables in DuckDB."""
    db_file = Path(db_path)
    db_file.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(db_file))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS bronze;")
        con.execute("CREATE SCHEMA IF NOT EXISTS silver;")
        con.execute("CREATE SCHEMA IF NOT EXISTS gold;")

        con.register("enriched_input", enriched_df)
        con.execute("CREATE OR REPLACE TABLE bronze.kafka_telemetry AS SELECT * FROM enriched_input;")

        con.execute(
            """
            CREATE OR REPLACE TABLE silver.stg_telemetry_enriched AS
            SELECT
                event_id,
                topic,
                partition,
                CAST(event_timestamp AS TIMESTAMPTZ) AS event_ts,
                shipment_id,
                vehicle_id,
                corridor_id,
                origin_city,
                dest_city,
                region,
                cargo_type,
                latitude,
                longitude,
                progress_pct,
                speed_mph,
                cargo_temp_f,
                eta_delay_min,
                fuel_pct,
                geofence_deviation_miles,
                anomaly_type,
                severity,
                is_anomaly
            FROM bronze.kafka_telemetry;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE TABLE gold.mart_latest_shipment_state AS
            SELECT * EXCLUDE (rn)
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY event_ts DESC) AS rn
                FROM silver.stg_telemetry_enriched
            )
            WHERE rn = 1;
            """
        )

        con.execute(
            """
            CREATE OR REPLACE TABLE gold.mart_corridor_sla AS
            SELECT
                corridor_id,
                region,
                origin_city,
                dest_city,
                cargo_type,
                COUNT(*) AS total_events,
                COUNT(DISTINCT shipment_id) AS active_shipments,
                ROUND(AVG(speed_mph), 1) AS avg_speed_mph,
                MAX(eta_delay_min) AS max_delay_min,
                ROUND(MAX(geofence_deviation_miles), 2) AS max_geofence_dev_miles,
                SUM(is_anomaly) AS anomaly_events
            FROM silver.stg_telemetry_enriched
            GROUP BY 1, 2, 3, 4, 5
            ORDER BY anomaly_events DESC;
            """
        )

        bronze_cnt = con.execute("SELECT COUNT(*) FROM bronze.kafka_telemetry;").fetchone()[0]
        silver_cnt = con.execute("SELECT COUNT(*) FROM silver.stg_telemetry_enriched;").fetchone()[0]
        gold_cnt = con.execute("SELECT COUNT(*) FROM gold.mart_latest_shipment_state;").fetchone()[0]
        return {
            "bronze_events": int(bronze_cnt),
            "silver_events": int(silver_cnt),
            "active_shipments": int(gold_cnt),
        }
    finally:
        con.close()


def query_latest_shipments(db_path: Path | str, region: str | None = None) -> pd.DataFrame:
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        if region and region != "All":
            return con.execute(
                "SELECT * FROM gold.mart_latest_shipment_state WHERE region = ? ORDER BY eta_delay_min DESC;",
                [region],
            ).fetchdf()
        return con.execute("SELECT * FROM gold.mart_latest_shipment_state ORDER BY eta_delay_min DESC;").fetchdf()
    finally:
        con.close()


def query_all_events(db_path: Path | str, corridor_id: str | None = None) -> pd.DataFrame:
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        if corridor_id and corridor_id != "All":
            return con.execute(
                "SELECT * FROM silver.stg_telemetry_enriched WHERE corridor_id = ? ORDER BY event_ts;",
                [corridor_id],
            ).fetchdf()
        return con.execute("SELECT * FROM silver.stg_telemetry_enriched ORDER BY event_ts;").fetchdf()
    finally:
        con.close()


def query_corridor_sla(db_path: Path | str) -> pd.DataFrame:
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        return con.execute("SELECT * FROM gold.mart_corridor_sla;").fetchdf()
    finally:
        con.close()
