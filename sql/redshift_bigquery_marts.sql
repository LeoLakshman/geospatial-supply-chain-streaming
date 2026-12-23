-- Redshift / BigQuery Gold Corridor SLA & Geospatial Anomaly Mart
CREATE TABLE IF NOT EXISTS gold_corridor_sla AS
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
    SUM(CASE WHEN anomaly_type <> 'ON_TIME' THEN 1 ELSE 0 END) AS anomaly_events
FROM silver_stg_telemetry_enriched
GROUP BY 1, 2, 3, 4, 5;
