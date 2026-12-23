# Real-Time Geospatial Supply Chain & Data Quality Platform

[![Python 3.11+](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Kafka + Spark](https://img.shields.io/badge/Streaming-Kafka%20%2B%20PySpark-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![GIS Analytics](https://img.shields.io/badge/GIS-Geospatial%20Ops-00b894?style=for-the-badge)](https://plotly.com/python/scatter-plots-on-maps/)
[![FastAPI + Streamlit](https://img.shields.io/badge/App-FastAPI%20%2B%20Streamlit-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)

A real-time **Geospatial Supply Chain Telemetry & Data Quality Platform** combining **Kafka-style GPS event streaming**, **Great Expectations geospatial quality gates**, **PySpark / DuckDB corridor SLA aggregations**, **GIS anomaly detection** (cold-chain excursions, geofence deviations, severe ETA delays), **Airflow & Dagster orchestration**, a **FastAPI alerting API**, and a **Tableau-style interactive US GIS fleet dashboard**.

---

## Architecture

```text
Kafka Topic: supply_chain.gps.telemetry.v1 (6 US Freight Corridors × 24 Vehicles)
        │
        ▼
Great Expectations Stream Gate (src/quality.py)
  ├─ Schema, Zero-Nulls, Event Uniqueness, US Lat/Lon Bounding Box, Speed Bounds
        │
        ▼
PySpark & GIS Anomaly Engine (spark_jobs/ & src/spark_geospatial.py)
  ├─ Haversine Distance, Geofence Deviation (>10 mi), Cold-Chain Excursion (>42°F), ETA Delay
        │
        ▼
Medallion Lakehouse (src/warehouse.py & sql/redshift_bigquery_marts.sql)
  ├─ bronze.kafka_telemetry → silver.stg_telemetry_enriched → gold.mart_corridor_sla
        │
        ├──▶ FastAPI Telemetry & Alerting API (src/api.py)
        └──▶ Interactive US GIS Ops Dashboard (app.py)
```

---

## Local Quickstart

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m src.pipeline
pytest -v
uvicorn src.api:app --reload --port 8000
streamlit run app.py
```
