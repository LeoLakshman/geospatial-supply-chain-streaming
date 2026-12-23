# Real-Time Geospatial Supply Chain & Data Quality Platform

[![Live GIS Dashboard](https://img.shields.io/badge/Live%20GIS%20Dashboard-Render-00b894?style=for-the-badge&logo=streamlit&logoColor=white)](https://geospatial-supply-chain-ui.onrender.com)
[![Live API Docs](https://img.shields.io/badge/Live%20Swagger%20API-Render-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://geospatial-supply-chain-api.onrender.com/docs)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Kafka + Spark](https://img.shields.io/badge/Streaming-Kafka%20%2B%20PySpark-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![GIS Analytics](https://img.shields.io/badge/GIS-Geospatial%20Ops-00b894?style=for-the-badge)](https://plotly.com/python/scatter-plots-on-maps/)

> **Public Live Demos (Render):**
> - **Interactive US GIS Fleet Dashboard (Streamlit + Plotly):** [https://geospatial-supply-chain-ui.onrender.com](https://geospatial-supply-chain-ui.onrender.com)
> - **Telemetry & Alerting REST API (FastAPI Swagger):** [https://geospatial-supply-chain-api.onrender.com/docs](https://geospatial-supply-chain-api.onrender.com/docs)
> - **API Health Check:** [https://geospatial-supply-chain-api.onrender.com/health](https://geospatial-supply-chain-api.onrender.com/health)
>
> *(Note: Hosted on Render free tier — first request after inactivity may take ~30–45s to wake up.)*

---

## Overview

A real-time **Geospatial Supply Chain Telemetry & Data Quality Platform** built to monitor interstate freight corridors, enforce streaming data contracts, and surface live cold-chain, geofence, and SLA anomalies. It integrates:

1. **Kafka-Compatible GPS Telemetry Streaming** (`supply_chain.gps.telemetry.v1` across 6 US corridors × 24 vehicles)
2. **Great Expectations Geospatial Quality Gate** (schema, zero-nulls, event uniqueness, US WGS84 bounding box, speed bounds)
3. **PySpark & GIS Anomaly Engine** (Haversine distance, cold-chain excursions `>42°F`, geofence deviations `>10 mi`, ETA delays)
4. **Medallion Lakehouse & Cloud SQL Marts** (DuckDB Bronze/Silver/Gold + Redshift/BigQuery SQL marts)
5. **Orchestration & Live Serving** (Apache Airflow DAG, Dagster assets, FastAPI REST API, Tableau-style US GIS dashboard)

---

## Architecture

```text
Kafka Topic: supply_chain.gps.telemetry.v1 (6 US Freight Corridors × 24 Vehicles = 480 Events)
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
        ├──▶ FastAPI Telemetry & Alerting API (src/api.py)  ──▶ https://geospatial-supply-chain-api.onrender.com/docs
        └──▶ Interactive US GIS Ops Dashboard (app.py)      ──▶ https://geospatial-supply-chain-ui.onrender.com
```

---

## Skill Coverage

| Skill Domain | Implementation in This Repository |
|---|---|
| **Streaming & Distributed Processing** | `src/kafka_stream.py` (**Kafka** event schema/partitions) + `spark_jobs/streaming_geospatial_etl.py` (**PySpark** Structured Streaming) |
| **GIS & Geospatial Analytics** | `src/spark_geospatial.py` (WGS84 Haversine distance, geofence deviation, corridor SLA) + `app.py` (US `scatter_geo` map) |
| **Data Quality** | `src/quality.py` — **Great Expectations**–style streaming contract suite |
| **SQL & Cloud Warehousing** | `src/warehouse.py` (**DuckDB**) + `sql/redshift_bigquery_marts.sql` (**Amazon Redshift / Google BigQuery** SQL) |
| **Orchestration** | `orchestration/airflow_dag.py` (**Apache Airflow**) & `orchestration/dagster_defs.py` (**Dagster**) |
| **BI & API Serving** | `app.py` (**Streamlit + Plotly** Tableau-style ops UI) & `src/api.py` (**FastAPI**) |

---

## REST API Endpoints

Base URL: `https://geospatial-supply-chain-api.onrender.com`

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Service health check |
| `GET` | `/shipments` | Latest GPS & anomaly state for all 24 active shipments (filterable by `region`) |
| `GET` | `/corridors` | Corridor SLA compliance & speed/delay metrics |
| `GET` | `/anomalies` | Most recent cold-chain, geofence, and severe delay alerts |
| `GET` | `/quality` | Great Expectations streaming quality audit report |
| `POST` | `/distance` | Compute great-circle Haversine distance in miles between two coordinates |

---

## Local Quickstart

```bash
git clone https://github.com/LeoLakshman/geospatial-supply-chain-streaming.git
cd geospatial-supply-chain-streaming

python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m src.pipeline
pytest -v
uvicorn src.api:app --reload --port 8000
streamlit run app.py
```

<!-- repo-gardener:start -->
---

<sub>Automated hygiene check by **repo-gardener** · Last verified: 2026-12-23 14:21 UTC · Markdown docs audited: 1 · Checks passed: 5/5</sub>
<!-- repo-gardener:end -->
