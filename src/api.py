"""FastAPI service for Real-Time Geospatial Supply Chain Telemetry & Alerts."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from fastapi import FastAPI, Query
from pydantic import BaseModel

from src.pipeline import (
    CORRIDOR_KPIS_PATH,
    DB_PATH,
    QUALITY_REPORT_PATH,
    run_geospatial_pipeline,
)
from src.spark_geospatial import haversine_miles
from src.warehouse import query_all_events, query_latest_shipments


def _ensure_artifacts() -> None:
    if not DB_PATH.exists() or not QUALITY_REPORT_PATH.exists() or not CORRIDOR_KPIS_PATH.exists():
        run_geospatial_pipeline(force_regenerate=False)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    _ensure_artifacts()
    yield


app = FastAPI(
    title="Geospatial Supply Chain Streaming API",
    version="1.0.0",
    description="Kafka + Spark GIS telemetry API serving corridor SLAs, anomaly alerts, and Great Expectations quality reports.",
    lifespan=lifespan,
)


class DistanceRequest(BaseModel):
    lat1: float
    lon1: float
    lat2: float
    lon2: float


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "geospatial-supply-chain-api"}


@app.get("/shipments")
def get_shipments(region: str = Query(default="All")) -> dict[str, object]:
    _ensure_artifacts()
    df = query_latest_shipments(DB_PATH, region=region)
    return {"count": len(df), "shipments": df.to_dict(orient="records")}


@app.get("/corridors")
def get_corridors() -> dict[str, object]:
    _ensure_artifacts()
    rows = json.loads(CORRIDOR_KPIS_PATH.read_text(encoding="utf-8"))
    return {"count": len(rows), "corridors": rows}


@app.get("/anomalies")
def get_anomalies() -> dict[str, object]:
    _ensure_artifacts()
    df = query_all_events(DB_PATH)
    anomalies = df[df["is_anomaly"] == 1].sort_values("event_ts", ascending=False).head(50)
    return {"count": len(anomalies), "anomalies": anomalies.to_dict(orient="records")}


@app.get("/quality")
def get_quality() -> dict[str, object]:
    _ensure_artifacts()
    return json.loads(QUALITY_REPORT_PATH.read_text(encoding="utf-8"))


@app.post("/distance")
def compute_distance(req: DistanceRequest) -> dict[str, float]:
    return {"distance_miles": haversine_miles(req.lat1, req.lon1, req.lat2, req.lon2)}
