"""Tests for FastAPI Geospatial Supply Chain endpoints."""

from fastapi.testclient import TestClient
from src.api import app


def test_geospatial_api_endpoints():
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/quality").json()["success"] is True

        shipments = client.get("/shipments")
        assert shipments.status_code == 200
        assert shipments.json()["count"] == 24

        corridors = client.get("/corridors")
        assert corridors.status_code == 200
        assert corridors.json()["count"] == 6

        anomalies = client.get("/anomalies")
        assert anomalies.status_code == 200
        assert anomalies.json()["count"] > 0

        dist = client.post("/distance", json={"lat1": 29.7604, "lon1": -95.3698, "lat2": 32.7767, "lon2": -96.7970})
        assert dist.status_code == 200
        assert 220.0 <= dist.json()["distance_miles"] <= 245.0
