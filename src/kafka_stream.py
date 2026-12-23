"""Kafka-compatible fleet & shipment telemetry stream producer/consumer.

Generates realistic US interstate freight GPS events (latitude, longitude,
speed, cargo temperature, fuel level, ETA delay, and corridor metadata) for
JSONL topic replay or live Kafka broker publishing.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import numpy as np
import pandas as pd


@dataclass(frozen=True)
class CorridorSpec:
    corridor_id: str
    origin_city: str
    origin_lat: float
    origin_lon: float
    dest_city: str
    dest_lat: float
    dest_lon: float
    region: str
    cargo_type: str


CORRIDORS: tuple[CorridorSpec, ...] = (
    CorridorSpec("COR-TX-01", "Houston, TX", 29.7604, -95.3698, "Dallas, TX", 32.7767, -96.7970, "South Central", "Cold-Chain Pharma"),
    CorridorSpec("COR-TX-02", "Austin, TX", 30.2672, -97.7431, "San Antonio, TX", 29.4241, -98.4936, "Central Texas", "Fresh Produce"),
    CorridorSpec("COR-CA-03", "Los Angeles, CA", 34.0522, -118.2437, "Phoenix, AZ", 33.4484, -112.0740, "Southwest", "Semiconductors"),
    CorridorSpec("COR-IL-04", "Chicago, IL", 41.8781, -87.6298, "Detroit, MI", 42.3314, -83.0458, "Midwest", "Automotive Parts"),
    CorridorSpec("COR-GA-05", "Atlanta, GA", 33.7490, -84.3880, "Miami, FL", 25.7617, -80.1918, "Southeast", "Cold-Chain Biologics"),
    CorridorSpec("COR-NY-06", "Newark, NJ", 40.7357, -74.1724, "Boston, MA", 42.3601, -71.0589, "Northeast", "Medical Devices"),
)


@dataclass
class TelemetryEvent:
    event_id: str
    topic: str
    partition: int
    event_timestamp: str
    shipment_id: str
    vehicle_id: str
    corridor_id: str
    origin_city: str
    dest_city: str
    region: str
    cargo_type: str
    latitude: float
    longitude: float
    progress_pct: float
    speed_mph: float
    cargo_temp_f: float
    eta_delay_min: int
    fuel_pct: float
    geofence_deviation_miles: float


def generate_kafka_telemetry_stream(
    output_jsonl: Path | str | None = None,
    events_per_corridor: int = 80,
    seed: int = 42,
) -> pd.DataFrame:
    """Produce a deterministic Kafka-style shipment telemetry stream."""
    rng = np.random.default_rng(seed)
    base_time = datetime(2026, 12, 22, 12, 0, 0, tzinfo=timezone.utc)
    events: list[TelemetryEvent] = []

    for c_idx, cor in enumerate(CORRIDORS):
        shipments_in_corridor = 4
        events_per_ship = max(5, events_per_corridor // shipments_in_corridor)
        for s_idx in range(shipments_in_corridor):
            shipment_id = f"SHP-{cor.corridor_id[-2:]}-{100 + s_idx}"
            vehicle_id = f"TRK-{2000 + c_idx * 10 + s_idx}"
            is_delayed_unit = (s_idx == 1)
            is_temp_excursion = (c_idx in (0, 4) and s_idx == 2)
            is_route_deviation = (c_idx in (2, 3) and s_idx == 3)

            for step in range(events_per_ship):
                t = step / max(1, events_per_ship - 1)
                ts = base_time + timedelta(minutes=step * 15 + s_idx * 7)
                lat = cor.origin_lat + (cor.dest_lat - cor.origin_lat) * t + float(rng.normal(0, 0.03))
                lon = cor.origin_lon + (cor.dest_lon - cor.origin_lon) * t + float(rng.normal(0, 0.03))
                deviation = float(abs(rng.normal(0.6, 0.4)))

                if is_route_deviation and 0.35 <= t <= 0.65:
                    lat += 0.42
                    lon -= 0.38
                    deviation = round(float(rng.uniform(14.5, 24.0)), 2)

                speed = float(np.clip(rng.normal(61.0, 6.5), 18.0, 76.0))
                delay_min = int(np.clip(rng.normal(4, 3), 0, 20))
                if is_delayed_unit and t >= 0.4:
                    speed = float(np.clip(rng.normal(29.0, 5.0), 10.0, 45.0))
                    delay_min = int(rng.integers(38, 95))

                base_temp = 36.5 if "Cold-Chain" in cor.cargo_type else 64.0
                cargo_temp = float(rng.normal(base_temp, 1.1))
                if is_temp_excursion and t >= 0.5:
                    cargo_temp = float(rng.uniform(47.5, 54.0))

                fuel_pct = round(max(12.0, 96.0 - t * 62.0 + float(rng.normal(0, 1.5))), 1)

                events.append(
                    TelemetryEvent(
                        event_id=f"EVT-{c_idx}{s_idx}{step:03d}",
                        topic="supply_chain.gps.telemetry.v1",
                        partition=c_idx % 3,
                        event_timestamp=ts.isoformat(),
                        shipment_id=shipment_id,
                        vehicle_id=vehicle_id,
                        corridor_id=cor.corridor_id,
                        origin_city=cor.origin_city,
                        dest_city=cor.dest_city,
                        region=cor.region,
                        cargo_type=cor.cargo_type,
                        latitude=round(lat, 5),
                        longitude=round(lon, 5),
                        progress_pct=round(t * 100.0, 1),
                        speed_mph=round(speed, 1),
                        cargo_temp_f=round(cargo_temp, 1),
                        eta_delay_min=delay_min,
                        fuel_pct=fuel_pct,
                        geofence_deviation_miles=round(deviation, 2),
                    )
                )

    df = pd.DataFrame([asdict(e) for e in events])
    if output_jsonl is not None:
        out = Path(output_jsonl)
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", encoding="utf-8") as fh:
            for rec in events:
                fh.write(json.dumps(asdict(rec)) + "\n")
    return df
