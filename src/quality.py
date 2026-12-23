"""Great Expectations-style streaming geospatial & telemetry quality gate."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import pandas as pd


REQUIRED_COLUMNS: tuple[str, ...] = (
    "event_id",
    "topic",
    "partition",
    "event_timestamp",
    "shipment_id",
    "vehicle_id",
    "corridor_id",
    "origin_city",
    "dest_city",
    "region",
    "cargo_type",
    "latitude",
    "longitude",
    "progress_pct",
    "speed_mph",
    "cargo_temp_f",
    "eta_delay_min",
    "fuel_pct",
    "geofence_deviation_miles",
)


@dataclass
class ExpectationResult:
    expectation: str
    column: str | None
    passed: bool
    observed: str
    details: str


@dataclass
class QualityReport:
    suite_name: str
    evaluated_at_utc: str
    row_count: int
    passed_count: int
    failed_count: int
    success: bool
    results: list[ExpectationResult]

    def to_dict(self) -> dict[str, object]:
        return {
            "suite_name": self.suite_name,
            "evaluated_at_utc": self.evaluated_at_utc,
            "row_count": self.row_count,
            "passed_count": self.passed_count,
            "failed_count": self.failed_count,
            "success": self.success,
            "results": [asdict(r) for r in self.results],
        }


def run_geospatial_quality_suite(
    df: pd.DataFrame,
    report_path: Path | str | None = None,
    suite_name: str = "geospatial_kafka_stream_expectations",
) -> QualityReport:
    """Validate Kafka geospatial telemetry schema, coordinates, and sensor bounds."""
    results: list[ExpectationResult] = []

    results.append(
        ExpectationResult(
            expectation="expect_table_row_count_to_be_between",
            column=None,
            passed=len(df) >= 50,
            observed=f"{len(df)} events",
            details="Stream micro-batch must contain at least 50 telemetry events.",
        )
    )

    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    results.append(
        ExpectationResult(
            expectation="expect_table_columns_to_match_set",
            column=None,
            passed=len(missing_cols) == 0,
            observed=f"missing={missing_cols}",
            details="All canonical Kafka GPS telemetry columns must exist.",
        )
    )

    if not missing_cols:
        for col in ("event_id", "shipment_id", "latitude", "longitude", "speed_mph"):
            null_cnt = int(df[col].isna().sum())
            results.append(
                ExpectationResult(
                    expectation="expect_column_values_to_not_be_null",
                    column=col,
                    passed=null_cnt == 0,
                    observed=f"{null_cnt} nulls",
                    details=f"Column '{col}' must have zero nulls.",
                )
            )

        dup_cnt = int(df["event_id"].duplicated().sum())
        results.append(
            ExpectationResult(
                expectation="expect_column_values_to_be_unique",
                column="event_id",
                passed=dup_cnt == 0,
                observed=f"{dup_cnt} duplicates",
                details="Kafka event_id must be unique.",
            )
        )

        # Continental US geospatial bounding box (24.0 to 50.0 lat, -126.0 to -66.0 lon)
        lat_ok = bool(((df["latitude"] >= 24.0) & (df["latitude"] <= 50.0)).all())
        lon_ok = bool(((df["longitude"] >= -126.0) & (df["longitude"] <= -66.0)).all())
        results.append(
            ExpectationResult(
                expectation="expect_column_values_to_be_between",
                column="latitude",
                passed=lat_ok,
                observed=f"[{df['latitude'].min():.2f}, {df['latitude'].max():.2f}]",
                details="Latitude must fall within US operational bounds [24.0, 50.0].",
            )
        )
        results.append(
            ExpectationResult(
                expectation="expect_column_values_to_be_between",
                column="longitude",
                passed=lon_ok,
                observed=f"[{df['longitude'].min():.2f}, {df['longitude'].max():.2f}]",
                details="Longitude must fall within US operational bounds [-126.0, -66.0].",
            )
        )

        speed_ok = bool(((df["speed_mph"] >= 0.0) & (df["speed_mph"] <= 110.0)).all())
        results.append(
            ExpectationResult(
                expectation="expect_column_values_to_be_between",
                column="speed_mph",
                passed=speed_ok,
                observed=f"[{df['speed_mph'].min():.1f}, {df['speed_mph'].max():.1f}]",
                details="speed_mph must be within [0, 110].",
            )
        )

    passed_count = sum(1 for r in results if r.passed)
    failed_count = len(results) - passed_count
    report = QualityReport(
        suite_name=suite_name,
        evaluated_at_utc=datetime.now(timezone.utc).isoformat(),
        row_count=len(df),
        passed_count=passed_count,
        failed_count=failed_count,
        success=failed_count == 0,
        results=results,
    )

    if report_path is not None:
        out = Path(report_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report.to_dict(), indent=2), encoding="utf-8")

    return report
