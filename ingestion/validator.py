"""
ingestion/validator.py
Layer 2 — Validation & Normalisation

Checks each incoming record against the expected schema and value bounds.
Returns a (is_valid, issues) tuple.  Records with issues are still stored
so the observability engine can measure quality degradation.
"""
from datetime import datetime, timezone, timedelta
from typing import Any

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import (
    REQUIRED_FIELDS,
    SPEED_MIN, SPEED_MAX,
    LATITUDE_MIN, LATITUDE_MAX,
    LONGITUDE_MIN, LONGITUDE_MAX,
    FRESHNESS_THRESHOLD_SECONDS,
    SCHEMA_VERSION,
)


def validate_record(payload: dict[str, Any]) -> tuple[bool, list[str]]:
    """
    Validate a raw record dict.

    Returns
    -------
    (is_valid, issues)
        is_valid : True if zero issues found
        issues   : list of human-readable problem descriptions
    """
    issues: list[str] = []

    # 1. Required field presence
    for field in REQUIRED_FIELDS:
        if field not in payload or payload[field] is None:
            issues.append(f"MISSING_FIELD:{field}")

    # 2. Schema version check
    sv = payload.get("schema_version", SCHEMA_VERSION)
    if sv != SCHEMA_VERSION:
        issues.append(f"SCHEMA_DRIFT:schema_version={sv}")

    # 3. Unexpected / renamed fields that replaced required ones
    known_fields = set(REQUIRED_FIELDS) | {"schema_version"}
    for key in payload:
        if key not in known_fields:
            issues.append(f"UNKNOWN_FIELD:{key}")

    # 4. Freshness — timestamp should not be too old
    ts_raw = payload.get("timestamp")
    if ts_raw is not None:
        try:
            if isinstance(ts_raw, str):
                ts = datetime.fromisoformat(ts_raw)
            else:
                ts = ts_raw
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            now = datetime.now(timezone.utc)
            age_seconds = (now - ts).total_seconds()
            if age_seconds > FRESHNESS_THRESHOLD_SECONDS:
                issues.append(f"STALE_TIMESTAMP:age={age_seconds:.0f}s")
        except Exception:
            issues.append("INVALID_TIMESTAMP:cannot_parse")

    # 5. Value range checks
    speed = payload.get("speed")
    if speed is not None:
        try:
            s = float(speed)
            if not (SPEED_MIN <= s <= SPEED_MAX):
                issues.append(f"OUT_OF_RANGE:speed={s}")
        except (TypeError, ValueError):
            issues.append(f"INVALID_TYPE:speed={speed}")

    lat = payload.get("latitude")
    if lat is not None:
        try:
            la = float(lat)
            if not (LATITUDE_MIN <= la <= LATITUDE_MAX):
                issues.append(f"OUT_OF_RANGE:latitude={la}")
        except (TypeError, ValueError):
            issues.append(f"INVALID_TYPE:latitude={lat}")

    lon = payload.get("longitude")
    if lon is not None:
        try:
            lo = float(lon)
            if not (LONGITUDE_MIN <= lo <= LONGITUDE_MAX):
                issues.append(f"OUT_OF_RANGE:longitude={lo}")
        except (TypeError, ValueError):
            issues.append(f"INVALID_TYPE:longitude={lon}")

    return (len(issues) == 0, issues)


def normalise_record(payload: dict[str, Any]) -> dict[str, Any]:
    """
    Coerce types and fill defaults where safe to do so.
    Does NOT fix actual data quality issues — those are logged as anomalies.
    """
    normalised = dict(payload)

    # Ensure timestamp is UTC ISO string
    ts_raw = normalised.get("timestamp")
    if isinstance(ts_raw, datetime):
        normalised["timestamp"] = ts_raw.isoformat()

    # Cast numeric fields to float if they are strings
    for field in ("speed", "latitude", "longitude"):
        v = normalised.get(field)
        if isinstance(v, str):
            try:
                normalised[field] = float(v)
            except ValueError:
                pass  # validation already flagged this

    return normalised
