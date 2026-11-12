"""
observability/engine.py
Layer 4 — Observability Engine

Scores the five pillars:
  Freshness  — is data arriving on time?
  Volume     — is the record count normal?
  Schema     — did the structure change?
  Quality    — are values within bounds?
  Lineage    — can we trace data origin?
"""

import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import (
    FRESHNESS_THRESHOLD_SECONDS,
    VOLUME_MIN_RECORDS,
    VOLUME_EXPECTED_RECORDS,
    REQUIRED_FIELDS,
    SCHEMA_VERSION,
    SPEED_MIN, SPEED_MAX,
    LATITUDE_MIN, LATITUDE_MAX,
    LONGITUDE_MIN, LONGITUDE_MAX,
)


class ObservabilityEngine:
    """Computes per-pillar scores (0–100) for a given processing window."""

    # ── Freshness ────────────────────────────────────────────────────────────
    def score_freshness(self, records: list[dict], window_end: datetime) -> float:
        """
        100 if the most recent record arrived within the freshness threshold.
        Decays linearly to 0 as staleness grows to 2× threshold.
        """
        if not records:
            return 0.0

        try:
            latest_ts = max(
                datetime.fromisoformat(r["received_at"])
                for r in records
                if r.get("received_at")
            )
            if latest_ts.tzinfo is None:
                latest_ts = latest_ts.replace(tzinfo=timezone.utc)
        except Exception:
            return 0.0

        age_seconds = (window_end - latest_ts).total_seconds()
        if age_seconds <= FRESHNESS_THRESHOLD_SECONDS:
            return 100.0

        # Linear decay: 0 at 2× threshold
        max_age = FRESHNESS_THRESHOLD_SECONDS * 2
        score = max(0.0, 100.0 * (1 - (age_seconds - FRESHNESS_THRESHOLD_SECONDS) / FRESHNESS_THRESHOLD_SECONDS))
        return round(score, 2)

    # ── Volume ───────────────────────────────────────────────────────────────
    def score_volume(self, record_count: int) -> float:
        """
        100 when record count ≥ VOLUME_EXPECTED_RECORDS.
        0   when record count < VOLUME_MIN_RECORDS.
        Linear interpolation in between.
        """
        if record_count >= VOLUME_EXPECTED_RECORDS:
            return 100.0
        if record_count < VOLUME_MIN_RECORDS:
            return 0.0
        span = VOLUME_EXPECTED_RECORDS - VOLUME_MIN_RECORDS
        score = 100.0 * (record_count - VOLUME_MIN_RECORDS) / span
        return round(score, 2)

    # ── Schema ───────────────────────────────────────────────────────────────
    def score_schema(self, records: list[dict]) -> float:
        """
        100 if all records have exactly the required fields.
        Penalises missing fields and unknown (renamed/extra) fields.
        """
        if not records:
            return 100.0  # no records — no schema violation observed

        required = set(REQUIRED_FIELDS)
        total = len(records)
        compliant = 0

        for r in records:
            raw = r.get("raw_payload") or r  # Supabase stores raw_payload as JSONB
            if isinstance(raw, dict):
                keys = set(raw.keys())
            else:
                keys = set(r.keys())

            # Remove internal DB fields
            internal = {"id", "source_id", "received_at", "is_valid"}
            keys -= internal

            missing = required - keys
            extra   = keys - required - {"schema_version"}

            if len(missing) == 0 and len(extra) == 0:
                compliant += 1

        score = 100.0 * compliant / total
        return round(score, 2)

    # ── Quality ──────────────────────────────────────────────────────────────
    def score_quality(self, records: list[dict], pipeline_metrics: dict) -> float:
        """
        100 when there are zero invalid/null/duplicate records.
        Weighted penalty for each issue type.
        """
        total = pipeline_metrics.get("record_count", len(records))
        if total == 0:
            return 100.0

        invalid   = pipeline_metrics.get("invalid_count", 0)
        nulls     = pipeline_metrics.get("null_count", 0)
        dupes     = pipeline_metrics.get("duplicate_count", 0)

        # Each issue type contributes equally to the penalty
        bad = (invalid + nulls // 3 + dupes)  # null_count counts per-field; normalise
        ratio_bad = min(1.0, bad / total)
        score = 100.0 * (1.0 - ratio_bad)
        return round(max(0.0, score), 2)

    # ── Lineage ──────────────────────────────────────────────────────────────
    def score_lineage(self, records: list[dict]) -> float:
        """
        100 if all records have a traceable source_id and schema_version.
        """
        if not records:
            return 100.0

        traceable = sum(
            1 for r in records
            if r.get("source_id") and r.get("schema_version")
        )
        score = 100.0 * traceable / len(records)
        return round(score, 2)

    # ── Aggregate ────────────────────────────────────────────────────────────
    def score(
        self,
        records: list[dict],
        pipeline_metrics: dict,
        window_start: datetime,
        window_end: datetime,
    ) -> dict[str, float]:
        """
        Returns a dict of pillar_name → score (0–100).
        """
        return {
            "freshness": self.score_freshness(records, window_end),
            "volume":    self.score_volume(pipeline_metrics.get("record_count", len(records))),
            "schema":    self.score_schema(records),
            "quality":   self.score_quality(records, pipeline_metrics),
            "lineage":   self.score_lineage(records),
        }
