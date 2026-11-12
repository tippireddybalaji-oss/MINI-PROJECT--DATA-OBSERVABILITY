"""
anomaly_detection/detector.py
Layer 5 — Anomaly Detection

Rule-based detection that maps low pillar scores to named anomaly types.
Each anomaly gets a severity: INFO / WARNING / CRITICAL.

Rule table (mirrors Layer 5 spec):
  STALE_DATA    → freshness score < threshold   → pillar=freshness
  LOW_VOLUME    → volume score < threshold       → pillar=volume
  SCHEMA_ERROR  → schema score < threshold       → pillar=schema
  QUALITY_ERROR → quality score < threshold      → pillar=quality
  LINEAGE_GAP   → lineage score < threshold      → pillar=lineage
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import PIPELINE_ID

# ── Thresholds ────────────────────────────────────────────────────────────────
# These map a pillar score to a severity bucket.
# Score below CRITICAL_THRESHOLD → CRITICAL
# Score below WARNING_THRESHOLD  → WARNING
# Otherwise                      → no anomaly (healthy)

CRITICAL_THRESHOLD = 50.0
WARNING_THRESHOLD  = 80.0

ANOMALY_RULES = [
    # (pillar_name, anomaly_type, metric_label)
    ("freshness", "STALE_DATA",    "freshness_score"),
    ("volume",    "LOW_VOLUME",    "volume_score"),
    ("schema",    "SCHEMA_ERROR",  "schema_score"),
    ("quality",   "QUALITY_ERROR", "quality_score"),
    ("lineage",   "LINEAGE_GAP",   "lineage_score"),
]


def _severity(score: float) -> str | None:
    if score < CRITICAL_THRESHOLD:
        return "CRITICAL"
    if score < WARNING_THRESHOLD:
        return "WARNING"
    return None


class AnomalyDetector:
    """Rule-based anomaly detector."""

    def detect(
        self,
        pillar_scores: dict[str, float],
        pipeline_metrics: dict,
        records: list[dict],
    ) -> list[dict]:
        """
        Run all rules and return a list of anomaly dicts ready to INSERT.
        """
        anomalies = []
        now = datetime.now(timezone.utc).isoformat()

        for pillar, atype, metric in ANOMALY_RULES:
            score = pillar_scores.get(pillar, 100.0)
            severity = _severity(score)

            if severity is not None:
                # Build a descriptive message
                if atype == "STALE_DATA":
                    msg = (
                        f"Freshness score dropped to {score:.1f}. "
                        f"Data may not be arriving on schedule."
                    )
                    expected = 100.0
                elif atype == "LOW_VOLUME":
                    count = pipeline_metrics.get("record_count", 0)
                    msg = (
                        f"Volume score dropped to {score:.1f}. "
                        f"Only {count} records received in the last window."
                    )
                    expected = 100.0
                elif atype == "SCHEMA_ERROR":
                    msg = (
                        f"Schema score dropped to {score:.1f}. "
                        f"Missing or unexpected fields detected in incoming records."
                    )
                    expected = 100.0
                elif atype == "QUALITY_ERROR":
                    inv = pipeline_metrics.get("invalid_count", 0)
                    dup = pipeline_metrics.get("duplicate_count", 0)
                    nul = pipeline_metrics.get("null_count", 0)
                    msg = (
                        f"Quality score dropped to {score:.1f}. "
                        f"invalid={inv} duplicates={dup} nulls={nul}."
                    )
                    expected = 100.0
                elif atype == "LINEAGE_GAP":
                    msg = (
                        f"Lineage score dropped to {score:.1f}. "
                        f"Records missing source_id or schema_version."
                    )
                    expected = 100.0
                else:
                    msg = f"{atype}: score={score:.1f}"
                    expected = 100.0

                anomalies.append({
                    "pipeline_id":    PIPELINE_ID,
                    "detected_at":    now,
                    "type":           atype,
                    "pillar":         pillar,
                    "severity":       severity,
                    "metric":         metric,
                    "actual_value":   round(score, 2),
                    "expected_value": expected,
                    "message":        msg,
                })

        return anomalies
