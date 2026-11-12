"""
health_engine/health.py
Layer 6a — Health Engine

Converts five pillar scores into:
  • per-pillar score  (passed through)
  • overall_score     (weighted average)
  • pipeline_status   (HEALTHY / DEGRADED / CRITICAL)
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import (
    WEIGHT_FRESHNESS,
    WEIGHT_VOLUME,
    WEIGHT_SCHEMA,
    WEIGHT_QUALITY,
    WEIGHT_LINEAGE,
)

# Status thresholds
STATUS_HEALTHY   = 80.0   # overall_score ≥ 80 → HEALTHY
STATUS_DEGRADED  = 50.0   # overall_score ≥ 50 → DEGRADED
# below 50 → CRITICAL


class HealthEngine:
    def compute(self, pillar_scores: dict[str, float]) -> dict:
        """
        Returns:
            {
                "freshness_score": ...,
                "volume_score": ...,
                "schema_score": ...,
                "quality_score": ...,
                "lineage_score": ...,
                "overall_score": ...,
                "status": "HEALTHY" | "DEGRADED" | "CRITICAL",
            }
        """
        overall = (
            pillar_scores.get("freshness", 0) * WEIGHT_FRESHNESS
            + pillar_scores.get("volume",    0) * WEIGHT_VOLUME
            + pillar_scores.get("schema",    0) * WEIGHT_SCHEMA
            + pillar_scores.get("quality",   0) * WEIGHT_QUALITY
            + pillar_scores.get("lineage",   0) * WEIGHT_LINEAGE
        )
        overall = round(overall, 2)

        if overall >= STATUS_HEALTHY:
            status = "HEALTHY"
        elif overall >= STATUS_DEGRADED:
            status = "DEGRADED"
        else:
            status = "CRITICAL"

        return {
            **{f"{k}_score": v for k, v in pillar_scores.items()},
            "overall_score": overall,
            "status": status,
        }
