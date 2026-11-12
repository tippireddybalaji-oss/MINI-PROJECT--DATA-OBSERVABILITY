"""
processing/runner.py
Layer 3 — Processing Engine (Window Runner)

This is the central orchestration loop that ties all pipeline layers together.
It runs on a configurable interval (default: 30 seconds) and:

  1. Queries raw data_records for the current processing window
  2. Computes pipeline_metrics (counts, latencies, duplicates)
  3. Scores the five observability pillars
  4. Computes the overall health score + pipeline_status
  5. Persists observability_metrics to DB
  6. Runs BOTH the rule-based AND statistical anomaly detectors
  7. Persists anomalies + generates alert rows
  8. Writes a lineage_event for the processing stage

Run this continuously alongside the API and simulator:
    python processing/runner.py

It is designed to be fault-tolerant: a DB failure in one window
does NOT stop processing — it logs the error and continues.
"""
import sys
import time
import uuid
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import (
    PIPELINE_ID,
    SOURCE_ID,
    SCHEMA_VERSION,
    PROCESSING_WINDOW_SECONDS,
)
from config.supabase_client import get_client
from observability.engine import ObservabilityEngine
from health_engine.health import HealthEngine
from anomaly_detection.detector import AnomalyDetector
from anomaly_detection.statistical_detector import StatisticalAnomalyDetector

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("processing.runner")

# ── History buffer size for statistical detection ─────────────────────────────
HISTORY_WINDOW_COUNT = 20  # use last 20 windows (~10 minutes at 30s intervals)


# ─────────────────────────────────────────────────────────────────────────────
# Helper: count duplicates in a batch of records
# ─────────────────────────────────────────────────────────────────────────────
def _count_duplicates(records: list[dict]) -> int:
    """
    A duplicate is a record with the same (vehicle_id, timestamp) pair.
    We use the raw_payload to check the original timestamp.
    """
    seen: set[tuple] = set()
    dupes = 0
    for r in records:
        raw = r.get("raw_payload") or r
        key = (raw.get("vehicle_id", r.get("vehicle_id")), raw.get("timestamp", r.get("timestamp")))
        if key in seen:
            dupes += 1
        else:
            seen.add(key)
    return dupes


# ─────────────────────────────────────────────────────────────────────────────
# Helper: count null/missing field occurrences across required fields
# ─────────────────────────────────────────────────────────────────────────────
def _count_nulls(records: list[dict], required_fields: list[str]) -> int:
    """Count total missing/null field occurrences across all records."""
    null_count = 0
    for r in records:
        raw = r.get("raw_payload") or r
        for field in required_fields:
            if raw.get(field) is None:
                null_count += 1
    return null_count


# ─────────────────────────────────────────────────────────────────────────────
# Main processing window function
# ─────────────────────────────────────────────────────────────────────────────
def run_window(
    obs_engine: ObservabilityEngine,
    health_engine: HealthEngine,
    rule_detector: AnomalyDetector,
    stat_detector: StatisticalAnomalyDetector,
) -> None:
    """Execute one processing window cycle."""
    client = get_client()
    window_end = datetime.now(timezone.utc)
    window_start = window_end - timedelta(seconds=PROCESSING_WINDOW_SECONDS)
    tick_start_mono = time.monotonic()

    log.info(
        "Processing window: %s → %s",
        window_start.strftime("%H:%M:%S"),
        window_end.strftime("%H:%M:%S"),
    )

    # ── Step 1: Fetch records in this window ──────────────────────────────────
    try:
        resp = (
            client.table("data_records")
            .select("*")
            .gte("received_at", window_start.isoformat())
            .lte("received_at", window_end.isoformat())
            .execute()
        )
        records: list[dict] = resp.data or []
    except Exception as e:
        log.error("Failed to fetch data_records: %s", e)
        return

    log.info("  Records in window: %d", len(records))

    # ── Step 2: Compute pipeline_metrics ─────────────────────────────────────
    from config.settings import REQUIRED_FIELDS
    record_count   = len(records)
    invalid_count  = sum(1 for r in records if not r.get("is_valid", True))
    duplicate_count = _count_duplicates(records)
    null_count     = _count_nulls(records, REQUIRED_FIELDS)
    processing_latency_ms = (time.monotonic() - tick_start_mono) * 1000

    pipeline_metrics = {
        "pipeline_id":         PIPELINE_ID,
        "window_start":        window_start.isoformat(),
        "window_end":          window_end.isoformat(),
        "record_count":        record_count,
        "invalid_count":       invalid_count,
        "duplicate_count":     duplicate_count,
        "null_count":          null_count,
        "processing_latency":  round(processing_latency_ms, 2),
    }

    try:
        client.table("pipeline_metrics").insert(pipeline_metrics).execute()
        log.info(
            "  Metrics: total=%d invalid=%d dupes=%d nulls=%d latency=%.1fms",
            record_count, invalid_count, duplicate_count, null_count, processing_latency_ms,
        )
    except Exception as e:
        log.error("Failed to insert pipeline_metrics: %s", e)
        # Continue — don't abort the window

    # ── Step 3: Score five pillars ────────────────────────────────────────────
    pillar_scores = obs_engine.score(
        records=records,
        pipeline_metrics=pipeline_metrics,
        window_start=window_start,
        window_end=window_end,
    )
    log.info(
        "  Pillars: F=%.1f V=%.1f Sc=%.1f Q=%.1f L=%.1f",
        pillar_scores["freshness"],
        pillar_scores["volume"],
        pillar_scores["schema"],
        pillar_scores["quality"],
        pillar_scores["lineage"],
    )

    # ── Step 4: Compute overall health ───────────────────────────────────────
    health = health_engine.compute(pillar_scores)
    overall_score   = health["overall_score"]
    pipeline_status = health["status"]
    log.info("  Overall: %.1f → %s", overall_score, pipeline_status)

    # ── Step 5: Persist observability_metrics ─────────────────────────────────
    obs_row = {
        "pipeline_id":     PIPELINE_ID,
        "timestamp":       window_end.isoformat(),
        "freshness_score": pillar_scores["freshness"],
        "volume_score":    pillar_scores["volume"],
        "schema_score":    pillar_scores["schema"],
        "quality_score":   pillar_scores["quality"],
        "lineage_score":   pillar_scores["lineage"],
        "overall_score":   overall_score,
        "pipeline_status": pipeline_status,
    }
    try:
        client.table("observability_metrics").insert(obs_row).execute()
    except Exception as e:
        log.error("Failed to insert observability_metrics: %s", e)

    # ── Step 6a: Rule-based anomaly detection ─────────────────────────────────
    rule_anomalies = rule_detector.detect(
        pillar_scores=pillar_scores,
        pipeline_metrics=pipeline_metrics,
        records=records,
    )

    # ── Step 6b: Statistical anomaly detection (requires history) ─────────────
    try:
        hist_resp = (
            client.table("pipeline_metrics")
            .select("record_count,invalid_count,duplicate_count,null_count,processing_latency")
            .eq("pipeline_id", PIPELINE_ID)
            .order("window_start", desc=True)
            .limit(HISTORY_WINDOW_COUNT)
            .execute()
        )
        history_windows = list(reversed(hist_resp.data or []))  # oldest first
    except Exception as e:
        log.warning("Could not fetch history for statistical detection: %s", e)
        history_windows = []

    stat_anomalies = stat_detector.detect(
        current_metrics=pipeline_metrics,
        history_windows=history_windows,
        pillar_scores=pillar_scores,
    )

    # Merge both anomaly lists
    all_anomalies = rule_anomalies + stat_anomalies

    # ── Step 7: Persist anomalies + alerts ───────────────────────────────────
    if all_anomalies:
        log.info("  Anomalies detected: %d (rule=%d, statistical=%d)",
                 len(all_anomalies), len(rule_anomalies), len(stat_anomalies))
        try:
            anom_resp = client.table("anomalies").insert(all_anomalies).execute()
            inserted_anomalies = anom_resp.data or []

            # Generate alert for each anomaly
            alert_rows = []
            for anom in inserted_anomalies:
                alert_rows.append({
                    "anomaly_id": anom.get("id"),
                    "severity":   anom.get("severity"),
                    "status":     "OPEN",
                    "message":    anom.get("message", ""),
                })

            if alert_rows:
                client.table("alerts").insert(alert_rows).execute()
                log.info("  Alerts generated: %d", len(alert_rows))

        except Exception as e:
            log.error("Failed to insert anomalies/alerts: %s", e)
    else:
        log.info("  No anomalies detected — pipeline healthy.")

    # ── Step 8: Write process-stage lineage event ─────────────────────────────
    try:
        lineage_row = {
            "source":         SOURCE_ID,
            "pipeline_stage": "process",
            "schema_version": SCHEMA_VERSION,
            "timestamp":      window_end.isoformat(),
        }
        client.table("lineage_events").insert(lineage_row).execute()
    except Exception as e:
        log.warning("Failed to write process lineage event: %s", e)

    elapsed = (time.monotonic() - tick_start_mono) * 1000
    log.info("  Window complete in %.0fms", elapsed)


# ─────────────────────────────────────────────────────────────────────────────
# Entry point — continuous loop
# ─────────────────────────────────────────────────────────────────────────────
def main():
    log.info("=" * 60)
    log.info("Processing Runner started")
    log.info("  Pipeline:         %s", PIPELINE_ID)
    log.info("  Window interval:  %ds", PROCESSING_WINDOW_SECONDS)
    log.info("  History windows:  %d", HISTORY_WINDOW_COUNT)
    log.info("=" * 60)

    obs_engine    = ObservabilityEngine()
    health_engine = HealthEngine()
    rule_detector = AnomalyDetector()
    stat_detector = StatisticalAnomalyDetector()

    while True:
        try:
            run_window(obs_engine, health_engine, rule_detector, stat_detector)
        except KeyboardInterrupt:
            log.info("Runner stopped by user.")
            break
        except Exception as e:
            log.error("Unexpected error in processing window: %s", e, exc_info=True)

        log.info("  Sleeping %ds until next window...", PROCESSING_WINDOW_SECONDS)
        time.sleep(PROCESSING_WINDOW_SECONDS)


if __name__ == "__main__":
    main()
