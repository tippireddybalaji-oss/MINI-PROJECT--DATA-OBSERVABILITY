"""
processing/processor.py
Layer 3 — Processing Layer

Runs on a scheduled basis (every PROCESSING_WINDOW_SECONDS).
For each window it:
  1. Queries recent data_records from Supabase
  2. Computes raw pipeline metrics (counts, latency)
  3. Calls the Observability Engine to score the five pillars
  4. Calls Anomaly Detection
  5. Calls the Health + Alert Engine
  6. Stores results back to Supabase

Run standalone:
    python processing/processor.py
"""

import asyncio
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import PROCESSING_WINDOW_SECONDS, PIPELINE_ID
from config.supabase_client import get_client
from observability.engine import ObservabilityEngine
from anomaly_detection.detector import AnomalyDetector
from health_engine.health import HealthEngine
from health_engine.alert import AlertEngine


def compute_pipeline_metrics(records: list[dict], window_start: datetime, window_end: datetime) -> dict:
    """
    Compute raw pipeline_metrics from a list of data_record rows.
    """
    if not records:
        return {
            "pipeline_id": PIPELINE_ID,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "record_count": 0,
            "invalid_count": 0,
            "duplicate_count": 0,
            "null_count": 0,
            "processing_latency": 0.0,
        }

    record_count = len(records)

    # Invalid records (those flagged by ingestion)
    invalid_count = sum(1 for r in records if not r.get("is_valid", True))

    # Duplicate detection: same vehicle_id + timestamp
    seen = set()
    duplicate_count = 0
    for r in records:
        key = (r.get("vehicle_id"), r.get("timestamp"))
        if key in seen:
            duplicate_count += 1
        else:
            seen.add(key)

    # Null counts: any None in key fields
    null_count = 0
    for r in records:
        for field in ("speed", "latitude", "longitude"):
            if r.get(field) is None:
                null_count += 1

    # Processing latency: avg(received_at - timestamp) in ms
    latencies = []
    for r in records:
        try:
            ts = datetime.fromisoformat(r["timestamp"])
            recv = datetime.fromisoformat(r["received_at"])
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if recv.tzinfo is None:
                recv = recv.replace(tzinfo=timezone.utc)
            latencies.append((recv - ts).total_seconds() * 1000)
        except Exception:
            pass

    avg_latency = sum(latencies) / len(latencies) if latencies else 0.0

    return {
        "pipeline_id": PIPELINE_ID,
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
        "record_count": record_count,
        "invalid_count": invalid_count,
        "duplicate_count": duplicate_count,
        "null_count": null_count,
        "processing_latency": round(avg_latency, 2),
    }


def run_processing_cycle():
    """Execute one full processing cycle."""
    client = get_client()
    cycle_start = time.monotonic()

    window_end = datetime.now(timezone.utc)
    window_start = window_end - timedelta(seconds=PROCESSING_WINDOW_SECONDS)

    print(f"\n[Processor] Window {window_start.strftime('%H:%M:%S')} → {window_end.strftime('%H:%M:%S')}")

    # ── 1. Fetch records in window ──────────────────────────────────────────
    try:
        resp = (
            client.table("data_records")
            .select("*")
            .gte("received_at", window_start.isoformat())
            .lte("received_at", window_end.isoformat())
            .execute()
        )
        records = resp.data or []
    except Exception as e:
        print(f"[Processor] ERROR fetching records: {e}")
        return

    print(f"[Processor] Found {len(records)} records in window")

    # ── 2. Pipeline metrics ─────────────────────────────────────────────────
    pipeline_metrics = compute_pipeline_metrics(records, window_start, window_end)
    try:
        client.table("pipeline_metrics").insert(pipeline_metrics).execute()
    except Exception as e:
        print(f"[Processor] ERROR saving pipeline_metrics: {e}")

    # ── 3. Observability five pillars ───────────────────────────────────────
    obs_engine = ObservabilityEngine()
    pillar_scores = obs_engine.score(records, pipeline_metrics, window_start, window_end)

    # ── 4. Anomaly detection ────────────────────────────────────────────────
    detector = AnomalyDetector()
    anomalies = detector.detect(pillar_scores, pipeline_metrics, records)

    # Save anomalies
    saved_anomaly_ids = []
    for anomaly in anomalies:
        try:
            r = client.table("anomalies").insert(anomaly).execute()
            if r.data:
                saved_anomaly_ids.append(r.data[0]["id"])
        except Exception as e:
            print(f"[Processor] ERROR saving anomaly: {e}")

    # ── 5. Health + Alert Engine ────────────────────────────────────────────
    health_engine = HealthEngine()
    health_result = health_engine.compute(pillar_scores)

    obs_row = {
        "pipeline_id": PIPELINE_ID,
        "timestamp": window_end.isoformat(),
        **{f"{k}_score": v for k, v in pillar_scores.items()},
        "overall_score": health_result["overall_score"],
        "pipeline_status": health_result["status"],
    }
    try:
        client.table("observability_metrics").insert(obs_row).execute()
    except Exception as e:
        print(f"[Processor] ERROR saving observability_metrics: {e}")

    # Generate alerts from new anomalies
    alert_engine = AlertEngine()
    for i, anomaly in enumerate(anomalies):
        alert = alert_engine.create_alert(anomaly)
        if i < len(saved_anomaly_ids):
            alert["anomaly_id"] = saved_anomaly_ids[i]
        try:
            client.table("alerts").insert(alert).execute()
        except Exception as e:
            print(f"[Processor] ERROR saving alert: {e}")

    elapsed = time.monotonic() - cycle_start
    print(
        f"[Processor] Done in {elapsed:.2f}s | "
        f"overall={health_result['overall_score']:.1f} "
        f"status={health_result['status']} | "
        f"anomalies={len(anomalies)}"
    )


def main():
    """Run the processor on a schedule (every PROCESSING_WINDOW_SECONDS)."""
    print(f"[Processor] Starting — window={PROCESSING_WINDOW_SECONDS}s")
    while True:
        try:
            run_processing_cycle()
        except Exception as e:
            print(f"[Processor] Unhandled error: {e}")
        time.sleep(PROCESSING_WINDOW_SECONDS)


if __name__ == "__main__":
    main()
