"""
tests/test_chaos.py
Layer 10 — Chaos Testing Harness

Runs test scenarios T1–T7, measures detection accuracy, and prints a
report.  Requires the full pipeline (API + processor) to be running.

Usage:
    python tests/test_chaos.py

The script:
  1. Resets anomaly/alert counters in Supabase (optional, see RESET flag)
  2. For each scenario, sends N injected records
  3. Waits for the processor to run
  4. Checks how many anomalies were detected
  5. Prints a summary table
"""
import sys
import time
import httpx
import argparse
from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import SIMULATOR_INGEST_URL, PROCESSING_WINDOW_SECONDS, PIPELINE_ID
from config.supabase_client import get_client

# ── Test scenarios ────────────────────────────────────────────────────────────
SCENARIOS = [
    {
        "id":          "T1",
        "name":        "Stop feed (stale data)",
        "pillar":      "freshness",
        "description": "Send records with timestamps from the past (10min old)",
    },
    {
        "id":          "T2",
        "name":        "Volume drop",
        "pillar":      "volume",
        "description": "Send only 2 records instead of the expected 50",
    },
    {
        "id":          "T3",
        "name":        "Missing field",
        "pillar":      "schema",
        "description": "Send records with 'speed' field removed",
    },
    {
        "id":          "T4",
        "name":        "Renamed field (schema drift)",
        "pillar":      "schema",
        "description": "Send records where 'speed' is renamed to 'velocity'",
    },
    {
        "id":          "T5",
        "name":        "Invalid values",
        "pillar":      "quality",
        "description": "Send records with speed=-900 (out of range)",
    },
    {
        "id":          "T6",
        "name":        "Duplicate records",
        "pillar":      "quality",
        "description": "Send exact duplicate records for the same vehicle",
    },
    {
        "id":          "T7",
        "name":        "Multiple failures",
        "pillar":      "multiple",
        "description": "Combine T1 + T3 + T5 injections simultaneously",
    },
]

RECORDS_PER_SCENARIO = 10  # normal records in each test batch
BASE_VEHICLE = "VH001"


# ── Record builders ────────────────────────────────────────────────────────────
def _normal_record(vehicle_id: str = BASE_VEHICLE) -> dict:
    import random
    return {
        "vehicle_id":     vehicle_id,
        "timestamp":      datetime.now(timezone.utc).isoformat(),
        "speed":          round(random.uniform(20, 100), 2),
        "latitude":       round(20.5 + random.uniform(-1, 1), 6),
        "longitude":      round(79.0 + random.uniform(-1, 1), 6),
        "schema_version": "1.0",
    }


def _build_records(scenario_id: str) -> list[dict]:
    import random
    if scenario_id == "T1":
        records = [_normal_record(f"VH{str(i).zfill(3)}") for i in range(1, RECORDS_PER_SCENARIO + 1)]
        for r in records:
            r["timestamp"] = "2020-01-01T00:00:00+00:00"
        return records

    if scenario_id == "T2":
        return [_normal_record("VH001"), _normal_record("VH002")]

    if scenario_id == "T3":
        records = [_normal_record(f"VH{str(i).zfill(3)}") for i in range(1, RECORDS_PER_SCENARIO + 1)]
        for r in records:
            r.pop("speed", None)
        return records

    if scenario_id == "T4":
        records = [_normal_record(f"VH{str(i).zfill(3)}") for i in range(1, RECORDS_PER_SCENARIO + 1)]
        for r in records:
            r["velocity"] = r.pop("speed")
        return records

    if scenario_id == "T5":
        records = [_normal_record(f"VH{str(i).zfill(3)}") for i in range(1, RECORDS_PER_SCENARIO + 1)]
        for r in records:
            r["speed"] = -900.0
        return records

    if scenario_id == "T6":
        base = _normal_record("VH001")
        return [base.copy() for _ in range(RECORDS_PER_SCENARIO)]

    if scenario_id == "T7":
        stale   = _normal_record("VH001")
        stale["timestamp"] = "2020-01-01T00:00:00+00:00"
        missing = _normal_record("VH002")
        missing.pop("speed", None)
        invalid = _normal_record("VH003")
        invalid["speed"] = -900.0
        normals = [_normal_record(f"VH{str(i).zfill(3)}") for i in range(4, RECORDS_PER_SCENARIO + 1)]
        return [stale, missing, invalid] + normals

    return [_normal_record(f"VH{str(i).zfill(3)}") for i in range(1, RECORDS_PER_SCENARIO + 1)]


# ── Send records ───────────────────────────────────────────────────────────────
def _send_records(records: list[dict]) -> tuple[int, int]:
    """Returns (sent_ok, sent_err)."""
    ok = err = 0
    for r in records:
        try:
            resp = httpx.post(SIMULATOR_INGEST_URL, json=r, timeout=5.0)
            if resp.status_code == 200:
                ok += 1
            else:
                err += 1
        except Exception:
            err += 1
    return ok, err


# ── Wait for processing ────────────────────────────────────────────────────────
def _count_anomalies_for_pillar(pillar: str, after: str) -> int:
    """Count anomalies for a given pillar after a given timestamp."""
    try:
        client = get_client()
        q = (
            client.table("anomalies")
            .select("id")
            .eq("pipeline_id", PIPELINE_ID)
            .gte("detected_at", after)
        )
        if pillar != "multiple":
            q = q.eq("pillar", pillar)
        resp = q.execute()
        return len(resp.data or [])
    except Exception as e:
        print(f"  [ERROR] DB query failed: {e}")
        return 0


# ═══════════════════════════════════════════════════════════════════════════
# Main test runner
# ═══════════════════════════════════════════════════════════════════════════

def run_chaos_tests():
    print("\n" + "=" * 65)
    print("  DATA OBSERVABILITY — CHAOS TEST HARNESS")
    print("=" * 65)
    print(f"  Ingest URL:  {SIMULATOR_INGEST_URL}")
    print(f"  Window:      {PROCESSING_WINDOW_SECONDS}s")
    print(f"  Records/scenario: {RECORDS_PER_SCENARIO}")
    print("=" * 65 + "\n")

    results = []

    for scenario in SCENARIOS:
        sid   = scenario["id"]
        name  = scenario["name"]
        pillar = scenario["pillar"]

        print(f"▶ {sid}: {name}")
        print(f"   {scenario['description']}")

        # Mark time before sending
        before_ts = datetime.now(timezone.utc).isoformat()

        # Send injected records
        records = _build_records(sid)
        ok, err = _send_records(records)
        print(f"   → Sent {ok} records (errors: {err})")

        # Wait for next processor cycle (+5s buffer)
        wait = PROCESSING_WINDOW_SECONDS + 5
        print(f"   ⏳ Waiting {wait}s for processor...")
        time.sleep(wait)

        # Check detections
        detected = _count_anomalies_for_pillar(pillar, before_ts)
        result = "✅ DETECTED" if detected > 0 else "❌ MISSED"
        print(f"   {result} — {detected} anomalies found for pillar '{pillar}'\n")

        results.append({
            "scenario": sid,
            "name":     name,
            "pillar":   pillar,
            "injected": len(records),
            "detected": detected,
            "result":   "DETECTED" if detected > 0 else "MISSED",
        })

    # ── Summary ────────────────────────────────────────────────────────────────
    print("\n" + "=" * 65)
    print("  RESULTS SUMMARY")
    print("=" * 65)
    print(f"  {'ID':<5}  {'Name':<30}  {'Pillar':<12}  {'Result'}")
    print("  " + "-" * 60)
    for r in results:
        emoji = "✅" if r["result"] == "DETECTED" else "❌"
        print(f"  {r['scenario']:<5}  {r['name']:<30}  {r['pillar']:<12}  {emoji} {r['result']}")

    total     = len(results)
    detected  = sum(1 for r in results if r["result"] == "DETECTED")
    missed    = total - detected
    accuracy  = 100.0 * detected / total if total else 0

    print("\n" + "=" * 65)
    print(f"  Total scenarios:   {total}")
    print(f"  Detected:          {detected}")
    print(f"  Missed:            {missed}")
    print(f"  Detection Accuracy: {accuracy:.1f}%")
    print("=" * 65 + "\n")


if __name__ == "__main__":
    run_chaos_tests()
