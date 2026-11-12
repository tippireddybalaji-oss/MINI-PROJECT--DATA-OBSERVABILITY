"""
simulator/feed_simulator.py
Layer 1 — Feed Simulator

Generates realistic vehicle telemetry records and POSTs them to the
ingestion endpoint.  Supports two modes:
  • normal  — clean records at the configured interval
  • chaos   — injects controlled failures for testing

Usage:
    python simulator/feed_simulator.py --mode normal
    python simulator/feed_simulator.py --mode chaos --scenario stale
    python simulator/feed_simulator.py --mode chaos --scenario all
"""

import argparse
import asyncio
import json
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

import httpx

# ── allow running as a script from any cwd ─────────────────────────────────
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import (
    SIMULATOR_INTERVAL_SECONDS,
    SIMULATOR_INGEST_URL,
    SIMULATOR_VEHICLE_COUNT,
    SCHEMA_VERSION,
)

# ═══════════════════════════════════════════════════════════════════════════
# Vehicle fleet
# ═══════════════════════════════════════════════════════════════════════════
VEHICLES = [f"VH{str(i).zfill(3)}" for i in range(1, SIMULATOR_VEHICLE_COUNT + 1)]

# Bounding box: roughly India (for realistic coordinates)
LAT_CENTER, LAT_SPREAD = 20.5, 8.0
LON_CENTER, LON_SPREAD = 79.0, 10.0


# ═══════════════════════════════════════════════════════════════════════════
# Record generators
# ═══════════════════════════════════════════════════════════════════════════

def _normal_record(vehicle_id: str) -> dict:
    """Generate a clean, valid telemetry record."""
    return {
        "vehicle_id": vehicle_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "speed": round(random.uniform(0, 120), 2),
        "latitude": round(LAT_CENTER + random.uniform(-LAT_SPREAD, LAT_SPREAD), 6),
        "longitude": round(LON_CENTER + random.uniform(-LON_SPREAD, LON_SPREAD), 6),
        "schema_version": SCHEMA_VERSION,
    }


# ─── Chaos injection helpers ────────────────────────────────────────────────

def _inject_stale(record: dict) -> dict:
    """T1 — Stale data: timestamp is 10 minutes in the past."""
    record["timestamp"] = datetime(2020, 1, 1, tzinfo=timezone.utc).isoformat()
    return record


def _inject_low_volume() -> list[dict]:
    """T2 — Volume drop: return only 2 records instead of the usual batch."""
    return [_normal_record(VEHICLES[0]), _normal_record(VEHICLES[1])]


def _inject_missing_field(record: dict) -> dict:
    """T3 — Remove a required field."""
    record.pop("speed", None)
    return record


def _inject_renamed_field(record: dict) -> dict:
    """T4 — Rename a field (schema drift)."""
    record["velocity"] = record.pop("speed", 0)  # 'speed' → 'velocity'
    return record


def _inject_invalid_value(record: dict) -> dict:
    """T5 — Out-of-range value."""
    record["speed"] = round(random.choice([-900.0, 9999.0]), 2)
    return record


def _inject_duplicate(record: dict) -> dict:
    """T6 — Return the same record twice (handled by caller)."""
    return record


CHAOS_SCENARIOS = {
    "stale":         "T1 — Stop / stale timestamps",
    "low_volume":    "T2 — Dramatically reduce record count",
    "missing_field": "T3 — Remove a required field",
    "renamed_field": "T4 — Rename field (schema drift)",
    "invalid_value": "T5 — Inject out-of-range speed",
    "duplicate":     "T6 — Send duplicate records",
    "all":           "T7 — Randomly rotate through all failures",
}


# ═══════════════════════════════════════════════════════════════════════════
# Simulator engine
# ═══════════════════════════════════════════════════════════════════════════

class FeedSimulator:
    def __init__(self, mode: str = "normal", scenario: Optional[str] = None):
        self.mode = mode
        self.scenario = scenario
        self.running = False
        self._sent = 0
        self._errors = 0
        self._chaos_pool = [k for k in CHAOS_SCENARIOS if k != "all"]

    # ─── build a batch for one tick ─────────────────────────────────────────
    def _build_batch(self) -> list[dict]:
        if self.mode == "normal":
            return [_normal_record(v) for v in random.sample(VEHICLES, min(10, len(VEHICLES)))]

        # Chaos mode
        active_scenario = (
            random.choice(self._chaos_pool)
            if self.scenario == "all"
            else self.scenario
        )

        if active_scenario == "low_volume":
            return _inject_low_volume()

        # For all others, build a normal batch then mutate one record
        batch = [_normal_record(v) for v in random.sample(VEHICLES, min(10, len(VEHICLES)))]
        target_idx = random.randint(0, len(batch) - 1)

        if active_scenario == "stale":
            batch[target_idx] = _inject_stale(batch[target_idx])
        elif active_scenario == "missing_field":
            batch[target_idx] = _inject_missing_field(batch[target_idx])
        elif active_scenario == "renamed_field":
            batch[target_idx] = _inject_renamed_field(batch[target_idx])
        elif active_scenario == "invalid_value":
            batch[target_idx] = _inject_invalid_value(batch[target_idx])
        elif active_scenario == "duplicate":
            batch.append(batch[target_idx].copy())  # exact duplicate

        return batch

    # ─── send one batch ─────────────────────────────────────────────────────
    async def _send_batch(self, client: httpx.AsyncClient, records: list[dict]):
        for record in records:
            try:
                resp = await client.post(
                    SIMULATOR_INGEST_URL,
                    json=record,
                    timeout=5.0,
                )
                if resp.status_code == 200:
                    self._sent += 1
                else:
                    self._errors += 1
                    print(f"[WARN] Ingest rejected ({resp.status_code}): {resp.text[:120]}")
            except httpx.ConnectError:
                self._errors += 1
                print(f"[ERROR] Cannot connect to {SIMULATOR_INGEST_URL} — is the API running?")
            except Exception as exc:
                self._errors += 1
                print(f"[ERROR] Unexpected: {exc}")

    # ─── main loop ──────────────────────────────────────────────────────────
    async def run(self):
        self.running = True
        scenario_label = f" | scenario={self.scenario}" if self.scenario else ""
        print(f"[Simulator] Starting — mode={self.mode}{scenario_label}")
        print(f"[Simulator] Target: {SIMULATOR_INGEST_URL}")
        print(f"[Simulator] Interval: {SIMULATOR_INTERVAL_SECONDS}s  Vehicles: {len(VEHICLES)}")
        print("=" * 60)

        async with httpx.AsyncClient() as client:
            while self.running:
                tick_start = time.monotonic()
                batch = self._build_batch()
                await self._send_batch(client, batch)
                elapsed = time.monotonic() - tick_start

                print(
                    f"[{datetime.now().strftime('%H:%M:%S')}] "
                    f"sent={self._sent} errors={self._errors} "
                    f"batch={len(batch)} tick={elapsed:.2f}s"
                )

                sleep_for = max(0.0, SIMULATOR_INTERVAL_SECONDS - elapsed)
                await asyncio.sleep(sleep_for)

    def stop(self):
        self.running = False


# ═══════════════════════════════════════════════════════════════════════════
# CLI entry-point
# ═══════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(
        description="Data Observability — Feed Simulator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="\n".join(
            [f"  --scenario {k:15s}  {v}" for k, v in CHAOS_SCENARIOS.items()]
        ),
    )
    parser.add_argument(
        "--mode",
        choices=["normal", "chaos"],
        default="normal",
        help="Simulator mode",
    )
    parser.add_argument(
        "--scenario",
        choices=list(CHAOS_SCENARIOS.keys()),
        default="all",
        help="Chaos scenario to inject (only used in chaos mode)",
    )
    args = parser.parse_args()

    sim = FeedSimulator(mode=args.mode, scenario=args.scenario if args.mode == "chaos" else None)
    try:
        asyncio.run(sim.run())
    except KeyboardInterrupt:
        sim.stop()
        print(f"\n[Simulator] Stopped. Total sent={sim._sent}  errors={sim._errors}")


if __name__ == "__main__":
    main()
