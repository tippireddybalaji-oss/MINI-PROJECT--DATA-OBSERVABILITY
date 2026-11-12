"""
api/main.py
Layer 8 — FastAPI Backend  (Enhanced)

Endpoints:
  POST   /api/v1/ingest                       → validate + store one record
  POST   /api/v1/ingest/batch                  → validate + store many records
  GET    /api/v1/pipeline/status               → latest health + pillar scores
  GET    /api/v1/dashboard/overview            → aggregated dashboard summary
  GET    /api/v1/metrics                       → recent observability_metrics rows
  GET    /api/v1/metrics/history               → pillar trend data for charting
  GET    /api/v1/anomalies                     → recent anomalies
  GET    /api/v1/alerts                        → recent alerts
  PATCH  /api/v1/alerts/{id}/acknowledge       → mark alert acknowledged
  GET    /api/v1/quality/summary               → data quality breakdown
  GET    /health                               → liveness + DB connectivity

Run:
    uvicorn api.main:app --reload --host 0.0.0.0 --port 8000
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from config.settings import PIPELINE_ID, SOURCE_ID, SCHEMA_VERSION
from config.supabase_client import get_client
from ingestion.validator import validate_record, normalise_record

# ─────────────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="Data Observability API",
    description="Backend for the Data Observability & Pipeline Health Monitoring System",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ═══════════════════════════════════════════════════════════════════════════
# POST /api/v1/ingest
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/api/v1/ingest", status_code=200)
async def ingest(request: Request):
    """
    Receive a raw vehicle record from the simulator.
    Validates, normalises, and stores it. Always returns 200 so the
    simulator knows the HTTP call succeeded — validity is tracked in the DB.
    """
    payload: dict = await request.json()
    is_valid, issues = validate_record(payload)
    normalised = normalise_record(payload)

    record_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()

    row = {
        "id":             record_id,
        "source_id":      SOURCE_ID,
        "vehicle_id":     normalised.get("vehicle_id", "UNKNOWN"),
        "timestamp":      normalised.get("timestamp", now),
        "speed":          normalised.get("speed"),
        "latitude":       normalised.get("latitude"),
        "longitude":      normalised.get("longitude"),
        "received_at":    now,
        "schema_version": normalised.get("schema_version", SCHEMA_VERSION),
        "is_valid":       is_valid,
        "raw_payload":    payload,
    }

    try:
        client = get_client()
        client.table("data_records").insert(row).execute()

        # Lineage event
        lineage_row = {
            "record_id":      record_id,
            "source":         SOURCE_ID,
            "pipeline_stage": "ingest",
            "schema_version": normalised.get("schema_version", SCHEMA_VERSION),
            "timestamp":      now,
        }
        client.table("lineage_events").insert(lineage_row).execute()

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"DB write failed: {e}")

    return {
        "record_id": record_id,
        "valid":     is_valid,
        "issues":    issues,
        "message":   "stored" if is_valid else "stored with issues",
    }


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/pipeline/status
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/pipeline/status")
def pipeline_status():
    """Return the latest health score and pillar breakdown."""
    try:
        client = get_client()
        resp = (
            client.table("observability_metrics")
            .select("*")
            .eq("pipeline_id", PIPELINE_ID)
            .order("timestamp", desc=True)
            .limit(1)
            .execute()
        )
        rows = resp.data or []
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    if not rows:
        return {
            "pipeline_id": PIPELINE_ID,
            "status": "NO_DATA",
            "overall_score": None,
            "pillars": {},
            "timestamp": None,
        }

    row = rows[0]
    return {
        "pipeline_id": PIPELINE_ID,
        "status":      row.get("pipeline_status", "UNKNOWN"),
        "overall_score": row.get("overall_score"),
        "pillars": {
            "freshness": row.get("freshness_score"),
            "volume":    row.get("volume_score"),
            "schema":    row.get("schema_score"),
            "quality":   row.get("quality_score"),
            "lineage":   row.get("lineage_score"),
        },
        "timestamp": row.get("timestamp"),
    }


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/dashboard/overview
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/dashboard/overview")
def dashboard_overview():
    """
    Aggregated overview for the dashboard:
    latest health, open alert counts by severity, recent anomaly count.
    """
    try:
        client = get_client()

        # Latest health
        health_resp = (
            client.table("observability_metrics")
            .select("*")
            .eq("pipeline_id", PIPELINE_ID)
            .order("timestamp", desc=True)
            .limit(1)
            .execute()
        )
        health_rows = health_resp.data or []

        # Open alerts summary
        alerts_resp = (
            client.table("alerts")
            .select("severity")
            .eq("status", "OPEN")
            .execute()
        )
        open_alerts = alerts_resp.data or []
        alert_counts = {"INFO": 0, "WARNING": 0, "CRITICAL": 0}
        for a in open_alerts:
            sev = a.get("severity", "INFO")
            alert_counts[sev] = alert_counts.get(sev, 0) + 1

        # Recent anomaly count (last 24h)
        anomalies_resp = (
            client.table("anomalies")
            .select("id, severity")
            .eq("pipeline_id", PIPELINE_ID)
            .execute()
        )
        anomaly_count = len(anomalies_resp.data or [])

        # Total records ingested
        records_resp = client.table("data_records").select("id", count="exact").execute()
        total_records = records_resp.count or 0

    except Exception as e:
        err_str = str(e)
        if "PGRST205" in err_str or "schema cache" in err_str:
            return {
                "tables_ready": False,
                "status": "SCHEMA_PENDING",
                "overall_score": None,
                "pillars": {
                    "freshness": None,
                    "volume": None,
                    "schema": None,
                    "quality": None,
                    "lineage": None,
                },
                "open_alerts": {"INFO": 0, "WARNING": 0, "CRITICAL": 0},
                "recent_anomalies": 0,
                "total_records": 0,
                "last_updated": None,
                "message": "Database tables have not been created yet in Supabase.",
            }
        raise HTTPException(status_code=500, detail=str(e))

    if not health_rows:
        return {
            "tables_ready": True,
            "status": "NO_DATA",
            "overall_score": None,
            "pillars": {},
            "open_alerts": alert_counts,
            "recent_anomalies": anomaly_count,
            "total_records": total_records,
            "last_updated": None,
        }

    row = health_rows[0]
    return {
        "tables_ready":   True,
        "status":        row.get("pipeline_status"),
        "overall_score": row.get("overall_score"),
        "pillars": {
            "freshness": row.get("freshness_score"),
            "volume":    row.get("volume_score"),
            "schema":    row.get("schema_score"),
            "quality":   row.get("quality_score"),
            "lineage":   row.get("lineage_score"),
        },
        "open_alerts":       alert_counts,
        "recent_anomalies":  anomaly_count,
        "total_records":     total_records,
        "last_updated":      row.get("timestamp"),
    }


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/metrics
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/metrics")
def get_metrics(limit: int = 50):
    """Return the most recent observability_metrics rows."""
    try:
        client = get_client()
        resp = (
            client.table("observability_metrics")
            .select("*")
            .eq("pipeline_id", PIPELINE_ID)
            .order("timestamp", desc=True)
            .limit(limit)
            .execute()
        )
        return {"data": resp.data or [], "count": len(resp.data or [])}
    except Exception as e:
        if "PGRST205" in str(e) or "schema cache" in str(e):
            return {"data": [], "count": 0}
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/anomalies
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/anomalies")
def get_anomalies(limit: int = 50, severity: Optional[str] = None):
    """Return recent anomalies, optionally filtered by severity."""
    try:
        client = get_client()
        q = (
            client.table("anomalies")
            .select("*")
            .eq("pipeline_id", PIPELINE_ID)
            .order("detected_at", desc=True)
            .limit(limit)
        )
        if severity:
            q = q.eq("severity", severity.upper())
        resp = q.execute()
        return {"data": resp.data or [], "count": len(resp.data or [])}
    except Exception as e:
        if "PGRST205" in str(e) or "schema cache" in str(e):
            return {"data": [], "count": 0}
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/alerts
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/alerts")
def get_alerts(limit: int = 50, status_filter: Optional[str] = None):
    """Return recent alerts."""
    try:
        client = get_client()
        q = (
            client.table("alerts")
            .select("*")
            .order("created_at", desc=True)
            .limit(limit)
        )
        if status_filter:
            q = q.eq("status", status_filter.upper())
        resp = q.execute()
        return {"data": resp.data or [], "count": len(resp.data or [])}
    except Exception as e:
        if "PGRST205" in str(e) or "schema cache" in str(e):
            return {"data": [], "count": 0}
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# PATCH /api/v1/alerts/{alert_id}/acknowledge
# ═══════════════════════════════════════════════════════════════════════════
@app.patch("/api/v1/alerts/{alert_id}/acknowledge")
def acknowledge_alert(alert_id: str):
    """Mark an alert as ACKNOWLEDGED."""
    try:
        client = get_client()
        now = datetime.now(timezone.utc).isoformat()
        resp = (
            client.table("alerts")
            .update({"status": "ACKNOWLEDGED", "acknowledged_at": now})
            .eq("id", alert_id)
            .execute()
        )
        if not resp.data:
            raise HTTPException(status_code=404, detail="Alert not found")
        return {"message": "Alert acknowledged", "id": alert_id}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# POST /api/v1/ingest/batch  — HIGH-THROUGHPUT BATCH INGEST
# ═══════════════════════════════════════════════════════════════════════════
@app.post("/api/v1/ingest/batch", status_code=200)
async def ingest_batch(request: Request):
    """
    Receive a JSON array of vehicle records.
    Each record is validated and stored in a single bulk insert.
    Returns per-record results.

    Example body:
        [{"vehicle_id": "VH001", ...}, {"vehicle_id": "VH002", ...}]
    """
    try:
        payload: list = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Body must be a JSON array.")

    if not isinstance(payload, list):
        raise HTTPException(status_code=400, detail="Expected a JSON array of records.")

    if len(payload) > 500:
        raise HTTPException(status_code=400, detail="Batch size exceeds maximum of 500 records.")

    results = []
    record_rows = []
    lineage_rows = []
    now = datetime.now(timezone.utc).isoformat()

    for item in payload:
        if not isinstance(item, dict):
            results.append({"record_id": None, "valid": False, "issues": ["INVALID_RECORD:not_a_json_object"], "message": "skipped"})
            continue

        is_valid, issues = validate_record(item)
        normalised = normalise_record(item)
        record_id = str(uuid.uuid4())

        record_rows.append({
            "id":             record_id,
            "source_id":      SOURCE_ID,
            "vehicle_id":     normalised.get("vehicle_id", "UNKNOWN"),
            "timestamp":      normalised.get("timestamp", now),
            "speed":          normalised.get("speed"),
            "latitude":       normalised.get("latitude"),
            "longitude":      normalised.get("longitude"),
            "received_at":    now,
            "schema_version": normalised.get("schema_version", SCHEMA_VERSION),
            "is_valid":       is_valid,
            "raw_payload":    item,
        })

        lineage_rows.append({
            "record_id":      record_id,
            "source":         SOURCE_ID,
            "pipeline_stage": "ingest",
            "schema_version": normalised.get("schema_version", SCHEMA_VERSION),
            "timestamp":      now,
        })

        results.append({
            "record_id": record_id,
            "valid":     is_valid,
            "issues":    issues,
            "message":   "stored" if is_valid else "stored with issues",
        })

    # Bulk insert — far more efficient than N individual inserts
    try:
        client = get_client()
        if record_rows:
            client.table("data_records").insert(record_rows).execute()
        if lineage_rows:
            client.table("lineage_events").insert(lineage_rows).execute()
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Bulk DB write failed: {e}")

    valid_count   = sum(1 for r in results if r["valid"])
    invalid_count = len(results) - valid_count

    return {
        "total":         len(results),
        "valid_count":   valid_count,
        "invalid_count": invalid_count,
        "results":       results,
    }


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/metrics/history  — PILLAR TREND DATA
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/metrics/history")
def get_metrics_history(limit: int = 100, hours: int = 24):
    """
    Return pillar score history for the last N hours.
    Optimised for dashboard time-series charts.
    """
    try:
        from datetime import timedelta
        since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        client = get_client()
        resp = (
            client.table("observability_metrics")
            .select("timestamp,freshness_score,volume_score,schema_score,quality_score,lineage_score,overall_score,pipeline_status")
            .eq("pipeline_id", PIPELINE_ID)
            .gte("timestamp", since)
            .order("timestamp", desc=False)
            .limit(limit)
            .execute()
        )
        data = resp.data or []
        return {
            "pipeline_id": PIPELINE_ID,
            "hours":       hours,
            "count":       len(data),
            "data":        data,
        }
    except Exception as e:
        if "PGRST205" in str(e) or "schema cache" in str(e):
            return {"pipeline_id": PIPELINE_ID, "hours": hours, "count": 0, "data": []}
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/quality/summary  — DATA QUALITY BREAKDOWN
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/quality/summary")
def quality_summary(hours: int = 1):
    """
    Aggregate data quality stats for the last N hours.
    Shows breakdown of invalid, duplicate, and null counts.
    """
    try:
        from datetime import timedelta
        since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        client = get_client()

        # Total vs valid records
        total_resp = (
            client.table("data_records")
            .select("id,is_valid", count="exact")
            .gte("received_at", since)
            .execute()
        )
        records = total_resp.data or []
        total     = len(records)
        valid     = sum(1 for r in records if r.get("is_valid", True))
        invalid   = total - valid
        valid_pct = round((valid / total * 100) if total > 0 else 100.0, 1)

        # Anomaly breakdown by type
        anom_resp = (
            client.table("anomalies")
            .select("type,severity")
            .eq("pipeline_id", PIPELINE_ID)
            .gte("detected_at", since)
            .execute()
        )
        anomalies = anom_resp.data or []
        by_type: dict[str, int] = {}
        by_severity: dict[str, int] = {"INFO": 0, "WARNING": 0, "CRITICAL": 0}
        for a in anomalies:
            t = a.get("type", "UNKNOWN")
            by_type[t] = by_type.get(t, 0) + 1
            s = a.get("severity", "INFO")
            by_severity[s] = by_severity.get(s, 0) + 1

        return {
            "period_hours":  hours,
            "total_records": total,
            "valid_records":  valid,
            "invalid_records": invalid,
            "valid_pct":     valid_pct,
            "anomaly_count": len(anomalies),
            "anomalies_by_type":     by_type,
            "anomalies_by_severity": by_severity,
        }
    except Exception as e:
        if "PGRST205" in str(e) or "schema cache" in str(e):
            return {"period_hours": hours, "total_records": 0, "valid_records": 0,
                    "invalid_records": 0, "valid_pct": 100.0, "anomaly_count": 0,
                    "anomalies_by_type": {}, "anomalies_by_severity": {}}
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# GET /api/v1/records — Recent ingested records for inspector
# ═══════════════════════════════════════════════════════════════════════════
@app.get("/api/v1/records")
def get_records(limit: int = 20, is_valid: Optional[bool] = None):
    """Retrieve recent ingested telemetry records with optional validity filter."""
    try:
        client = get_client()
        query = client.table("data_records").select(
            "id, vehicle_id, timestamp, speed, latitude, longitude, received_at, schema_version, is_valid, raw_payload"
        )
        if is_valid is not None:
            query = query.eq("is_valid", is_valid)
        result = query.order("received_at", desc=True).limit(min(limit, 100)).execute()
        return {"data": result.data, "count": len(result.data)}
    except Exception as e:
        if "PGRST205" in str(e) or "schema cache" in str(e):
            return {"data": [], "count": 0}
        raise HTTPException(status_code=500, detail=str(e))


# ─────────────────────────────────────────────────────────────────────────────
# Health check — enhanced with DB connectivity probe
# ─────────────────────────────────────────────────────────────────────────────
@app.get("/health")
def health_check():
    """Liveness + DB connectivity probe."""
    db_ok = False
    db_error: Optional[str] = None
    try:
        client = get_client()
        client.table("data_records").select("id").limit(1).execute()
        db_ok = True
    except Exception as e:
        db_error = str(e)[:120]

    return {
        "status":  "ok" if db_ok else "degraded",
        "service": "data-observability-api",
        "db":      "connected" if db_ok else "error",
        "db_error": db_error,
    }
