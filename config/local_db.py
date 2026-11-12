"""
config/local_db.py
Local SQLite database client — drop-in replacement for Supabase
when the cloud project is paused or unreachable.

Provides the same .table().select/insert/update/eq/order/limit/execute()
chained API that the Supabase Python client uses, backed by SQLite.
"""
import sqlite3
import json
import uuid
import os
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock

DB_PATH = Path(__file__).parent.parent / "local_data.db"
_lock = Lock()


def _connect():
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _init_schema(conn):
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS data_records (
        id              TEXT PRIMARY KEY,
        source_id       TEXT NOT NULL DEFAULT 'feed-simulator',
        vehicle_id      TEXT NOT NULL,
        timestamp       TEXT NOT NULL,
        speed           REAL,
        latitude        REAL,
        longitude       REAL,
        received_at     TEXT NOT NULL,
        schema_version  TEXT NOT NULL DEFAULT '1.0',
        is_valid        INTEGER NOT NULL DEFAULT 1,
        raw_payload     TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_dr_received_at ON data_records(received_at DESC);
    CREATE INDEX IF NOT EXISTS idx_dr_vehicle_id  ON data_records(vehicle_id);

    CREATE TABLE IF NOT EXISTS pipeline_metrics (
        id                  TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
        pipeline_id         TEXT NOT NULL DEFAULT 'primary-pipeline',
        window_start        TEXT NOT NULL,
        window_end          TEXT NOT NULL,
        record_count        INTEGER NOT NULL DEFAULT 0,
        invalid_count       INTEGER NOT NULL DEFAULT 0,
        duplicate_count     INTEGER NOT NULL DEFAULT 0,
        null_count          INTEGER NOT NULL DEFAULT 0,
        processing_latency  REAL
    );
    CREATE INDEX IF NOT EXISTS idx_pm_window_start ON pipeline_metrics(window_start DESC);

    CREATE TABLE IF NOT EXISTS observability_metrics (
        id               TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
        pipeline_id      TEXT NOT NULL DEFAULT 'primary-pipeline',
        timestamp        TEXT NOT NULL,
        freshness_score  REAL NOT NULL,
        volume_score     REAL NOT NULL,
        schema_score     REAL NOT NULL,
        quality_score    REAL NOT NULL,
        lineage_score    REAL NOT NULL,
        overall_score    REAL NOT NULL,
        pipeline_status  TEXT NOT NULL DEFAULT 'HEALTHY'
    );
    CREATE INDEX IF NOT EXISTS idx_om_timestamp ON observability_metrics(timestamp DESC);

    CREATE TABLE IF NOT EXISTS anomalies (
        id              TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
        pipeline_id     TEXT NOT NULL DEFAULT 'primary-pipeline',
        detected_at     TEXT NOT NULL,
        type            TEXT NOT NULL,
        pillar          TEXT NOT NULL,
        severity        TEXT NOT NULL,
        metric          TEXT,
        actual_value    REAL,
        expected_value  REAL,
        message         TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_anom_detected_at ON anomalies(detected_at DESC);

    CREATE TABLE IF NOT EXISTS alerts (
        id               TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
        anomaly_id       TEXT REFERENCES anomalies(id),
        created_at       TEXT NOT NULL,
        severity         TEXT NOT NULL,
        status           TEXT NOT NULL DEFAULT 'OPEN',
        message          TEXT NOT NULL,
        acknowledged_at  TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_alerts_status   ON alerts(status);
    CREATE INDEX IF NOT EXISTS idx_alerts_created  ON alerts(created_at DESC);

    CREATE TABLE IF NOT EXISTS lineage_events (
        id              TEXT PRIMARY KEY DEFAULT (lower(hex(randomblob(16)))),
        record_id       TEXT,
        source          TEXT NOT NULL DEFAULT 'feed-simulator',
        pipeline_stage  TEXT NOT NULL,
        schema_version  TEXT NOT NULL DEFAULT '1.0',
        timestamp       TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_le_timestamp ON lineage_events(timestamp DESC);
    """)
    conn.commit()


# ── Result wrapper mimicking supabase-py response ─────────────────────────────
class _Result:
    def __init__(self, data, count=None):
        self.data = data
        self.count = count if count is not None else len(data) if data else 0


# ── Query builder ─────────────────────────────────────────────────────────────
class _Query:
    def __init__(self, conn, table):
        self._conn  = conn
        self._table = table
        self._cols  = "*"
        self._wheres: list[tuple] = []
        self._order = None
        self._limit_val = None
        self._count_mode = None
        self._gte_clauses: list[tuple] = []
        self._lte_clauses: list[tuple] = []
        self._insert_data = None
        self._update_data = None

    def select(self, cols="*", count=None):
        self._cols = cols
        self._count_mode = count
        return self

    def insert(self, data):
        self._insert_data = data
        return self

    def update(self, data):
        self._update_data = data
        return self

    def eq(self, col, val):
        self._wheres.append((col, "=", val))
        return self

    def gte(self, col, val):
        self._gte_clauses.append((col, val))
        return self

    def lte(self, col, val):
        self._lte_clauses.append((col, val))
        return self

    def order(self, col, desc=False):
        direction = "DESC" if desc else "ASC"
        self._order = f"{col} {direction}"
        return self

    def limit(self, n):
        self._limit_val = n
        return self

    def execute(self):
        with _lock:
            if self._insert_data is not None:
                return self._do_insert()
            if self._update_data is not None:
                return self._do_update()
            return self._do_select()

    def _do_select(self):
        cols = self._cols if self._cols != "*" else "*"
        # Expand comma-separated column lists
        sql = f"SELECT {cols} FROM {self._table}"
        params = []
        conditions = []

        for (col, op, val) in self._wheres:
            conditions.append(f"{col} {op} ?")
            params.append(val)
        for (col, val) in self._gte_clauses:
            conditions.append(f"{col} >= ?")
            params.append(val)
        for (col, val) in self._lte_clauses:
            conditions.append(f"{col} <= ?")
            params.append(val)

        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if self._order:
            sql += f" ORDER BY {self._order}"
        if self._limit_val:
            sql += f" LIMIT {self._limit_val}"

        cur = self._conn.execute(sql, params)
        rows = [dict(r) for r in cur.fetchall()]

        # Deserialise raw_payload JSON
        for r in rows:
            if "raw_payload" in r and isinstance(r["raw_payload"], str):
                try:
                    r["raw_payload"] = json.loads(r["raw_payload"])
                except Exception:
                    pass
            # Convert is_valid from int to bool
            if "is_valid" in r:
                r["is_valid"] = bool(r["is_valid"])

        count = len(rows) if self._count_mode else None
        return _Result(rows, count)

    def _do_insert(self):
        data = self._insert_data
        # Support both single dict and list of dicts
        if isinstance(data, dict):
            rows = [data]
        else:
            rows = data

        inserted = []
        now = datetime.now(timezone.utc).isoformat()
        for row in rows:
            row = dict(row)
            if "id" not in row or not row["id"]:
                row["id"] = str(uuid.uuid4())
            if "created_at" in self._get_columns() and "created_at" not in row:
                row["created_at"] = now

            # Serialise raw_payload
            if "raw_payload" in row and isinstance(row["raw_payload"], dict):
                row["raw_payload"] = json.dumps(row["raw_payload"])
            # Serialise is_valid
            if "is_valid" in row:
                row["is_valid"] = 1 if row["is_valid"] else 0

            cols = list(row.keys())
            placeholders = ",".join(["?" for _ in cols])
            sql = f"INSERT OR IGNORE INTO {self._table} ({','.join(cols)}) VALUES ({placeholders})"
            self._conn.execute(sql, [row[c] for c in cols])
            inserted.append(row)

        self._conn.commit()
        # Deserialise for return
        for r in inserted:
            if "raw_payload" in r and isinstance(r["raw_payload"], str):
                try:
                    r["raw_payload"] = json.loads(r["raw_payload"])
                except Exception:
                    pass
            if "is_valid" in r:
                r["is_valid"] = bool(r["is_valid"])
        return _Result(inserted)

    def _do_update(self):
        data = dict(self._update_data)
        set_parts = [f"{k}=?" for k in data]
        params = list(data.values())
        conditions = []
        for (col, op, val) in self._wheres:
            conditions.append(f"{col} {op} ?")
            params.append(val)
        sql = f"UPDATE {self._table} SET {','.join(set_parts)}"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        self._conn.execute(sql, params)
        self._conn.commit()
        # Return updated rows
        return self._do_select() if self._wheres else _Result([])

    def _get_columns(self):
        cur = self._conn.execute(f"PRAGMA table_info({self._table})")
        return [row[1] for row in cur.fetchall()]


# ── Client facade ─────────────────────────────────────────────────────────────
class LocalDBClient:
    def __init__(self):
        self._conn = _connect()
        _init_schema(self._conn)

    def table(self, name: str) -> _Query:
        return _Query(self._conn, name)


# ── Singleton ─────────────────────────────────────────────────────────────────
_local_client: LocalDBClient | None = None


def get_local_client() -> LocalDBClient:
    global _local_client
    if _local_client is None:
        _local_client = LocalDBClient()
    return _local_client
