-- ============================================================
-- Data Observability & Pipeline Health Monitoring System
-- Supabase (PostgreSQL) Schema
-- Run this in the Supabase SQL Editor
-- ============================================================

-- ============================================================
-- Table 1: data_records
-- Raw ingested vehicle telemetry records
-- ============================================================
CREATE TABLE IF NOT EXISTS data_records (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id       TEXT NOT NULL DEFAULT 'feed-simulator',
    vehicle_id      TEXT NOT NULL,
    timestamp       TIMESTAMPTZ NOT NULL,
    speed           FLOAT,
    latitude        FLOAT,
    longitude       FLOAT,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    schema_version  TEXT NOT NULL DEFAULT '1.0',
    is_valid        BOOLEAN NOT NULL DEFAULT TRUE,
    raw_payload     JSONB
);

-- Index for time-based queries
CREATE INDEX IF NOT EXISTS idx_data_records_received_at ON data_records(received_at DESC);
CREATE INDEX IF NOT EXISTS idx_data_records_vehicle_id ON data_records(vehicle_id);
CREATE INDEX IF NOT EXISTS idx_data_records_timestamp ON data_records(timestamp DESC);

-- ============================================================
-- Table 2: pipeline_metrics
-- Per-window computed pipeline metrics
-- ============================================================
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id         TEXT NOT NULL DEFAULT 'primary-pipeline',
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    record_count        INTEGER NOT NULL DEFAULT 0,
    invalid_count       INTEGER NOT NULL DEFAULT 0,
    duplicate_count     INTEGER NOT NULL DEFAULT 0,
    null_count          INTEGER NOT NULL DEFAULT 0,
    processing_latency  FLOAT,           -- milliseconds
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_window_start ON pipeline_metrics(window_start DESC);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_pipeline_id ON pipeline_metrics(pipeline_id);

-- ============================================================
-- Table 3: observability_metrics
-- Five-pillar scores per processing window
-- ============================================================
CREATE TABLE IF NOT EXISTS observability_metrics (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id      TEXT NOT NULL DEFAULT 'primary-pipeline',
    timestamp        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    freshness_score  FLOAT NOT NULL CHECK (freshness_score >= 0 AND freshness_score <= 100),
    volume_score     FLOAT NOT NULL CHECK (volume_score >= 0 AND volume_score <= 100),
    schema_score     FLOAT NOT NULL CHECK (schema_score >= 0 AND schema_score <= 100),
    quality_score    FLOAT NOT NULL CHECK (quality_score >= 0 AND quality_score <= 100),
    lineage_score    FLOAT NOT NULL CHECK (lineage_score >= 0 AND lineage_score <= 100),
    overall_score    FLOAT NOT NULL CHECK (overall_score >= 0 AND overall_score <= 100),
    pipeline_status  TEXT NOT NULL DEFAULT 'HEALTHY'  -- HEALTHY | DEGRADED | CRITICAL
);

CREATE INDEX IF NOT EXISTS idx_observability_metrics_timestamp ON observability_metrics(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_observability_metrics_pipeline_id ON observability_metrics(pipeline_id);

-- ============================================================
-- Table 4: anomalies
-- Detected anomalies from rule-based / statistical detection
-- ============================================================
CREATE TABLE IF NOT EXISTS anomalies (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id     TEXT NOT NULL DEFAULT 'primary-pipeline',
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    type            TEXT NOT NULL,       -- STALE_DATA | LOW_VOLUME | SCHEMA_ERROR | QUALITY_ERROR | LINEAGE_GAP
    pillar          TEXT NOT NULL,       -- freshness | volume | schema | quality | lineage
    severity        TEXT NOT NULL,       -- INFO | WARNING | CRITICAL
    metric          TEXT,                -- specific metric name that triggered
    actual_value    FLOAT,
    expected_value  FLOAT,
    message         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_anomalies_detected_at ON anomalies(detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_anomalies_severity ON anomalies(severity);
CREATE INDEX IF NOT EXISTS idx_anomalies_pillar ON anomalies(pillar);

-- ============================================================
-- Table 5: alerts
-- Alerts raised from anomalies
-- ============================================================
CREATE TABLE IF NOT EXISTS alerts (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    anomaly_id       UUID REFERENCES anomalies(id) ON DELETE CASCADE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    severity         TEXT NOT NULL,      -- INFO | WARNING | CRITICAL
    status           TEXT NOT NULL DEFAULT 'OPEN',  -- OPEN | ACKNOWLEDGED | RESOLVED
    message          TEXT NOT NULL,
    acknowledged_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_alerts_created_at ON alerts(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_status ON alerts(status);
CREATE INDEX IF NOT EXISTS idx_alerts_severity ON alerts(severity);

-- ============================================================
-- Table 6: lineage_events
-- Data lineage tracking events
-- ============================================================
CREATE TABLE IF NOT EXISTS lineage_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    record_id       UUID REFERENCES data_records(id) ON DELETE SET NULL,
    source          TEXT NOT NULL DEFAULT 'feed-simulator',
    pipeline_stage  TEXT NOT NULL,       -- ingest | process | observe
    schema_version  TEXT NOT NULL DEFAULT '1.0',
    timestamp       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lineage_events_timestamp ON lineage_events(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_lineage_events_record_id ON lineage_events(record_id);

-- ============================================================
-- View 1: latest_pipeline_health
-- Current health per pipeline (most recent window only)
-- ============================================================
CREATE OR REPLACE VIEW latest_pipeline_health AS
SELECT DISTINCT ON (pipeline_id)
    pipeline_id,
    timestamp,
    freshness_score,
    volume_score,
    schema_score,
    quality_score,
    lineage_score,
    overall_score,
    pipeline_status
FROM observability_metrics
ORDER BY pipeline_id, timestamp DESC;

-- ============================================================
-- View 2: anomaly_type_summary
-- Count of anomalies grouped by type and severity (last 24h)
-- ============================================================
CREATE OR REPLACE VIEW anomaly_type_summary AS
SELECT
    pipeline_id,
    type,
    pillar,
    severity,
    COUNT(*)            AS count,
    MAX(detected_at)    AS last_seen,
    MIN(actual_value)   AS min_score,
    AVG(actual_value)   AS avg_score
FROM anomalies
WHERE detected_at >= NOW() - INTERVAL '24 hours'
GROUP BY pipeline_id, type, pillar, severity
ORDER BY count DESC;

-- ============================================================
-- View 3: recent_quality_trend
-- Hourly quality metrics for the last 7 days
-- ============================================================
CREATE OR REPLACE VIEW recent_quality_trend AS
SELECT
    DATE_TRUNC('hour', window_start)    AS hour,
    pipeline_id,
    SUM(record_count)                   AS total_records,
    SUM(invalid_count)                  AS total_invalid,
    SUM(duplicate_count)                AS total_duplicates,
    SUM(null_count)                     AS total_nulls,
    ROUND(AVG(processing_latency)::numeric, 2) AS avg_latency_ms,
    COUNT(*)                            AS window_count
FROM pipeline_metrics
WHERE window_start >= NOW() - INTERVAL '7 days'
GROUP BY hour, pipeline_id
ORDER BY hour DESC;

-- ============================================================
-- View 4: pipeline_health_history
-- All-time health score history (for trend charts)
-- ============================================================
CREATE OR REPLACE VIEW pipeline_health_history AS
SELECT
    pipeline_id,
    timestamp,
    freshness_score,
    volume_score,
    schema_score,
    quality_score,
    lineage_score,
    overall_score,
    pipeline_status,
    -- Rolling 5-window average for smoothed trend
    AVG(overall_score) OVER (
        PARTITION BY pipeline_id
        ORDER BY timestamp
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) AS rolling_avg_score
FROM observability_metrics
ORDER BY pipeline_id, timestamp DESC;

-- ============================================================
-- Additional performance indexes for new queries
-- ============================================================
CREATE INDEX IF NOT EXISTS idx_anomalies_type ON anomalies(type);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_window_end ON pipeline_metrics(window_end DESC);
CREATE INDEX IF NOT EXISTS idx_data_records_is_valid ON data_records(is_valid);
CREATE INDEX IF NOT EXISTS idx_lineage_events_pipeline_stage ON lineage_events(pipeline_stage);
