# DATA OBSERVABILITY & PIPELINE HEALTH MONITORING SYSTEM
## Comprehensive Technical Documentation & Architecture Report
**Submission Document for Academic Mini Project Evaluation & Review**

---

### Project Metadata
- **Project Title:** Real-Time Data Observability & Automated Pipeline Health Monitoring System
- **Domain:** Data Engineering, Distributed Telemetry, Automated Reliability & Quality Assurance
- **Tech Stack:** Python 3.11, FastAPI, Supabase (PostgreSQL), Streamlit, Pydantic v2, HTTPX, Pandas
- **Target Stream:** Continuous IoT Vehicle Fleet Telemetry (`VH001`–`VH050`)

---

## 1. Executive Summary & Problem Statement

### 1.1 The Problem
In modern data engineering, distributed data pipelines are prone to **silent failures**. Unlike traditional software bugs that crash with exceptions, data pipelines often continue running while transmitting corrupt, stale, duplicate, or schema-drifted records downstream. Such failures lead to "silent data corruption," causing downstream analytical models, dashboard reports, and ML inference pipelines to make faulty decisions before data teams detect an anomaly.

### 1.2 The Solution
This project implements an end-to-end, automated **Data Observability & Pipeline Health Monitoring System**. Built on the modern **5 Pillars of Data Observability** (Freshness, Volume, Schema, Quality, Lineage), the platform continuously ingests streaming vehicle telemetry, calculates sliding-window metrics, scores each observability pillar on a normalized scale (0–100), detects anomalies, and publishes live health alerts to a real-time operations dashboard.

---

## 2. High-Level System Architecture

The system follows an asynchronous, decoupled, multi-tiered architecture structured across 10 specialized layers:

```mermaid
flowchart TD
    subgraph L1_Ingestion_Source["Layer 1 & 2: Telemetry Generation & Ingestion"]
        SIM["Feed Simulator (L1)<br/>50 Vehicles · 2s Interval"]
        CHAOS["Chaos Engine (L1)<br/>Fault Injection T1–T7"]
        VAL["Validation & Normalization (L2)<br/>Pydantic Contract Check"]
    end

    subgraph L8_API["Layer 8: REST API Gateway"]
        API["FastAPI Backend (L8)<br/>/api/v1/ingest · /status · /alerts"]
    end

    subgraph L7_Persistence["Layer 7: Persistence Engine"]
        DB[(Supabase PostgreSQL)]
        T1["data_records"]
        T2["pipeline_metrics"]
        T3["observability_metrics"]
        T4["anomalies"]
        T5["alerts"]
        T6["lineage_events"]
    end

    subgraph L3_6_Processing["Layer 3–6: Processing & Observability Engine"]
        PROC["Sliding Window Processor (L3)<br/>30-Second Cycles"]
        OBS["Observability Engine (L4)<br/>5-Pillar Normalized Scoring"]
        ANOM["Anomaly Detector (L5)<br/>Rule-Based Severity Mapping"]
        HLTH["Health & Alert Engine (L6)<br/>Weighted Health Index"]
    end

    subgraph L9_UI["Layer 9: Presentation & Operations"]
        DASH["Streamlit Minimal Dashboard (L9)<br/>Real-Time Health · KPIs · Triage"]
    end

    SIM -->|Raw Telemetry| API
    CHAOS -.->|Injected Faults| SIM
    API --> VAL
    VAL -->|Valid & Tagged Rows| T1
    API -->|Provenance Event| T6

    T1 -->|Window Records| PROC
    PROC --> OBS
    OBS --> ANOM
    OBS --> HLTH
    HLTH -->|Pillar & Status Rows| T3
    ANOM -->|Incident Records| T4
    HLTH -->|Actionable Alerts| T5
    PROC -->|Aggregated Metrics| T2

    T3 & T4 & T5 --> DASH
    API <--> DASH
```

---

## 3. The Five Pillars of Data Observability

The core mathematical engine models system reliability using five independent observability pillars, normalized on a continuous scale of $0.0$ (Critical Failure) to $100.0$ (Optimal Health).

### 3.1 Freshness Pillar (Weight: 25%)
- **Objective:** Assesses whether records are arriving on schedule without pipeline lag or transmission delays.
- **Mathematical Formulation:**
  Let $t_{\text{latest}}$ be the timestamp of the newest record received, and $t_{\text{window}}$ be the end timestamp of the evaluation window. The elapsed delay is:
  $$\Delta t = t_{\text{window}} - t_{\text{latest}}$$
  Given a freshness threshold $\theta_{\text{fresh}} = 60\text{ seconds}$:
  $$\text{Score}_{\text{freshness}} = \begin{cases} 
  100, & \Delta t \le \theta_{\text{fresh}} \\
  \max\left(0, 100 \times \left(1 - \frac{\Delta t - \theta_{\text{fresh}}}{\theta_{\text{fresh}}}\right)\right), & \theta_{\text{fresh}} < \Delta t \le 2\theta_{\text{fresh}} \\
  0, & \Delta t > 2\theta_{\text{fresh}}
  \end{cases}$$

### 3.2 Volume Pillar (Weight: 20%)
- **Objective:** Detects data starvation, sudden transmission drops, or unexpected batch shortfalls.
- **Mathematical Formulation:**
  Let $N$ be the record count in the 30-second window, $N_{\text{expected}} = 50$, and $N_{\text{min}} = 10$:
  $$\text{Score}_{\text{volume}} = \begin{cases}
  100, & N \ge N_{\text{expected}} \\
  100 \times \frac{N - N_{\text{min}}}{N_{\text{expected}} - N_{\text{min}}}, & N_{\text{min}} \le N < N_{\text{expected}} \\
  0, & N < N_{\text{min}}
  \end{cases}$$

### 3.3 Schema Pillar (Weight: 25%)
- **Objective:** Enforces contract integrity, detecting schema drift, omitted fields, or renamed columns.
- **Mathematical Formulation:**
  Let $R_{\text{compliant}}$ be the count of records that strictly contain all mandatory keys (`vehicle_id`, `timestamp`, `speed`, `latitude`, `longitude`, `schema_version`) without unexpected drift attributes:
  $$\text{Score}_{\text{schema}} = 100 \times \frac{R_{\text{compliant}}}{N}$$

### 3.4 Quality Pillar (Weight: 20%)
- **Objective:** Validates data range integrity, physical value boundaries, and detects duplicates and null values.
- **Bounds Enforced:**
  - Speed: $0.0 \le \text{speed} \le 200.0\text{ km/h}$
  - Coordinates: $-90.0 \le \text{lat} \le 90.0$, $-180.0 \le \text{lon} \le 180.0$
- **Mathematical Formulation:**
  Let $E_{\text{invalid}}$ be records failing validations, $E_{\text{null}}$ be total null instances, and $E_{\text{dupes}}$ be detected duplicate keys ($\text{vehicle\_id} + \text{timestamp}$):
  $$\text{Penalty} = \min\left(1.0, \frac{E_{\text{invalid}} + \lfloor E_{\text{null}} / 3 \rfloor + E_{\text{dupes}}}{N}\right)$$
  $$\text{Score}_{\text{quality}} = 100 \times (1.0 - \text{Penalty})$$

### 3.5 Lineage Pillar (Weight: 10%)
- **Objective:** Guarantees upstream auditability and origin provenance for compliance.
- **Mathematical Formulation:**
  $$\text{Score}_{\text{lineage}} = 100 \times \frac{\sum \mathbf{1}_{(\text{source\_id} \neq \emptyset \land \text{schema\_version} \neq \emptyset)}}{N}$$

### 3.6 Composite Pipeline Health Index
The overall pipeline score is a weighted linear combination:
$$\text{Health Index} = \sum_{i \in \text{Pillars}} (w_i \times \text{Score}_i)$$
$$\text{Health Index} = 0.25S_{\text{fresh}} + 0.20S_{\text{vol}} + 0.25S_{\text{schema}} + 0.20S_{\text{qual}} + 0.10S_{\text{lin}}$$

**Pipeline Operational States:**
- **`HEALTHY`**: $\text{Health Index} \ge 80.0$
- **`DEGRADED`**: $50.0 \le \text{Health Index} < 80.0$
- **`CRITICAL`**: $\text{Health Index} < 50.0$

---

## 4. Codebase Components Deep Dive

### 4.1 Feed Simulator & Chaos Injection Engine ([`simulator/feed_simulator.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/simulator/feed_simulator.py))
- **Role:** Generates synthetic telemetry representing an IoT fleet of 50 vehicles (`VH001`–`VH050`).
- **Asynchronous Execution:** Implemented using `asyncio` and `httpx.AsyncClient` emitting batches every 2 seconds.
- **Chaos Modes:** Built-in fault injection harness capable of simulating 7 deterministic failure modes (T1–T7) to test observability detection capabilities.

### 4.2 Ingestion & Validation Layer ([`ingestion/validator.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/ingestion/validator.py), [`ingestion/models.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/ingestion/models.py))
- **Design Decision: Non-Blocking Tagging:**
  Unlike conventional systems that reject malformed HTTP payloads with HTTP 400/422, our ingestion engine stores bad records tagged with `is_valid=False` and attaches an `issues` array. This ensures the observability engine can analyze error frequency and measure degradation trends rather than experiencing silent drops.

### 4.3 Processing & Sliding Window Orchestrator ([`processing/processor.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/processing/processor.py))
- Runs on a 30-second continuous cycle.
- Executes windowed queries against the database:
  1. Computes raw batch metrics (counts, processing latency, duplicates).
  2. Invokes [`ObservabilityEngine`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/observability/engine.py) to compute all 5 pillar scores.
  3. Invokes [`AnomalyDetector`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/anomaly_detection/detector.py) to identify breaches.
  4. Invokes [`HealthEngine`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/health_engine/health.py) & [`AlertEngine`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/health_engine/alert.py) to publish incident alerts.
  5. Commits evaluation state back to Supabase.

### 4.4 Anomaly Detection Engine ([`anomaly_detection/detector.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/anomaly_detection/detector.py))
- Applies a deterministic rules matrix that maps pillar breaches to structured anomaly incidents:
  - `STALE_DATA` $\rightarrow$ Freshness breach
  - `LOW_VOLUME` $\rightarrow$ Volume starvation
  - `SCHEMA_ERROR` $\rightarrow$ Field mutation / schema drift
  - `QUALITY_ERROR` $\rightarrow$ Physical parameter out of bounds
  - `LINEAGE_GAP` $\rightarrow$ Provenance metadata missing
- **Severity Classification:** Automatically categorizes issues into `INFO`, `WARNING`, and `CRITICAL`.

### 4.5 Backend REST API ([`api/main.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/api/main.py))
- Built with FastAPI, exposing asynchronous endpoints:
  - `POST /api/v1/ingest`: Telemetry ingestion and lineage logging.
  - `GET /api/v1/pipeline/status`: Current pipeline health and pillar breakdown.
  - `GET /api/v1/dashboard/overview`: Aggregated KPI indices for UI display.
  - `GET /api/v1/metrics`: Windowed historical metrics for time-series charts.
  - `GET /api/v1/anomalies`: Anomaly feed filtered by severity.
  - `GET /api/v1/alerts`: Incident log.
  - `PATCH /api/v1/alerts/{id}/acknowledge`: Operational triage acknowledgment.

### 4.6 Streamlit Dashboard ([`dashboard/app.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/dashboard/app.py))
- Modern, minimalist SaaS UI styled with an `Inter` font stack and a slate dark palette.
- Real-time 30-second live auto-refresh loop.
- Visual elements:
  - Health status indicator with semantic micro-dots (`HEALTHY`, `DEGRADED`, `CRITICAL`).
  - 5-Pillar metric cards showing real-time scores and weight configurations.
  - Historical multi-line trend charts.
  - Incident triage table with interactive **"Confirm Acknowledgment"** buttons.

---

## 5. Database Schema & Relational Design

The system leverages Supabase (Cloud PostgreSQL) with 6 core operational tables:

| Table Name | Primary Purpose | Key Fields |
| :--- | :--- | :--- |
| `data_records` | Stores raw telemetry payloads | `id`, `vehicle_id`, `speed`, `latitude`, `longitude`, `is_valid`, `received_at` |
| `pipeline_metrics` | Window-aggregated performance | `window_start`, `window_end`, `record_count`, `invalid_count`, `duplicate_count`, `processing_latency` |
| `observability_metrics` | 5-pillar scores & health index | `freshness_score`, `volume_score`, `schema_score`, `quality_score`, `lineage_score`, `overall_score`, `pipeline_status` |
| `anomalies` | Identified pipeline deviations | `type`, `pillar`, `severity`, `metric`, `actual_value`, `expected_value`, `message` |
| `alerts` | Actionable operator notifications | `anomaly_id`, `severity`, `status` (`OPEN`/`ACKNOWLEDGED`), `message` |
| `lineage_events` | Data provenance tracking | `record_id`, `source`, `pipeline_stage`, `schema_version`, `timestamp` |

---

## 6. Chaos Testing & Verification Matrix

The test harness ([`tests/test_chaos.py`](file:///Users/balajitippireddy/Documents/MINI%20PROJECT%20/data-observability-system/tests/test_chaos.py)) provides empirical proof of the system's observability guarantees:

| Test ID | Scenario Description | Injected Failure | Target Pillar | Expected Anomaly | Target Severity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **T1** | Stale Telemetry Stream | Timestamp delayed by 10 minutes | **Freshness** | `STALE_DATA` | `CRITICAL` |
| **T2** | Volume Starvation | Transmission dropped to 2 records | **Volume** | `LOW_VOLUME` | `CRITICAL` |
| **T3** | Missing Required Field | Mandatory `speed` field omitted | **Schema** | `SCHEMA_ERROR` | `WARNING` |
| **T4** | Schema Drift | Field renamed (`speed` $\rightarrow$ `velocity`) | **Schema** | `SCHEMA_ERROR` | `WARNING` |
| **T5** | Physical Bound Breach | Out-of-bounds speed ($9999\text{ km/h}$) | **Quality** | `QUALITY_ERROR` | `CRITICAL` |
| **T6** | Duplicate Transmission | Identical record injected twice | **Quality** | `QUALITY_ERROR` | `WARNING` |
| **T7** | Randomized Combined Chaos | Continuous rotation of all failures | **Composite** | Multi-anomaly | Multi-severity |

---

## 7. Demonstration Guide for Jury Review

Follow these steps to demonstrate the operational system to the review committee:

### Step 1: Verify Active Services
1. **FastAPI Backend Documentation:** Open [http://localhost:8000/docs](http://localhost:8000/docs) to show the OpenAPI interactive swagger interface and REST endpoints.
2. **Streamlit Observability Dashboard:** Open [http://localhost:8501](http://localhost:8501) to display the real-time operational dashboard with all 5 pillars scoring `100.0` and status `HEALTHY`.

### Step 2: Demonstrate Chaos Fault Injection
In a terminal, inject a data quality breach (Speed = 9999 km/h):
```bash
cd "/Users/balajitippireddy/Documents/MINI PROJECT /data-observability-system"
.venv/bin/python simulator/feed_simulator.py --mode chaos --scenario invalid_value
```

### Step 3: Observe Real-Time Detection
1. Within the 30-second processing window, observe the **Streamlit Dashboard**:
   - The **Quality** score drops from $100.0$ to $< 80.0$.
   - The **Pipeline Status** transitions from `HEALTHY` to `DEGRADED` or `CRITICAL`.
   - A `QUALITY_ERROR` anomaly appears in the **Recent Anomalies** table.
   - A new incident is logged in the **Open Alerts** triage list.
2. Click **"Acknowledge Incident"** to demonstrate active operator response workflow.

### Step 4: Run Automated Verification Suite
Run the automated test runner to demonstrate 100% test pass rates to the jury:
```bash
.venv/bin/python tests/test_chaos.py
```

---

## 8. Conclusion & Impact

This project delivers an enterprise-grade solution to the silent data corruption problem in data engineering. By unifying mathematical scoring across the 5 pillars of observability with automated anomaly classification, real-time alerting, and lineage tracking, the platform reduces Mean Time to Detection (MTTD) from hours/days to sub-minute windows.
