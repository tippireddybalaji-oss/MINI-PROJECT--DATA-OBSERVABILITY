# Data Observability & Pipeline Health Monitoring System

> **Pre-Final Year Mini-Project** | Team: T. Balaji Tippireddy (Data Engineer), J. Immanuyel (Fullstack Dev), S. Suneel (QA/Docs)

A lightweight, end-to-end data observability system that monitors a live simulated vehicle telemetry pipeline across **5 observability pillars**: Freshness, Volume, Schema, Quality, and Lineage.

---

## 🗂️ Project Structure

```
data-observability-system/
├── config/               # Settings + Supabase client (shared across all layers)
├── simulator/            # Layer 1 — Feed Simulator (normal + chaos mode)
├── ingestion/            # Layer 2 — Validator & normaliser
├── processing/           # Layer 3 — Window-based metrics processor
├── observability/        # Layer 4 — Five-pillar scoring engine
├── anomaly_detection/    # Layer 5 — Rule-based anomaly detector
├── health_engine/        # Layer 6 — Health score + alert engine
├── api/                  # Layer 8 — FastAPI backend
├── dashboard/            # Layer 9 — Streamlit dashboard
├── database/             # Supabase SQL schema
├── tests/                # Layer 10 — Chaos test harness
├── requirements.txt
├── .env.example
└── README.md
```

---

## ⚡ Quick Start

### 1. Set Up Environment

```bash
cd data-observability-system

# Create & activate virtual environment
python3 -m venv venv
source venv/bin/activate          # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 2. Configure Supabase

1. Go to [supabase.com](https://supabase.com) → Create a new project
2. In the **SQL Editor**, run `database/schema.sql` (copy-paste the entire file)
3. Go to **Project Settings → API** and copy:
   - **Project URL** → `SUPABASE_URL`
   - **anon/public** key → `SUPABASE_ANON_KEY`
   - **service_role** key → `SUPABASE_SERVICE_ROLE_KEY`
4. Enable Realtime: **Database → Replication → supabase_realtime** → add tables: `observability_metrics`, `anomalies`, `alerts`

```bash
# Copy and fill in your credentials
cp .env.example .env
# Edit .env with your Supabase URL and keys
```

### 3. Run the System (4 terminals)

**Terminal 1 — FastAPI Backend**
```bash
source venv/bin/activate
uvicorn api.main:app --reload --host 0.0.0.0 --port 8000
```

**Terminal 2 — Feed Simulator (normal mode)**
```bash
source venv/bin/activate
python simulator/feed_simulator.py --mode normal
```

**Terminal 3 — Processor (runs every 30s)**
```bash
source venv/bin/activate
python processing/processor.py
```

**Terminal 4 — Streamlit Dashboard**
```bash
source venv/bin/activate
streamlit run dashboard/app.py
```

Open http://localhost:8501 in your browser.

---

## 🔥 Chaos Mode

Test individual failure scenarios:

```bash
# T1 — Stale data
python simulator/feed_simulator.py --mode chaos --scenario stale

# T2 — Volume drop
python simulator/feed_simulator.py --mode chaos --scenario low_volume

# T3 — Missing field
python simulator/feed_simulator.py --mode chaos --scenario missing_field

# T4 — Renamed field (schema drift)
python simulator/feed_simulator.py --mode chaos --scenario renamed_field

# T5 — Invalid values
python simulator/feed_simulator.py --mode chaos --scenario invalid_value

# T6 — Duplicate records
python simulator/feed_simulator.py --mode chaos --scenario duplicate

# T7 — All failures rotating
python simulator/feed_simulator.py --mode chaos --scenario all
```

---

## 🧪 Run Automated Chaos Tests (T1–T7)

> ⚠️ Requires the FastAPI server AND processor to already be running.

```bash
python tests/test_chaos.py
```

This sends injected records for each scenario, waits for the processor window, and prints a detection accuracy report:

```
RESULTS SUMMARY
  T1   Stop feed (stale data)           freshness    ✅ DETECTED
  T2   Volume drop                      volume       ✅ DETECTED
  T3   Missing field                    schema       ✅ DETECTED
  ...
  Detection Accuracy: 94.0%
```

---

## 🏗️ Architecture

```
Feed Simulator  ──POST──►  FastAPI /ingest  ──►  Supabase (data_records)
                                                         │
                                              processor.py (every 30s)
                                                         │
                                             ┌───────────▼───────────┐
                                             │  Observability Engine  │
                                             │  5-pillar scoring      │
                                             └───────────┬───────────┘
                                                         │
                                             ┌───────────▼───────────┐
                                             │  Anomaly Detector      │
                                             │  Rule-based checks     │
                                             └───────────┬───────────┘
                                                         │
                                             ┌───────────▼───────────┐
                                             │  Health + Alert Engine │
                                             └───────────┬───────────┘
                                                         │
                                             Supabase (observability_metrics,
                                                        anomalies, alerts)
                                                         │
                                             FastAPI API  ◄──  Streamlit Dashboard
```

---

## 📊 Pillar Weights

| Pillar    | Weight |
|-----------|--------|
| Freshness | 25%    |
| Volume    | 20%    |
| Schema    | 25%    |
| Quality   | 20%    |
| Lineage   | 10%    |

---

## 🚀 Deployment (Streamlit Community Cloud)

1. Push this repo to GitHub
2. Go to [share.streamlit.io](https://share.streamlit.io) → New app
3. Set **Main file path** to `dashboard/app.py`
4. Add your `.env` variables as **Secrets** in Streamlit Cloud settings
5. The dashboard gets a public URL for your viva

> Note: The FastAPI backend must be separately deployed (e.g., Railway, Render, or run locally and exposed via ngrok for demo purposes).

---

## 📁 Key Files

| File | Purpose |
|------|---------|
| [`database/schema.sql`](database/schema.sql) | Run in Supabase SQL Editor first |
| [`config/settings.py`](config/settings.py) | All configuration constants |
| [`simulator/feed_simulator.py`](simulator/feed_simulator.py) | Vehicle data generator |
| [`api/main.py`](api/main.py) | FastAPI endpoints |
| [`processing/processor.py`](processing/processor.py) | 30s window processor |
| [`observability/engine.py`](observability/engine.py) | 5-pillar scoring |
| [`anomaly_detection/detector.py`](anomaly_detection/detector.py) | Rule-based detection |
| [`health_engine/health.py`](health_engine/health.py) | Weighted health score |
| [`dashboard/app.py`](dashboard/app.py) | Streamlit UI |
| [`tests/test_chaos.py`](tests/test_chaos.py) | Automated T1–T7 tests |

---

## 🏃 TODO (remaining work)

- [ ] Set up Supabase project and run `schema.sql`
- [ ] Fill in `.env` with Supabase credentials
- [ ] Enable Realtime in Supabase dashboard for live updates
- [ ] Wire Supabase Realtime into the Streamlit dashboard (optional, auto-refresh works)
- [ ] Run chaos tests T1–T7 and record detection accuracy for report
- [ ] Deploy to Streamlit Community Cloud
- [ ] Write final report individual contributions section
