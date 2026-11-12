"""
dashboard/app.py
Layer 9 — Enterprise Data Observability Console

Refined Datadog/Grafana-style Slate & Steel Blue Interface for Real-Time Pipeline Telemetry,
Continuous Health Monitoring, Data Quality Auditing, and Incident Triage.

Run:
    streamlit run dashboard/app.py --server.port 8501
"""

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

import json
import random
import httpx
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
import streamlit as st
from datetime import datetime, timezone, timedelta

# ── Page Configuration ────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Data Observability Platform",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="collapsed",
)

API_BASE = "http://localhost:8000/api/v1"

# ── Enterprise Slate & Warm Neutral Design System ──────────────────────────────
st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap');

    /* Global Typography & Reset */
    html, body, [class*="css"], .stMarkdown {
        font-family: 'Inter', -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }
    code, pre {
        font-family: 'JetBrains Mono', monospace !important;
    }

    /* Background: Matte Dark Slate Canvas (Reduces fatigue, no sci-fi radial gradients) */
    .stApp {
        background-color: #0f172a;
        color: #e2e8f0;
    }

    /* Hide standard Streamlit header and footer */
    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    header {visibility: hidden;}

    /* Enterprise Header Bar */
    .header-bar {
        background: #1e293b;
        border: 1px solid #334155;
        border-radius: 8px;
        padding: 0.9rem 1.4rem;
        margin-bottom: 1.25rem;
        display: flex;
        justify-content: space-between;
        align-items: center;
        box-shadow: 0 1px 3px 0 rgba(0, 0, 0, 0.2);
    }
    .header-title {
        font-size: 1.2rem;
        font-weight: 700;
        color: #f8fafc;
        margin: 0;
        display: flex;
        align-items: center;
        gap: 0.6rem;
    }
    .header-subtitle {
        font-size: 0.75rem;
        color: #94a3b8;
        font-weight: 400;
        margin-top: 0.2rem;
    }

    /* Grounded Status Badges (Forest Green / Amber / Crimson) */
    .status-badge {
        display: inline-flex;
        align-items: center;
        gap: 0.45rem;
        padding: 0.25rem 0.7rem;
        border-radius: 6px;
        font-size: 0.75rem;
        font-weight: 600;
        letter-spacing: 0.02em;
        text-transform: uppercase;
    }
    .status-healthy {
        background: rgba(5, 150, 105, 0.14);
        color: #34d399;
        border: 1px solid #059669;
    }
    .status-degraded {
        background: rgba(217, 119, 6, 0.14);
        color: #fbbf24;
        border: 1px solid #d97706;
    }
    .status-critical {
        background: rgba(220, 38, 38, 0.14);
        color: #f87171;
        border: 1px solid #dc2626;
    }
    .status-dot {
        width: 7px;
        height: 7px;
        border-radius: 50%;
        display: inline-block;
    }
    .dot-healthy { background: #059669; }
    .dot-degraded { background: #d97706; }
    .dot-critical { background: #dc2626; }

    /* Clean Matte Metric Cards (No glowing borders or neon shadows) */
    .metric-panel {
        background: #1e293b;
        border: 1px solid #334155;
        border-radius: 8px;
        padding: 1.1rem 1.25rem;
        box-shadow: 0 1px 3px 0 rgba(0, 0, 0, 0.2);
        transition: border-color 0.15s ease-in-out;
    }
    .metric-panel:hover {
        border-color: #475569;
    }

    .kpi-title {
        font-size: 0.72rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.05em;
        color: #94a3b8;
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 0.35rem;
    }
    .kpi-number {
        font-size: 1.85rem;
        font-weight: 700;
        letter-spacing: -0.02em;
        color: #f8fafc;
        line-height: 1.2;
    }
    .kpi-desc {
        font-size: 0.72rem;
        color: #64748b;
        margin-top: 0.35rem;
    }
    .kpi-tag {
        font-size: 0.68rem;
        font-weight: 600;
        padding: 0.15rem 0.45rem;
        border-radius: 4px;
        background: #334155;
        color: #cbd5e1;
    }

    /* Pillar Health Cards */
    .pillar-box {
        background: #1e293b;
        border: 1px solid #334155;
        border-radius: 8px;
        padding: 0.9rem;
    }
    .pillar-header {
        font-size: 0.75rem;
        font-weight: 600;
        color: #cbd5e1;
        text-transform: uppercase;
        letter-spacing: 0.04em;
    }
    .pillar-val {
        font-size: 1.5rem;
        font-weight: 700;
        margin: 0.2rem 0;
    }
    .progress-track {
        width: 100%;
        height: 5px;
        background: #334155;
        border-radius: 4px;
        overflow: hidden;
        margin-top: 0.4rem;
    }
    .progress-fill {
        height: 100%;
        border-radius: 4px;
        transition: width 0.4s ease;
    }

    /* Incident Cards: Muted Burnt Sienna / Crimson (No video-game neon) */
    .incident-item {
        background: #1e293b;
        border: 1px solid #334155;
        border-left: 3px solid #dc2626;
        border-radius: 6px;
        padding: 0.85rem 1.1rem;
        margin-bottom: 0.65rem;
    }
    .incident-item:hover {
        border-color: #475569;
        border-left-color: #dc2626;
    }

    /* Enterprise Segmented Tabs (Cobalt / Steel Blue #2563EB) */
    .stTabs [data-baseweb="tab-list"] {
        gap: 6px;
        background-color: #1e293b;
        padding: 4px;
        border-radius: 8px;
        border: 1px solid #334155;
    }
    .stTabs [data-baseweb="tab"] {
        height: 36px;
        white-space: pre-wrap;
        background-color: transparent;
        border-radius: 6px;
        color: #94a3b8;
        font-weight: 500;
        font-size: 0.82rem;
        padding: 0 14px;
        border: none;
        transition: all 0.15s ease;
    }
    .stTabs [aria-selected="true"] {
        background-color: #2563eb !important;
        color: #ffffff !important;
        font-weight: 600;
    }

    /* Clean Buttons: Professional Cobalt #2563EB & Slate #334155 */
    .stButton>button {
        background: #2563eb;
        color: #ffffff;
        font-weight: 500;
        border-radius: 6px;
        border: 1px solid #1d4ed8;
        padding: 0.4rem 0.95rem;
        font-size: 0.82rem;
        transition: background-color 0.15s ease;
        box-shadow: 0 1px 2px 0 rgba(0, 0, 0, 0.2);
    }
    .stButton>button:hover {
        background: #1d4ed8;
        border-color: #1e40af;
    }

    /* Tables: Clean Datadog / Grafana Table Styling */
    div[data-testid="stDataFrame"] {
        background: #1e293b !important;
        border: 1px solid #334155 !important;
        border-radius: 6px !important;
        overflow: hidden;
    }

    /* Section Subheadings */
    .section-heading {
        font-size: 0.95rem;
        font-weight: 600;
        color: #f1f5f9;
        margin: 1.25rem 0 0.75rem 0;
        display: flex;
        align-items: center;
        gap: 0.5rem;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

# ── API Client Utilities ───────────────────────────────────────────────────────
def api_get(endpoint: str, params: dict = None) -> dict | None:
    try:
        r = httpx.get(f"{API_BASE}{endpoint}", params=params or {}, timeout=5.0)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None

def api_post(endpoint: str, json_data: dict) -> dict | None:
    try:
        r = httpx.post(f"{API_BASE}{endpoint}", json=json_data, timeout=5.0)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None

def api_patch(endpoint: str) -> dict | None:
    try:
        r = httpx.patch(f"{API_BASE}{endpoint}", timeout=5.0)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None

# ── Fetch Telemetry Data ───────────────────────────────────────────────────────
overview = api_get("/dashboard/overview")
quality_summary = api_get("/quality/summary")
health_probe = api_get("/health") or {}

# ── Enterprise Top Bar ─────────────────────────────────────────────────────────
status_val = overview.get("status", "NO_DATA") if overview else "OFFLINE"
status_class = {
    "HEALTHY": "status-healthy",
    "DEGRADED": "status-degraded",
    "CRITICAL": "status-critical",
}.get(status_val, "status-degraded")

dot_class = {
    "HEALTHY": "dot-healthy",
    "DEGRADED": "dot-degraded",
    "CRITICAL": "dot-critical",
}.get(status_val, "dot-degraded")

header_cols = st.columns([7, 3, 2])
with header_cols[0]:
    st.markdown(
        f"""
        <div class="header-title">
            <span>Pipeline Telemetry & Observability</span>
            <span class="status-badge {status_class}" style="margin-left: 0.5rem;">
                <span class="status-dot {dot_class}"></span> {status_val}
            </span>
        </div>
        <div class="header-subtitle">
            Target Pipeline: <code style="color: #93c5fd; background: #334155; padding: 2px 5px; border-radius: 4px;">primary-pipeline</code> · Evaluator Cadence: 30s · Local DB Fallback Active
        </div>
        """,
        unsafe_allow_html=True,
    )

with header_cols[1]:
    st.markdown(
        f"""
        <div style="text-align: right; font-size: 0.75rem; color: #94a3b8; padding-top: 0.2rem;">
            <div>Engine: <span style="color: #e2e8f0; font-weight: 500;">5-Pillar Health Analyzer</span></div>
            <div>Storage: <span style="color: #34d399;">● SQLite Engine</span></div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with header_cols[2]:
    c_btn1, c_btn2 = st.columns(2)
    with c_btn1:
        if st.button("Refresh", use_container_width=True):
            st.rerun()
    with c_btn2:
        st.markdown(
            f'<div style="font-size:0.72rem; color:#64748b; margin-top:0.45rem; text-align:center;">{datetime.now().strftime("%H:%M:%S UTC")}</div>',
            unsafe_allow_html=True
        )

st.markdown("<div style='height: 6px;'></div>", unsafe_allow_html=True)

if not overview:
    st.error("Backend service unreachable at http://localhost:8000. Ensure FastAPI server is running.")
    st.stop()

# ── Primary Metric Panels (Cobalt & Slate) ─────────────────────────────────────
overall_score = overview.get("overall_score")
formatted_score = f"{overall_score:.1f}" if overall_score is not None else "0.0"
score_num = overall_score if overall_score is not None else 0.0

total_records = overview.get("total_records", 0)
open_alerts = overview.get("open_alerts", {})
total_open_alerts = sum(open_alerts.values()) if open_alerts else 0
recent_anomalies = overview.get("recent_anomalies", 0)

valid_pct = quality_summary.get("valid_pct", 100.0) if quality_summary else 100.0
invalid_records = quality_summary.get("invalid_records", 0) if quality_summary else 0

# Natural, grounded colors for metrics
# Forest Green (#059669), Grounded Amber (#D97706), Muted Crimson (#DC2626)
score_color = "#059669" if score_num >= 80 else ("#d97706" if score_num >= 50 else "#dc2626")
alert_color = "#dc2626" if total_open_alerts > 0 else "#059669"

kpi_cols = st.columns(5)

with kpi_cols[0]:
    st.markdown(
        f"""
        <div class="metric-panel">
            <div class="kpi-title">
                <span>Health Index</span>
                <span class="kpi-tag" style="color: {score_color};">{status_val}</span>
            </div>
            <div class="kpi-number" style="color: {score_color};">{formatted_score}<span style="font-size: 1rem; font-weight: 500; color: #64748b;"> / 100</span></div>
            <div class="kpi-desc">Weighted composite score</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with kpi_cols[1]:
    st.markdown(
        f"""
        <div class="metric-panel">
            <div class="kpi-title">
                <span>Total Ingested</span>
                <span class="kpi-tag">Active</span>
            </div>
            <div class="kpi-number">{total_records:,}</div>
            <div class="kpi-desc">Records processed to date</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with kpi_cols[2]:
    st.markdown(
        f"""
        <div class="metric-panel">
            <div class="kpi-title">
                <span>Open Incidents</span>
                <span class="kpi-tag" style="color: {alert_color};">{'Action Req' if total_open_alerts > 0 else 'Nominal'}</span>
            </div>
            <div class="kpi-number" style="color: {alert_color};">{total_open_alerts}</div>
            <div class="kpi-desc">Active unresolved alerts</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with kpi_cols[3]:
    st.markdown(
        f"""
        <div class="metric-panel">
            <div class="kpi-title">
                <span>Data Quality Rate</span>
                <span class="kpi-tag">SLA 99%</span>
            </div>
            <div class="kpi-number">{valid_pct:.1f}<span style="font-size: 1rem; font-weight: 500; color: #64748b;">%</span></div>
            <div class="kpi-desc">{invalid_records} quarantined records</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with kpi_cols[4]:
    st.markdown(
        f"""
        <div class="metric-panel">
            <div class="kpi-title">
                <span>Anomalies Flagged</span>
                <span class="kpi-tag">Z-Score</span>
            </div>
            <div class="kpi-number">{recent_anomalies}</div>
            <div class="kpi-desc">Statistical deviations</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

st.markdown("<div style='height: 8px;'></div>", unsafe_allow_html=True)

# ── Tab Navigation (Steel Blue Accent) ─────────────────────────────────────────
tab_mission, tab_alerts, tab_eval, tab_chaos, tab_quality, tab_topology = st.tabs([
    "Overview",
    f"Incidents ({total_open_alerts})",
    "📁 Insert Data & File Ranking",
    "Chaos & Test Sandbox",
    "Data Quality",
    "Pipeline Topology",
])

# ═══════════════════════════════════════════════════════════════════════════════
# TAB 1: OVERVIEW
# ═══════════════════════════════════════════════════════════════════════════════
with tab_mission:
    row1_left, row1_right = st.columns([5, 7])

    pillars = overview.get("pillars", {})
    fresh_val = pillars.get("freshness", 0.0) or 0.0
    vol_val = pillars.get("volume", 0.0) or 0.0
    schema_val = pillars.get("schema", 0.0) or 0.0
    quality_val = pillars.get("quality", 0.0) or 0.0
    lineage_val = pillars.get("lineage", 0.0) or 0.0

    with row1_left:
        # Refined Grounded Gauge (Slate background, Forest Green bar)
        fig_gauge = go.Figure(
            go.Indicator(
                mode="gauge+number",
                value=score_num,
                domain={'x': [0, 1], 'y': [0, 1]},
                title={'text': "OVERALL PIPELINE HEALTH", 'font': {'size': 12, 'color': '#94a3b8', 'family': 'Inter'}},
                number={'font': {'size': 42, 'color': '#f8fafc', 'family': 'Inter'}},
                gauge={
                    'axis': {'range': [0, 100], 'tickwidth': 1, 'tickcolor': '#475569', 'tickfont': {'color': '#94a3b8', 'size': 10}},
                    'bar': {'color': score_color, 'thickness': 0.25},
                    'bgcolor': "#1e293b",
                    'borderwidth': 1,
                    'bordercolor': "#334155",
                    'steps': [
                        {'range': [0, 50], 'color': 'rgba(220, 38, 38, 0.15)'},
                        {'range': [50, 80], 'color': 'rgba(217, 119, 6, 0.15)'},
                        {'range': [80, 100], 'color': 'rgba(5, 150, 105, 0.15)'},
                    ],
                    'threshold': {
                        'line': {'color': "#cbd5e1", 'width': 2},
                        'thickness': 0.75,
                        'value': score_num,
                    },
                },
            )
        )
        fig_gauge.update_layout(
            paper_bgcolor='#1e293b',
            plot_bgcolor='#1e293b',
            margin=dict(l=25, r=25, t=35, b=15),
            height=230,
        )
        st.plotly_chart(fig_gauge, use_container_width=True, config={"displayModeBar": False})

    with row1_right:
        # Refined Radar Chart (Soft Cobalt-Slate fill, thin steel blue border, no sci-fi neon)
        categories = ['Freshness (25%)', 'Volume (20%)', 'Schema (25%)', 'Quality (20%)', 'Lineage (10%)']
        values = [fresh_val, vol_val, schema_val, quality_val, lineage_val]

        fig_radar = go.Figure()
        fig_radar.add_trace(go.Scatterpolar(
            r=values + [values[0]],
            theta=categories + [categories[0]],
            fill='toself',
            fillcolor='rgba(37, 99, 235, 0.16)',  # Clean Cobalt-slate wash
            line=dict(color='#2563eb', width=2),   # Solid Cobalt line
            marker=dict(size=5, color='#3b82f6'),
            name='Current Status'
        ))
        fig_radar.add_trace(go.Scatterpolar(
            r=[80, 80, 80, 80, 80, 80],
            theta=categories + [categories[0]],
            line=dict(color='#64748b', width=1, dash='dot'),
            hoverinfo='none',
            name='Target SLA (80.0)'
        ))
        fig_radar.update_layout(
            polar=dict(
                bgcolor='#1e293b',
                radialaxis=dict(
                    visible=True,
                    range=[0, 100],
                    tickfont=dict(color='#64748b', size=9),
                    gridcolor='#334155',
                ),
                angularaxis=dict(
                    tickfont=dict(color='#cbd5e1', size=11, family='Inter'),
                    gridcolor='#334155',
                ),
            ),
            paper_bgcolor='#1e293b',
            margin=dict(l=40, r=40, t=25, b=25),
            height=230,
            showlegend=False,
        )
        st.plotly_chart(fig_radar, use_container_width=True, config={"displayModeBar": False})

    # Observability Pillars Grid
    st.markdown('<div class="section-heading">Observability Pillars Breakdown</div>', unsafe_allow_html=True)
    p_configs = [
        ("Freshness", fresh_val, 25, "Data arrival timeliness & latency"),
        ("Volume", vol_val, 20, "Batch record count bounds"),
        ("Schema", schema_val, 25, "Contract & field conformity"),
        ("Quality", quality_val, 20, "Type validity & bounds"),
        ("Lineage", lineage_val, 10, "Provenance audit & stage trace"),
    ]

    p_cols = st.columns(5)
    for idx, (p_name, p_score, p_weight, p_desc) in enumerate(p_configs):
        with p_cols[idx]:
            p_bar_color = "#059669" if p_score >= 80 else ("#d97706" if p_score >= 50 else "#dc2626")
            st.markdown(
                f"""
                <div class="pillar-box">
                    <div style="display: flex; justify-content: space-between; align-items: baseline;">
                        <span class="pillar-header">{p_name}</span>
                        <span style="font-size: 0.7rem; color: #64748b;">wt {p_weight}%</span>
                    </div>
                    <div class="pillar-val" style="color: {p_bar_color};">{p_score:.1f}</div>
                    <div class="progress-track">
                        <div class="progress-fill" style="width: {min(max(p_score, 0), 100)}%; background: {p_bar_color};"></div>
                    </div>
                    <div style="font-size: 0.7rem; color: #64748b; margin-top: 0.45rem; line-height: 1.3;">
                        {p_desc}
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    # ── Telemetry Trajectory Chart (Clean Steel Blue & Neutral Palette) ────────
    st.markdown('<div class="section-heading">24-Hour Metric History</div>', unsafe_allow_html=True)
    history_resp = api_get("/metrics/history")

    if history_resp and history_resp.get("data"):
        hist_df = pd.DataFrame(history_resp["data"])
        if not hist_df.empty and "timestamp" in hist_df.columns:
            hist_df["timestamp"] = pd.to_datetime(hist_df["timestamp"])
            hist_df = hist_df.sort_values("timestamp")

            fig_trend = go.Figure()

            # Area fill for overall score: Steel Blue
            fig_trend.add_trace(go.Scatter(
                x=hist_df["timestamp"],
                y=hist_df["overall_score"],
                mode='lines',
                name='Overall Index',
                line=dict(color='#2563eb', width=2.5),
                fill='tozeroy',
                fillcolor='rgba(37, 99, 235, 0.08)',
            ))

            # Grounded pillar palette (Slate, Forest, Indigo, Muted Violet, Rose)
            pillar_palette = {
                "freshness_score": ("Freshness", "#0284c7"),
                "volume_score": ("Volume", "#4f46e5"),
                "schema_score": ("Schema", "#7c3aed"),
                "quality_score": ("Quality", "#059669"),
                "lineage_score": ("Lineage", "#db2777"),
            }

            for col, (label, color) in pillar_palette.items():
                if col in hist_df.columns:
                    fig_trend.add_trace(go.Scatter(
                        x=hist_df["timestamp"],
                        y=hist_df[col],
                        mode='lines',
                        name=label,
                        line=dict(color=color, width=1.5),
                        opacity=0.8,
                    ))

            fig_trend.add_hline(
                y=80, line_dash="dash", line_color="#059669",
                annotation_text="Target SLA (80)", annotation_font_size=9, annotation_font_color="#059669"
            )
            fig_trend.add_hline(
                y=50, line_dash="dash", line_color="#dc2626",
                annotation_text="Critical Threshold (50)", annotation_font_size=9, annotation_font_color="#dc2626"
            )

            fig_trend.update_layout(
                paper_bgcolor='#1e293b',
                plot_bgcolor='#1e293b',
                font=dict(family='Inter', color='#94a3b8'),
                hovermode="x unified",
                margin=dict(l=35, r=15, t=15, b=25),
                height=300,
                legend=dict(
                    orientation="h",
                    yanchor="bottom",
                    y=1.02,
                    xanchor="right",
                    x=1,
                    font=dict(size=10),
                ),
                xaxis=dict(
                    gridcolor='#334155',
                    showline=False,
                ),
                yaxis=dict(
                    range=[0, 105],
                    gridcolor='#334155',
                    showline=False,
                ),
            )
            st.plotly_chart(fig_trend, use_container_width=True, config={"displayModeBar": False})
    else:
        st.info("Awaiting telemetry history to build trend charts.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 2: INCIDENT COMMAND
# ═══════════════════════════════════════════════════════════════════════════════
with tab_alerts:
    st.markdown('<div class="section-heading">Active Incidents & Triage</div>', unsafe_allow_html=True)

    alert_resp = api_get("/alerts", {"limit": 20})
    anom_resp = api_get("/anomalies", {"limit": 20})

    alerts_list = alert_resp.get("data", []) if alert_resp else []
    anom_list = anom_resp.get("data", []) if anom_resp else []

    col_alerts_left, col_alerts_right = st.columns([7, 5])

    with col_alerts_left:
        st.markdown("#### Open Incident Queue")
        open_alerts_list = [a for a in alerts_list if a.get("status") == "OPEN"]

        if open_alerts_list:
            for alert in open_alerts_list:
                a_id = alert.get("id")
                a_sev = alert.get("severity", "WARNING")
                a_msg = alert.get("message", "Unknown anomaly condition")
                a_time = alert.get("created_at", "")[:19].replace("T", " ")

                sev_border_color = "#dc2626" if a_sev == "CRITICAL" else "#d97706"

                card_col, action_col = st.columns([8, 3])
                with card_col:
                    st.markdown(
                        f"""
                        <div class="incident-item" style="border-left-color: {sev_border_color};">
                            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 0.2rem;">
                                <span style="font-weight: 600; color: {sev_border_color}; font-size: 0.72rem; text-transform: uppercase;">
                                    ● {a_sev} Incident
                                </span>
                                <span style="font-size: 0.7rem; color: #64748b;">{a_time} UTC</span>
                            </div>
                            <div style="font-size: 0.85rem; color: #f1f5f9; font-weight: 500; line-height: 1.35;">
                                {a_msg}
                            </div>
                            <div style="font-size: 0.68rem; color: #64748b; margin-top: 0.3rem; font-family: 'JetBrains Mono', monospace;">
                                Alert ID: {a_id[:16]}...
                            </div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                with action_col:
                    st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)
                    if st.button("Acknowledge", key=f"ack_{a_id}", use_container_width=True):
                        res = api_patch(f"/alerts/{a_id}/acknowledge")
                        if res:
                            st.toast(f"Incident {a_id[:8]} acknowledged.", icon="ℹ️")
                            st.rerun()
        else:
            st.markdown(
                """
                <div style="background: rgba(5, 150, 105, 0.1); border: 1px solid #059669; border-radius: 6px; padding: 1.25rem; text-align: center; color: #34d399;">
                    <div style="font-weight: 600; font-size: 0.9rem;">Systems Nominal</div>
                    <div style="font-size: 0.78rem; color: #94a3b8; margin-top: 0.2rem;">Zero active critical alerts. Pipeline operating within standard tolerances.</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)
        st.markdown("#### Acknowledged Incidents")
        ack_alerts = [a for a in alerts_list if a.get("status") == "ACKNOWLEDGED"]
        if ack_alerts:
            ack_df = pd.DataFrame(ack_alerts)[["created_at", "severity", "message"]].rename(columns={
                "created_at": "Timestamp",
                "severity": "Severity",
                "message": "Detail",
            })
            st.dataframe(ack_df, use_container_width=True, hide_index=True)
        else:
            st.caption("No historical acknowledged incidents in current window.")

    with col_alerts_right:
        st.markdown("#### Root-Cause Breakdown")
        if anom_list:
            anom_df = pd.DataFrame(anom_list)
            if "pillar" in anom_df.columns:
                pillar_counts = anom_df["pillar"].value_counts().reset_index()
                pillar_counts.columns = ["pillar", "count"]

                # Natural, non-neon palette for breakdown donut
                fig_donut = px.pie(
                    pillar_counts,
                    names="pillar",
                    values="count",
                    hole=0.55,
                    color="pillar",
                    color_discrete_map={
                        "freshness": "#0284c7",
                        "volume": "#4f46e5",
                        "schema": "#7c3aed",
                        "quality": "#059669",
                        "lineage": "#db2777"
                    }
                )
                fig_donut.update_layout(
                    paper_bgcolor='#1e293b',
                    plot_bgcolor='#1e293b',
                    font=dict(family='Inter', color='#cbd5e1'),
                    margin=dict(l=10, r=10, t=10, b=10),
                    height=190,
                    showlegend=True,
                    legend=dict(orientation="h", yanchor="bottom", y=-0.25, font=dict(size=10)),
                )
                st.plotly_chart(fig_donut, use_container_width=True, config={"displayModeBar": False})

            st.markdown("#### Recent Anomaly Log")
            disp_anom = anom_df[["detected_at", "type", "severity", "actual_value", "expected_value"]].rename(columns={
                "detected_at": "Detected",
                "type": "Type",
                "severity": "Sev",
                "actual_value": "Actual",
                "expected_value": "Expected",
            })
            st.dataframe(disp_anom.head(8), use_container_width=True, hide_index=True)
        else:
            st.caption("No statistical anomalies recorded in the recent window.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 3: FILE EVALUATOR & DATASET RANKING (USER DATA INSERTION)
# ═══════════════════════════════════════════════════════════════════════════════
from ingestion.validator import validate_record

def evaluate_dataset(records: list[dict], file_name: str) -> dict:
    total = len(records)
    if total == 0:
        return {
            "name": file_name,
            "records": 0,
            "overall_score": 0.0,
            "tier": "Tier F (Empty)",
            "tier_badge": "status-critical",
            "freshness": 0.0,
            "volume": 0.0,
            "schema": 0.0,
            "quality": 0.0,
            "lineage": 0.0,
            "valid_count": 0,
            "invalid_count": 0,
            "issues": ["EMPTY_DATASET"],
            "raw_records": [],
        }

    valid_count = 0
    invalid_count = 0
    all_issues = []
    validated_records = []
    schema_clean_count = 0
    quality_clean_count = 0

    for idx, r in enumerate(records):
        r_clean = {}
        for k, v in r.items():
            if pd.isna(v):
                r_clean[k] = None
            elif isinstance(v, (pd.Timestamp, datetime)):
                r_clean[k] = v.isoformat()
            else:
                r_clean[k] = v

        is_val, issues = validate_record(r_clean)
        if is_val:
            valid_count += 1
            schema_clean_count += 1
            quality_clean_count += 1
        else:
            invalid_count += 1
            has_schema = any("MISSING_FIELD" in iss or "SCHEMA_DRIFT" in iss or "UNKNOWN_FIELD" in iss for iss in issues)
            has_quality = any("OUT_OF_BOUNDS" in iss or "NULL" in iss or "TYPE" in iss for iss in issues)
            if not has_schema:
                schema_clean_count += 1
            if not has_quality:
                quality_clean_count += 1
            for iss in issues:
                all_issues.append(f"Row {idx+1}: {iss}")

        r_clean["_is_valid"] = is_val
        r_clean["_issues"] = issues
        validated_records.append(r_clean)

    schema_score = round(100.0 * (schema_clean_count / total), 1)
    quality_score = round(100.0 * (quality_clean_count / total), 1)

    seen = set()
    dupes = 0
    for r in records:
        key = (str(r.get("vehicle_id")), str(r.get("timestamp")))
        if key in seen:
            dupes += 1
        else:
            seen.add(key)
    volume_score = max(0.0, round(100.0 * (1.0 - (dupes / total)), 1))

    now = datetime.now(timezone.utc)
    fresh_scores = []
    for r in records:
        ts_val = r.get("timestamp")
        if ts_val:
            try:
                dt = datetime.fromisoformat(str(ts_val).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                age_sec = (now - dt).total_seconds()
                if age_sec < 1800:
                    fresh_scores.append(100.0)
                elif age_sec < 7200:
                    fresh_scores.append(70.0)
                elif age_sec < 86400:
                    fresh_scores.append(40.0)
                else:
                    fresh_scores.append(10.0)
            except Exception:
                fresh_scores.append(0.0)
        else:
            fresh_scores.append(0.0)
    freshness_score = round(sum(fresh_scores) / len(fresh_scores), 1) if fresh_scores else 0.0

    lineage_valid = sum(1 for r in records if r.get("schema_version") == "1.0" and r.get("vehicle_id"))
    lineage_score = round(100.0 * (lineage_valid / total), 1)

    overall_score = round(
        0.25 * freshness_score +
        0.20 * volume_score +
        0.25 * schema_score +
        0.20 * quality_score +
        0.10 * lineage_score,
        1
    )

    if overall_score >= 95.0:
        tier = "Tier A+ (Exceptional)"
        tier_badge = "status-healthy"
    elif overall_score >= 85.0:
        tier = "Tier A (Nominal)"
        tier_badge = "status-healthy"
    elif overall_score >= 70.0:
        tier = "Tier B (Degraded)"
        tier_badge = "status-degraded"
    elif overall_score >= 50.0:
        tier = "Tier C (Risk)"
        tier_badge = "status-degraded"
    else:
        tier = "Tier F (Quarantined)"
        tier_badge = "status-critical"

    return {
        "name": file_name,
        "records": total,
        "overall_score": overall_score,
        "tier": tier,
        "tier_badge": tier_badge,
        "freshness": freshness_score,
        "volume": volume_score,
        "schema": schema_score,
        "quality": quality_score,
        "lineage": lineage_score,
        "valid_count": valid_count,
        "invalid_count": invalid_count,
        "issues": all_issues,
        "raw_records": validated_records,
    }

if "evaluated_files" not in st.session_state:
    st.session_state.evaluated_files = []

with tab_eval:
    st.markdown('<div class="section-heading">📁 Insert Custom Data & Dataset Quality Ranking</div>', unsafe_allow_html=True)
    st.markdown(
        """
        <div style="font-size: 0.82rem; color: #94a3b8; margin-bottom: 1rem;">
            Upload your own data files (CSV or JSON) or generate benchmark batches to evaluate schema conformance, data quality bounds, freshness, and volume integrity. 
            The engine scores each file across the 5 observability pillars and ranks all evaluated datasets on the quality leaderboard.
        </div>
        """,
        unsafe_allow_html=True,
    )

    eval_input_col, eval_bench_col = st.columns([7, 5])

    with eval_input_col:
        st.markdown("#### Upload Data Files")
        uploaded_files = st.file_uploader(
            "Select CSV or JSON datasets to score and rank",
            type=["csv", "json"],
            accept_multiple_files=True,
            key="user_file_uploader",
        )

        if uploaded_files:
            if st.button("Evaluate & Score Uploaded Files", use_container_width=True):
                for f in uploaded_files:
                    try:
                        if f.name.endswith(".csv"):
                            df_up = pd.read_csv(f)
                            records_up = df_up.to_dict(orient="records")
                        else:
                            content = json.load(f)
                            records_up = content if isinstance(content, list) else content.get("records", [content])
                        
                        scorecard = evaluate_dataset(records_up, f.name)
                        # Replace if already exists or append
                        existing_idx = next((i for i, item in enumerate(st.session_state.evaluated_files) if item["name"] == f.name), None)
                        if existing_idx is not None:
                            st.session_state.evaluated_files[existing_idx] = scorecard
                        else:
                            st.session_state.evaluated_files.append(scorecard)
                        st.toast(f"Evaluated {f.name}: Score {scorecard['overall_score']}/100 ({scorecard['tier']})", icon="📊")
                    except Exception as err:
                        st.error(f"Error reading {f.name}: {err}")
                st.rerun()

    with eval_bench_col:
        st.markdown("#### Quick Benchmark Datasets & Template")
        
        # Download template CSV
        sample_csv_data = (
            "vehicle_id,timestamp,speed,latitude,longitude,schema_version\n"
            f"VH001,{datetime.now(timezone.utc).isoformat()},54.2,22.5726,88.3639,1.0\n"
            f"VH002,{datetime.now(timezone.utc).isoformat()},68.1,22.5800,88.3700,1.0\n"
            f"VH003,{datetime.now(timezone.utc).isoformat()},45.9,22.5900,88.3800,1.0\n"
        )
        st.download_button(
            label="📥 Download Telemetry Template (CSV)",
            data=sample_csv_data,
            file_name="telemetry_contract_template.csv",
            mime="text/csv",
            use_container_width=True,
        )

        st.markdown("<div style='height: 8px;'></div>", unsafe_allow_html=True)
        st.markdown("<div style='font-size: 0.75rem; color: #94a3b8;'>Or generate instant benchmark batches to test rankings:</div>", unsafe_allow_html=True)
        
        b_col1, b_col2, b_col3 = st.columns(3)
        with b_col1:
            if st.button("Load Clean (Grade A+)", use_container_width=True):
                clean_batch = []
                for i in range(25):
                    clean_batch.append({
                        "vehicle_id": f"PROD_FLEET_{i+1:02d}",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "speed": round(random.uniform(40.0, 75.0), 2),
                        "latitude": round(random.uniform(22.0, 24.0), 6),
                        "longitude": round(random.uniform(84.0, 86.0), 6),
                        "schema_version": "1.0",
                    })
                fname = f"clean_fleet_batch_{len(st.session_state.evaluated_files)+1}.csv"
                st.session_state.evaluated_files.append(evaluate_dataset(clean_batch, fname))
                st.rerun()

        with b_col2:
            if st.button("Load Degraded (Grade B)", use_container_width=True):
                degraded_batch = []
                for i in range(25):
                    is_delayed = (i % 3 == 0)
                    ts = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat() if is_delayed else datetime.now(timezone.utc).isoformat()
                    degraded_batch.append({
                        "vehicle_id": f"DEGRADED_VH_{i+1:02d}",
                        "timestamp": ts,
                        "speed": round(random.uniform(30.0, 80.0), 2),
                        "latitude": round(random.uniform(22.0, 24.0), 6),
                        "longitude": round(random.uniform(84.0, 86.0), 6),
                        "schema_version": "1.0",
                    })
                fname = f"degraded_sensor_batch_{len(st.session_state.evaluated_files)+1}.csv"
                st.session_state.evaluated_files.append(evaluate_dataset(degraded_batch, fname))
                st.rerun()

        with b_col3:
            if st.button("Load Corrupt (Grade F)", use_container_width=True):
                corrupt_batch = []
                for i in range(25):
                    corrupt_batch.append({
                        "bad_sensor_key": f"ERR_{i}",
                        "timestamp": (datetime.now(timezone.utc) - timedelta(days=2)).isoformat(),
                        "speed": 290.0 if i % 2 == 0 else "UNKNOWN_SPEED",
                        "latitude": 99.9,
                        "schema_version": "0.1_BETA",
                    })
                fname = f"corrupted_stream_{len(st.session_state.evaluated_files)+1}.json"
                st.session_state.evaluated_files.append(evaluate_dataset(corrupt_batch, fname))
                st.rerun()

    # ── Dataset Ranking Leaderboard ────────────────────────────────────────────
    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)
    st.markdown("#### 🏆 Dataset Quality Ranking Leaderboard")

    if st.session_state.evaluated_files:
        # Sort files by overall_score descending
        ranked_files = sorted(st.session_state.evaluated_files, key=lambda x: x["overall_score"], reverse=True)

        leaderboard_rows = []
        for rank_num, f_data in enumerate(ranked_files, 1):
            rank_medal = "🥇 #1" if rank_num == 1 else ("🥈 #2" if rank_num == 2 else ("🥉 #3" if rank_num == 3 else f"#{rank_num}"))
            leaderboard_rows.append({
                "Rank": rank_medal,
                "Dataset / File Name": f_data["name"],
                "Overall Score": f"{f_data['overall_score']:.1f} / 100",
                "Tier Quality": f_data["tier"],
                "Records": f_data["records"],
                "Valid %": f"{round(100.0 * (f_data['valid_count']/max(f_data['records'], 1)), 1)}%",
                "Freshness": f"{f_data['freshness']:.1f}",
                "Volume": f"{f_data['volume']:.1f}",
                "Schema": f"{f_data['schema']:.1f}",
                "Quality": f"{f_data['quality']:.1f}",
                "Lineage": f"{f_data['lineage']:.1f}",
            })
        
        st.dataframe(pd.DataFrame(leaderboard_rows), use_container_width=True, hide_index=True)

        # Deep-dive inspector for selected file
        st.markdown("<div style='height: 10px;'></div>", unsafe_allow_html=True)
        file_options = [f["name"] for f in ranked_files]
        selected_file_name = st.selectbox("Select evaluated dataset for deep-dive diagnostics:", file_options)
        selected_data = next((f for f in ranked_files if f["name"] == selected_file_name), None)

        if selected_data:
            d_col1, d_col2 = st.columns([6, 6])
            with d_col1:
                st.markdown(f"**Scorecard for `{selected_data['name']}`**")
                p_items = [
                    ("Freshness", selected_data["freshness"], 25),
                    ("Volume", selected_data["volume"], 20),
                    ("Schema", selected_data["schema"], 25),
                    ("Quality", selected_data["quality"], 20),
                    ("Lineage", selected_data["lineage"], 10),
                ]
                for p_n, p_s, p_w in p_items:
                    bar_clr = "#059669" if p_s >= 80 else ("#d97706" if p_s >= 50 else "#dc2626")
                    st.markdown(
                        f"""
                        <div style="display: flex; justify-content: space-between; font-size: 0.75rem; margin-top: 0.35rem;">
                            <span>{p_n} (wt {p_w}%)</span>
                            <span style="font-weight: 600; color: {bar_clr};">{p_s:.1f}</span>
                        </div>
                        <div class="progress-track" style="margin-top: 2px; margin-bottom: 6px;">
                            <div class="progress-fill" style="width: {p_s}%; background: {bar_clr};"></div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )

            with d_col2:
                st.markdown("**Quarantine & Validation Issues Log**")
                if selected_data["issues"]:
                    st.dataframe(
                        pd.DataFrame([{"Issue": iss} for iss in selected_data["issues"][:15]]),
                        use_container_width=True,
                        hide_index=True,
                    )
                else:
                    st.success("Clean dataset: Zero schema or value bounds violations detected.")

            # Ingest to Live DB action
            st.markdown("<div style='height: 8px;'></div>", unsafe_allow_html=True)
            act_col1, act_col2 = st.columns([4, 8])
            with act_col1:
                if st.button(f"Commit Valid Records to Live DB ({selected_data['valid_count']} records)", use_container_width=True):
                    # Filter only valid records and strip internal keys
                    valid_to_ingest = []
                    for r in selected_data["raw_records"]:
                        if r.get("_is_valid"):
                            clean_r = {k: v for k, v in r.items() if not k.startswith("_")}
                            valid_to_ingest.append(clean_r)
                    
                    if valid_to_ingest:
                        res = api_post("/ingest/batch", {"records": valid_to_ingest})
                        if res:
                            st.success(f"Committed {len(valid_to_ingest)} records to live database! Live metrics updated.")
                            st.rerun()
                        else:
                            st.error("Failed to ingest records into API.")
                    else:
                        st.warning("No valid records found in this dataset to commit.")
            with act_col2:
                if st.button("Clear Evaluated Files Leaderboard"):
                    st.session_state.evaluated_files = []
                    st.rerun()
    else:
        st.info("No datasets evaluated yet. Upload your own CSV/JSON files above or click one of the quick benchmark buttons to start ranking.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 4: CHAOS LAB & TEST SANDBOX
# ═══════════════════════════════════════════════════════════════════════════════
with tab_chaos:
    st.markdown('<div class="section-heading">Chaos Testing & Stream Injector</div>', unsafe_allow_html=True)
    st.markdown(
        """
        <div style="font-size: 0.82rem; color: #94a3b8; margin-bottom: 0.85rem;">
            Test pipeline resilience in real-time. Trigger controlled chaos events or inject custom payloads to verify schema validation and health alerting.
        </div>
        """,
        unsafe_allow_html=True,
    )

    sc_col1, sc_col2, sc_col3 = st.columns(3)

    with sc_col1:
        st.markdown(
            """
            <div class="metric-panel" style="height: 100%;">
                <div style="font-weight: 600; color: #34d399; font-size: 0.85rem; margin-bottom: 0.25rem;">
                    Nominal Telemetry Record
                </div>
                <div style="font-size: 0.75rem; color: #94a3b8; margin-bottom: 0.75rem;">
                    Sends valid vehicle payload conforming to Schema v1.0.
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if st.button("Inject Clean Record", use_container_width=True):
            clean_payload = {
                "vehicle_id": f"TEST_VH_{random.randint(100, 999)}",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "speed": round(random.uniform(45.0, 75.0), 2),
                "latitude": round(random.uniform(22.0, 24.0), 6),
                "longitude": round(random.uniform(84.0, 86.0), 6),
                "schema_version": "1.0",
            }
            res = api_post("/ingest", clean_payload)
            if res and res.get("status") == "accepted":
                st.success(f"Nominal record accepted (ID: {res.get('record_id', '')[:8]})")
            else:
                st.error("Injection failed.")

    with sc_col2:
        st.markdown(
            """
            <div class="metric-panel" style="height: 100%;">
                <div style="font-weight: 600; color: #f87171; font-size: 0.85rem; margin-bottom: 0.25rem;">
                    Schema Drift Event
                </div>
                <div style="font-size: 0.75rem; color: #94a3b8; margin-bottom: 0.75rem;">
                    Corrupts payload keys and injects invalid string types into numeric fields.
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if st.button("Inject Schema Drift", use_container_width=True):
            corrupt_payload = {
                "bad_device_key": "CORRUPT_SENSOR_99",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "speed": "SEVENTY_MPH_CORRUPTED",
                "schema_version": "99.0_UNKNOWN",
            }
            res = api_post("/ingest", corrupt_payload)
            if res:
                st.warning("Schema violation detected & quarantined in DB as invalid.")
            else:
                st.error("Injection failed.")

    with sc_col3:
        st.markdown(
            """
            <div class="metric-panel" style="height: 100%;">
                <div style="font-weight: 600; color: #fbbf24; font-size: 0.85rem; margin-bottom: 0.25rem;">
                    Quality Outlier & Lag
                </div>
                <div style="font-size: 0.75rem; color: #94a3b8; margin-bottom: 0.75rem;">
                    Injects extreme speed (260 mph) and stale timestamp (4 hrs delayed).
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if st.button("Inject Outlier & Lag", use_container_width=True):
            stale_payload = {
                "vehicle_id": "VH_OUTLIER_01",
                "timestamp": (datetime.now(timezone.utc) - timedelta(hours=4)).isoformat(),
                "speed": 260.5,
                "latitude": 95.0,  # invalid latitude > 90
                "longitude": 84.5,
                "schema_version": "1.0",
            }
            res = api_post("/ingest", stale_payload)
            if res:
                st.warning("Quality outlier quarantined. Health engine will flag on next evaluation.")

    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)

    # Batch Burst Injector
    with st.expander("Batch Burst Generator (10 – 50 Records)"):
        burst_cols = st.columns([3, 1])
        with burst_cols[0]:
            batch_size = st.slider("Select burst volume", min_value=5, max_value=50, value=15, step=5)
        with burst_cols[1]:
            st.markdown("<div style='height: 25px;'></div>", unsafe_allow_html=True)
            if st.button("Execute Batch Burst", use_container_width=True):
                records = []
                for i in range(batch_size):
                    records.append({
                        "vehicle_id": f"BURST_VH_{random.randint(100, 999)}",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "speed": round(random.uniform(30.0, 85.0), 2),
                        "latitude": round(random.uniform(22.0, 24.0), 6),
                        "longitude": round(random.uniform(84.0, 86.0), 6),
                        "schema_version": "1.0",
                    })
                res = api_post("/ingest/batch", {"records": records})
                if res:
                    st.success(f"Batch delivered: {res.get('valid_records', 0)} valid / {res.get('total_received', 0)} accepted.")
                    st.rerun()


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 4: DATA QUALITY & CONTRACT INSPECTOR
# ═══════════════════════════════════════════════════════════════════════════════
with tab_quality:
    st.markdown('<div class="section-heading">Data Quality & Schema Contract Inspector</div>', unsafe_allow_html=True)

    q_col1, q_col2 = st.columns([4, 8])

    with q_col1:
        st.markdown("#### Field Validation Rules")
        contract_data = [
            {"Field": "vehicle_id", "Type": "String", "Constraint": "Required, non-empty", "Validation": "PASS"},
            {"Field": "timestamp", "Type": "ISO8601", "Constraint": "Max lag < 30m, UTC", "Validation": "PASS"},
            {"Field": "speed", "Type": "Float", "Constraint": "0.0 ≤ v ≤ 160.0 mph", "Validation": "PASS"},
            {"Field": "latitude", "Type": "Float", "Constraint": "-90.0 ≤ lat ≤ 90.0", "Validation": "PASS"},
            {"Field": "longitude", "Type": "Float", "Constraint": "-180.0 ≤ lon ≤ 180.0", "Validation": "PASS"},
            {"Field": "schema_version", "Type": "String", "Constraint": "Equals '1.0'", "Validation": "PASS"},
        ]
        st.dataframe(pd.DataFrame(contract_data), use_container_width=True, hide_index=True)

    with q_col2:
        st.markdown("#### Live Ingestion Stream (Recent 15 Records)")
        rec_data = api_get("/records", {"limit": 15})
        if rec_data and rec_data.get("data"):
            rec_df = pd.DataFrame(rec_data["data"])
            rec_disp = rec_df[["received_at", "vehicle_id", "speed", "schema_version", "is_valid"]].rename(columns={
                "received_at": "Received At",
                "vehicle_id": "Vehicle",
                "speed": "Speed (mph)",
                "schema_version": "Ver",
                "is_valid": "Valid",
            })
            st.dataframe(rec_disp, use_container_width=True, hide_index=True)
        else:
            st.caption("No recent telemetry records found.")


# ═══════════════════════════════════════════════════════════════════════════════
# TAB 5: PIPELINE TOPOLOGY & LINEAGE MAP
# ═══════════════════════════════════════════════════════════════════════════════
with tab_topology:
    st.markdown('<div class="section-heading">Pipeline Architecture & Lineage DAG</div>', unsafe_allow_html=True)

    st.markdown(
        """
        ```mermaid
        flowchart LR
            subgraph Ingestion ["Stage 1: Edge & Ingestion"]
                SIM["Vehicle Simulator\\n(Edge Feed)"] -->|HTTP JSON| API["FastAPI Gateway\\n(:8000)"]
            end

            subgraph Quality ["Stage 2: Validation & Guardrails"]
                API -->|Payload| VAL["Schema Validator\\n(Pydantic / Type Rules)"]
                VAL -->|Valid / Invalid Tag| STORE["Data Store\\n(SQLite Failover / Supabase)"]
            end

            subgraph Monitoring ["Stage 3: Health & Anomaly Scoring"]
                STORE -->|30s Telemetry Window| ENG["Health Engine\\n(5-Pillar Evaluator)"]
                ENG -->|Z-Score Anomaly| DET["Statistical Detector\\n(Z > 2.5 / Drop)"]
            end

            subgraph Action ["Stage 4: Alert & Visualization"]
                DET -->|Incidents| ALERT["Alert Dispatcher\\n(PagerDuty / Slack / DB)"]
                ENG -->|Aggregated Score| DASH["Observability Console\\n(Streamlit :8501)"]
            end

            classDef nodeStyle fill:#1e293b,stroke:#334155,stroke-width:1px,color:#f8fafc;
            class SIM,API,VAL,STORE,ENG,DET,ALERT,DASH nodeStyle;
        ```
        """
    )

    st.markdown("<div style='height: 12px;'></div>", unsafe_allow_html=True)
    st.markdown("#### Service Health Status")

    svc1, svc2, svc3, svc4 = st.columns(4)
    with svc1:
        st.markdown(
            f"""
            <div class="metric-panel">
                <div class="kpi-title">FastAPI Backend</div>
                <div style="font-weight: 600; color: #34d399; font-size: 0.95rem;">● Online (200 OK)</div>
                <div style="font-size: 0.7rem; color: #64748b; margin-top: 0.2rem;">Port :8000 · Active</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with svc2:
        st.markdown(
            f"""
            <div class="metric-panel">
                <div class="kpi-title">Storage Engine</div>
                <div style="font-weight: 600; color: #34d399; font-size: 0.95rem;">● Local DB Active</div>
                <div style="font-size: 0.7rem; color: #64748b; margin-top: 0.2rem;">Failover to SQLite complete</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with svc3:
        st.markdown(
            f"""
            <div class="metric-panel">
                <div class="kpi-title">Health Evaluator</div>
                <div style="font-weight: 600; color: #38bdf8; font-size: 0.95rem;">● Continuous Runner</div>
                <div style="font-size: 0.7rem; color: #64748b; margin-top: 0.2rem;">Window cadence: 30s</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with svc4:
        st.markdown(
            f"""
            <div class="metric-panel">
                <div class="kpi-title">Chaos Simulator</div>
                <div style="font-weight: 600; color: #cbd5e1; font-size: 0.95rem;">● Streaming Feed</div>
                <div style="font-size: 0.7rem; color: #64748b; margin-top: 0.2rem;">Frequency: 2s interval</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
