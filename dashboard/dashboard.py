"""
dashboard.py  –  Streamlit real-time dashboard

Consumes live data from three Kafka topics and renders:
  • Live temperature stream (per sensor)
  • Aggregated stats per location (30s windows)
  • Alert feed with severity badges

Key learning points:
  • confluent_kafka Consumer API with manual offset management
  • Streamlit st.empty() / st.rerun() for live updates
  • Pandas for lightweight in-memory aggregation
  • Plotly Express for interactive charts
"""

import json
import os
import time
from collections import defaultdict, deque
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from confluent_kafka import Consumer, KafkaError

# ──────────────────────────── Config ───────────────────────────
BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MAX_HISTORY = 300   # keep last N raw readings per sensor in memory
POLL_SEC    = 0.5   # how long each Kafka poll() blocks

# ──────────────────────────── Page ─────────────────────────────
st.set_page_config(
    page_title = "⚡ Flink Stream Monitor",
    page_icon  = "⚡",
    layout     = "wide",
    initial_sidebar_state = "expanded",
)

# Custom CSS for a dark terminal-inspired look
st.markdown("""
<style>
    /* Dark background */
    .stApp { background-color: #0d1117; color: #c9d1d9; }
    .block-container { padding-top: 1.5rem; }

    /* Metric cards */
    [data-testid="metric-container"] {
        background: #161b22;
        border: 1px solid #30363d;
        border-radius: 8px;
        padding: 1rem;
    }

    /* Alert badges */
    .badge-critical {
        background:#ff4d4f; color:white;
        padding:2px 10px; border-radius:12px;
        font-size:0.75rem; font-weight:600;
    }
    .badge-warning {
        background:#fa8c16; color:white;
        padding:2px 10px; border-radius:12px;
        font-size:0.75rem; font-weight:600;
    }

    /* Section titles */
    h3 { color: #58a6ff !important; letter-spacing: 0.05em; }
</style>
""", unsafe_allow_html=True)

# ──────────────────── In-memory state (session) ────────────────
# Streamlit reruns the whole script on refresh; use st.session_state
# to persist data across reruns.

if "raw_history"   not in st.session_state:
    st.session_state.raw_history   = defaultdict(lambda: deque(maxlen=MAX_HISTORY))
if "agg_records"   not in st.session_state:
    st.session_state.agg_records   = []          # list of dicts
if "alert_records" not in st.session_state:
    st.session_state.alert_records = []          # most recent first
if "consumers"     not in st.session_state:
    st.session_state.consumers     = None
if "total_events"  not in st.session_state:
    st.session_state.total_events  = 0


# ──────────────────── Kafka Consumer factory ──────────────────
@st.cache_resource
def get_consumers():
    """Create and return Kafka consumers (cached across reruns)."""
    def make(group, topics):
        c = Consumer({
            "bootstrap.servers":  BOOTSTRAP,
            "group.id":           group,
            "auto.offset.reset":  "latest",
            "enable.auto.commit": True,
        })
        c.subscribe(topics)
        return c

    return {
        "raw":    make("dash-raw",    ["sensor-raw"]),
        "agg":    make("dash-agg",    ["sensor-agg"]),
        "alerts": make("dash-alerts", ["sensor-alerts"]),
    }


def drain_topic(consumer, max_msgs=50):
    """Non-blocking: pull up to max_msgs from a consumer."""
    msgs = []
    for _ in range(max_msgs):
        msg = consumer.poll(0)
        if msg is None:
            break
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                st.toast(f"Kafka error: {msg.error()}", icon="🔴")
            break
        try:
            msgs.append(json.loads(msg.value()))
        except json.JSONDecodeError:
            pass
    return msgs


# ──────────────────────── Main render ─────────────────────────
def render():
    consumers = get_consumers()

    # ── Ingest new messages ────────────────────────────────────
    for msg in drain_topic(consumers["raw"]):
        sid = msg.get("sensor_id", "unknown")
        st.session_state.raw_history[sid].append(msg)
        st.session_state.total_events += 1

    for msg in drain_topic(consumers["agg"]):
        msg["_ingested"] = datetime.now(timezone.utc).isoformat()
        st.session_state.agg_records.append(msg)
        # keep last 500 agg records
        if len(st.session_state.agg_records) > 500:
            st.session_state.agg_records = st.session_state.agg_records[-500:]

    for msg in drain_topic(consumers["alerts"]):
        msg["_ingested"] = datetime.now(timezone.utc).isoformat()
        st.session_state.alert_records.insert(0, msg)  # prepend (newest first)
        if len(st.session_state.alert_records) > 100:
            st.session_state.alert_records = st.session_state.alert_records[:100]

    # ── Header ────────────────────────────────────────────────
    st.title("⚡ Flink + Kafka — Real-Time Stream Monitor")
    st.caption(
        f"Topics: `sensor-raw` → PyFlink → `sensor-agg` + `sensor-alerts`  |  "
        f"Total events ingested this session: **{st.session_state.total_events:,}**"
    )

    # ── Sidebar: controls ─────────────────────────────────────
    with st.sidebar:
        st.header("⚙️  Controls")
        auto_refresh = st.toggle("Auto-refresh (2s)", value=True)
        st.divider()
        st.markdown("**Architecture**")
        st.markdown("""
```
Producer (Python)
    ↓
[sensor-raw] Kafka
    ↓
PyFlink Job
    ├──► [sensor-alerts] Kafka
    └──► [sensor-agg]   Kafka
              ↓
       This Dashboard
```
        """)
        st.divider()
        st.markdown("**Quick links**")
        st.markdown("- [Kafka UI](http://localhost:8080)")
        st.markdown("- [Flink UI](http://localhost:8081)")

    # ── KPI row ───────────────────────────────────────────────
    all_raw = [
        msg
        for q in st.session_state.raw_history.values()
        for msg in q
    ]
    recent_temps = [m["temperature"] for m in all_raw[-200:]] if all_raw else []

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Active Sensors",  len(st.session_state.raw_history))
    col2.metric("Avg Temp (recent)",
                f"{sum(recent_temps)/len(recent_temps):.1f}°C" if recent_temps else "—")
    col3.metric("Alerts (total)",  len(st.session_state.alert_records))
    col4.metric("Agg windows",     len(st.session_state.agg_records))

    st.divider()

    # ── Tab layout ────────────────────────────────────────────
    tab_live, tab_agg, tab_alerts = st.tabs(
        ["📡  Live Stream", "📊  Aggregations", "🚨  Alerts"]
    )

    # ── Tab 1: Live Stream ────────────────────────────────────
    with tab_live:
        if not st.session_state.raw_history:
            st.info("Waiting for sensor data… (is the producer running?)")
        else:
            # Build a dataframe from history
            rows = []
            for sid, q in st.session_state.raw_history.items():
                for m in q:
                    rows.append({
                        "sensor_id":   m["sensor_id"],
                        "location":    m["location"],
                        "temperature": m["temperature"],
                        "humidity":    m["humidity"],
                        "ts":          m["ts"],
                    })
            df = pd.DataFrame(rows)
            df["ts"] = pd.to_datetime(df["ts"], utc=True)
            df.sort_values("ts", inplace=True)

            # Line chart: temperature over time, one line per location
            fig = px.line(
                df.groupby(["ts", "location"])["temperature"]
                  .mean()
                  .reset_index(),
                x="ts", y="temperature", color="location",
                title="Temperature over time (per location)",
                template="plotly_dark",
                labels={"ts": "Time", "temperature": "°C"},
            )
            fig.update_layout(
                plot_bgcolor="#0d1117",
                paper_bgcolor="#0d1117",
                legend_title_text="Location",
            )
            st.plotly_chart(fig, use_container_width=True)

            # Current readings table
            latest = (
                df.sort_values("ts")
                  .groupby("sensor_id")
                  .last()
                  .reset_index()
                  [["sensor_id", "location", "temperature", "humidity", "ts"]]
            )
            st.subheader("Latest reading per sensor")
            st.dataframe(
                latest.style.format({"temperature": "{:.2f}°C", "humidity": "{:.1f}%"}),
                use_container_width=True,
                hide_index=True,
            )

    # ── Tab 2: Aggregations ───────────────────────────────────
    with tab_agg:
        if not st.session_state.agg_records:
            st.info("Waiting for Flink aggregations…  (windows close every 30 s)")
        else:
            df_agg = pd.DataFrame(st.session_state.agg_records)
            df_agg["window_end"] = pd.to_datetime(df_agg["window_end"], utc=True, errors="coerce")

            # Bar chart: latest avg temp per location
            latest_agg = (
                df_agg.sort_values("window_end")
                      .groupby("location")
                      .last()
                      .reset_index()
            )
            fig2 = px.bar(
                latest_agg,
                x="location", y="avg_temperature",
                color="avg_temperature",
                color_continuous_scale="RdYlGn_r",
                title="Latest average temperature per location (most recent window)",
                template="plotly_dark",
                text_auto=".1f",
            )
            fig2.update_layout(paper_bgcolor="#0d1117", plot_bgcolor="#0d1117")
            st.plotly_chart(fig2, use_container_width=True)

            # Full agg table
            st.subheader("All aggregation windows")
            st.dataframe(
                df_agg[["location", "window_start", "window_end",
                         "avg_temperature", "max_temperature",
                         "min_temperature", "reading_count"]]
                .sort_values("window_end", ascending=False)
                .head(50),
                use_container_width=True,
                hide_index=True,
            )

    # ── Tab 3: Alerts ─────────────────────────────────────────
    with tab_alerts:
        if not st.session_state.alert_records:
            st.info("No alerts yet. Alerts fire when temperature > 28°C.")
        else:
            for a in st.session_state.alert_records[:30]:
                badge_cls = "badge-critical" if a.get("alert_type") == "CRITICAL" else "badge-warning"
                st.markdown(
                    f"""<div style="background:#161b22;border:1px solid #30363d;
                        border-radius:8px;padding:10px 16px;margin-bottom:8px;">
                        <span class="{badge_cls}">{a.get('alert_type','WARNING')}</span>
                        &nbsp;&nbsp;
                        <strong>{a.get('sensor_id','?')}</strong>
                        @ <em>{a.get('location','?')}</em>
                        &nbsp;—&nbsp;
                        <strong style="color:#ff7875">{a.get('temperature', 0):.1f}°C</strong>
                        &nbsp;&nbsp;
                        <small style="color:#8b949e">{a.get('ts','')}</small>
                    </div>""",
                    unsafe_allow_html=True,
                )

    # ── Auto-refresh ──────────────────────────────────────────
    if auto_refresh:
        time.sleep(2)
        st.rerun()


# Entry point
render()
