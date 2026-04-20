"""
app.py  –  Streamlit monitoring dashboard for the PyFlink sensor pipeline.

Layout:
  ┌─ Sidebar ──────────────────────────────────────────────────────┐
  │  Pipeline config (Kafka bootstrap, threshold, window size)     │
  │  Job controls  (Start / Stop / Restart)                        │
  └────────────────────────────────────────────────────────────────┘
  ┌─ Main ─────────────────────────────────────────────────────────┐
  │  KPI row  : total readings | active locations | alert count    │
  │  Chart row: avg temp per location (bar) | alert timeline (line)│
  │  Table    : latest sensor readings (colour-coded by severity)  │
  └────────────────────────────────────────────────────────────────┘

Run:
    pip install streamlit pandas plotly
    streamlit run app.py
"""

import random
import time
from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# ──────────────────────────── Page config ──────────────────────────────
st.set_page_config(
    page_title="Sensor Stream Monitor",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ──────────────────────────── Custom CSS ───────────────────────────────
st.markdown(
    """
    <style>
    /* ── Global ── */
    @import url('https://fonts.googleapis.com/css2?family=DM+Mono:wght@400;500&family=Syne:wght@600;700;800&display=swap');

    html, body, [class*="css"] {
        background-color: #0d0f14;
        color: #c9d1e0;
    }
    .stApp { background-color: #0d0f14; }

    /* ── Sidebar ── */
    [data-testid="stSidebar"] {
        background-color: #131720 !important;
        border-right: 1px solid #1e2535;
    }
    [data-testid="stSidebar"] * { color: #c9d1e0 !important; }
    [data-testid="stSidebar"] .stSlider > div > div > div {
        background: #5b9cf6 !important;
    }
    [data-testid="stSidebar"] input {
        background-color: #1a2236 !important;
        border: 1px solid #2a3555 !important;
        color: #c9d1e0 !important;
        border-radius: 6px !important;
    }

    /* ── KPI cards ── */
    .kpi-card {
        background: #131720;
        border: 1px solid #1e2535;
        border-radius: 12px;
        padding: 20px 24px 16px;
        position: relative;
        overflow: hidden;
    }
    .kpi-card::before {
        content: "";
        position: absolute;
        top: 0; left: 0; right: 0;
        height: 3px;
        border-radius: 12px 12px 0 0;
    }
    .kpi-card.blue::before  { background: #5b9cf6; }
    .kpi-card.green::before { background: #5ec47a; }
    .kpi-card.red::before   { background: #f87171; }
    .kpi-card.amber::before { background: #f7c948; }

    .kpi-label {
        font-family: 'Syne', sans-serif;
        font-size: 10px;
        font-weight: 700;
        letter-spacing: .14em;
        text-transform: uppercase;
        color: #4a5570;
        margin-bottom: 8px;
    }
    .kpi-value {
        font-family: 'Syne', sans-serif;
        font-size: 32px;
        font-weight: 800;
        line-height: 1;
        margin-bottom: 4px;
    }
    .kpi-value.blue  { color: #5b9cf6; }
    .kpi-value.green { color: #5ec47a; }
    .kpi-value.red   { color: #f87171; }
    .kpi-value.amber { color: #f7c948; }
    .kpi-sub {
        font-family: 'DM Mono', monospace;
        font-size: 11px;
        color: #4a5570;
    }

    /* ── Section headers ── */
    .section-header {
        font-family: 'Syne', sans-serif;
        font-size: 11px;
        font-weight: 700;
        letter-spacing: .16em;
        text-transform: uppercase;
        color: #4a5570;
        padding: 4px 0 12px;
        border-bottom: 1px solid #1e2535;
        margin-bottom: 16px;
    }

    /* ── Status badge ── */
    .status-badge {
        display: inline-block;
        font-family: 'Syne', sans-serif;
        font-size: 10px;
        font-weight: 700;
        letter-spacing: .1em;
        text-transform: uppercase;
        padding: 3px 10px;
        border-radius: 20px;
    }
    .status-badge.running { background: #0d2d1a; color: #5ec47a; border: 1px solid #5ec47a44; }
    .status-badge.stopped { background: #2b1010; color: #f87171; border: 1px solid #f8717144; }

    /* ── Dataframe ── */
    .stDataFrame { border: 1px solid #1e2535 !important; border-radius: 10px !important; }
    [data-testid="stDataFrame"] > div { background: #131720 !important; border-radius: 10px !important; }

    /* ── Buttons ── */
    .stButton > button {
        background: #131720 !important;
        border: 1px solid #2a3555 !important;
        color: #c9d1e0 !important;
        font-family: 'DM Mono', monospace !important;
        font-size: 12px !important;
        border-radius: 7px !important;
        transition: all .15s !important;
    }
    .stButton > button:hover {
        background: #1e2d4a !important;
        border-color: #5b9cf6 !important;
        color: #5b9cf6 !important;
    }

    /* ── Plotly container ── */
    .plot-container { border: 1px solid #1e2535; border-radius: 12px; overflow: hidden; }

    /* hide Streamlit branding */
    #MainMenu, footer, header { visibility: hidden; }
    </style>
    """,
    unsafe_allow_html=True,
)

# ──────────────────────────── Helpers ─────────────────────────────────
LOCATIONS = ["Paris", "Lyon", "Marseille", "Bordeaux", "Lille"]

PLOTLY_LAYOUT = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="#0d1017",
    font=dict(family="DM Mono, monospace", color="#6b7fa3", size=11),
    margin=dict(l=12, r=12, t=28, b=12),
    xaxis=dict(gridcolor="#1e2535", zerolinecolor="#1e2535"),
    yaxis=dict(gridcolor="#1e2535", zerolinecolor="#1e2535"),
)


def generate_readings(n: int = 40, threshold: float = 28.0) -> pd.DataFrame:
    """Simulate recent sensor readings."""
    now = datetime.utcnow()
    rows = []
    for i in range(n):
        ts = now - timedelta(seconds=(n - i) * 4)
        temp = round(random.gauss(26, 4), 2)
        rows.append(
            {
                "ts": ts.strftime("%H:%M:%S"),
                "sensor_id": f"S{random.randint(1, 8):02d}",
                "location": random.choice(LOCATIONS),
                "temperature": temp,
                "humidity": round(random.uniform(40, 80), 1),
                "alert": (
                    "🔴 CRITICAL"
                    if temp > threshold + 10
                    else ("🟡 WARNING" if temp > threshold else "✅ OK")
                ),
            }
        )
    return pd.DataFrame(rows)


def agg_by_location(df: pd.DataFrame) -> pd.DataFrame:
    return (
        df.groupby("location")["temperature"]
        .agg(["mean", "max", "min", "count"])
        .reset_index()
        .rename(
            columns={
                "mean": "avg_temp",
                "max": "max_temp",
                "min": "min_temp",
                "count": "readings",
            }
        )
        .sort_values("avg_temp", ascending=False)
    )


def alert_timeline(df: pd.DataFrame, threshold: float) -> pd.DataFrame:
    df2 = df.copy()
    df2["is_alert"] = df2["temperature"] > threshold
    return df2.groupby("ts")["is_alert"].sum().reset_index(name="alerts")


# ──────────────────────────── Sidebar ─────────────────────────────────
with st.sidebar:
    st.markdown(
        "<div style='font-family:Syne,sans-serif;font-size:18px;"
        "font-weight:800;color:#c9d1e0;padding:8px 0 4px;'>⚡ Pipeline Config</div>",
        unsafe_allow_html=True,
    )
    st.markdown(
        "<div style='font-family:DM Mono,monospace;font-size:11px;"
        "color:#4a5570;margin-bottom:20px;'>streaming_job.py</div>",
        unsafe_allow_html=True,
    )

    kafka_bootstrap = st.text_input("Kafka Bootstrap", value="localhost:9092")
    alert_threshold = st.slider(
        "Alert Threshold (°C)", min_value=20.0, max_value=45.0, value=28.0, step=0.5
    )
    window_size = st.slider(
        "Window Size (s)", min_value=10, max_value=120, value=30, step=10
    )

    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        "<div style='font-family:Syne,sans-serif;font-size:10px;"
        "font-weight:700;letter-spacing:.14em;text-transform:uppercase;"
        "color:#4a5570;margin-bottom:12px;'>Job Controls</div>",
        unsafe_allow_html=True,
    )

    if "job_running" not in st.session_state:
        st.session_state.job_running = True

    col_a, col_b = st.columns(2)
    with col_a:
        if st.button("▶ Start"):
            st.session_state.job_running = True
    with col_b:
        if st.button("■ Stop"):
            st.session_state.job_running = False
    if st.button("↺ Restart"):
        st.session_state.job_running = True
        st.toast("Jobs restarted!", icon="↺")

    status_class = "running" if st.session_state.job_running else "stopped"
    status_text  = "Running" if st.session_state.job_running else "Stopped"
    st.markdown(
        f"<div style='margin-top:16px;'>"
        f"<span class='status-badge {status_class}'>● {status_text}</span>"
        f"</div>",
        unsafe_allow_html=True,
    )

    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        "<div style='font-family:Syne,sans-serif;font-size:10px;"
        "font-weight:700;letter-spacing:.14em;text-transform:uppercase;"
        "color:#4a5570;margin-bottom:8px;'>Topics</div>",
        unsafe_allow_html=True,
    )
    for topic, color in [
        ("sensor-raw", "#5ec47a"),
        ("sensor-alerts", "#f87171"),
        ("sensor-agg", "#38bdf8"),
    ]:
        st.markdown(
            f"<div style='font-family:DM Mono,monospace;font-size:12px;"
            f"color:{color};padding:3px 0;'>▸ {topic}</div>",
            unsafe_allow_html=True,
        )

    st.markdown("<br>", unsafe_allow_html=True)
    auto_refresh = st.checkbox("Auto-refresh (5s)", value=False)

# ──────────────────────────── Data ────────────────────────────────────
df_raw   = generate_readings(n=60, threshold=alert_threshold)
df_agg   = agg_by_location(df_raw)
df_time  = alert_timeline(df_raw, alert_threshold)

total_readings   = len(df_raw)
active_locations = df_raw["location"].nunique()
alert_count      = int((df_raw["temperature"] > alert_threshold).sum())
critical_count   = int((df_raw["temperature"] > alert_threshold + 10).sum())
avg_temp_global  = round(df_raw["temperature"].mean(), 1)

# ──────────────────────────── Header ──────────────────────────────────
st.markdown(
    "<div style='font-family:Syne,sans-serif;font-size:26px;font-weight:800;"
    "color:#c9d1e0;padding:8px 0 2px;'>Sensor Stream Monitor</div>"
    "<div style='font-family:DM Mono,monospace;font-size:12px;color:#4a5570;"
    "margin-bottom:24px;'>PyFlink Table API  ·  Kafka  ·  Real-time</div>",
    unsafe_allow_html=True,
)

# ──────────────────────────── KPI row ─────────────────────────────────
st.markdown(
    "<div class='section-header'>Live Metrics</div>", unsafe_allow_html=True
)
k1, k2, k3, k4 = st.columns(4)

with k1:
    st.markdown(
        f"<div class='kpi-card blue'>"
        f"<div class='kpi-label'>Total Readings</div>"
        f"<div class='kpi-value blue'>{total_readings:,}</div>"
        f"<div class='kpi-sub'>last 4 minutes</div>"
        f"</div>",
        unsafe_allow_html=True,
    )
with k2:
    st.markdown(
        f"<div class='kpi-card green'>"
        f"<div class='kpi-label'>Active Locations</div>"
        f"<div class='kpi-value green'>{active_locations}</div>"
        f"<div class='kpi-sub'>of {len(LOCATIONS)} configured</div>"
        f"</div>",
        unsafe_allow_html=True,
    )
with k3:
    st.markdown(
        f"<div class='kpi-card amber'>"
        f"<div class='kpi-label'>Alerts Triggered</div>"
        f"<div class='kpi-value amber'>{alert_count}</div>"
        f"<div class='kpi-sub'>threshold: {alert_threshold}°C</div>"
        f"</div>",
        unsafe_allow_html=True,
    )
with k4:
    st.markdown(
        f"<div class='kpi-card red'>"
        f"<div class='kpi-label'>Critical Events</div>"
        f"<div class='kpi-value red'>{critical_count}</div>"
        f"<div class='kpi-sub'>above {alert_threshold + 10:.0f}°C</div>"
        f"</div>",
        unsafe_allow_html=True,
    )

st.markdown("<br>", unsafe_allow_html=True)

# ──────────────────────────── Charts ──────────────────────────────────
st.markdown(
    "<div class='section-header'>Aggregation Windows</div>", unsafe_allow_html=True
)
ch1, ch2 = st.columns(2)

with ch1:
    # Bar chart: avg temp per location
    fig_bar = px.bar(
        df_agg,
        x="location",
        y="avg_temp",
        error_y=df_agg["max_temp"] - df_agg["avg_temp"],
        color="avg_temp",
        color_continuous_scale=["#5b9cf6", "#f7c948", "#f87171"],
        range_color=[20, alert_threshold + 12],
        labels={"avg_temp": "Avg Temp (°C)", "location": ""},
        title=f"Avg Temp by Location  ·  {window_size}s window",
    )
    fig_bar.update_layout(**PLOTLY_LAYOUT)
    fig_bar.update_layout(
        title_font=dict(family="Syne, sans-serif", size=13, color="#8899bb"),
        coloraxis_showscale=False,
    )
    fig_bar.add_hline(
        y=alert_threshold,
        line_dash="dash",
        line_color="#f87171",
        line_width=1,
        annotation_text=f"threshold {alert_threshold}°C",
        annotation_font_color="#f87171",
        annotation_font_size=10,
    )
    st.plotly_chart(fig_bar, use_container_width=True)

with ch2:
    # Line chart: alert count over time
    fig_line = go.Figure()
    fig_line.add_trace(
        go.Scatter(
            x=df_time["ts"],
            y=df_time["alerts"],
            mode="lines",
            fill="tozeroy",
            fillcolor="rgba(248,113,113,0.10)",
            line=dict(color="#f87171", width=2),
            name="Alerts",
        )
    )
    fig_line.update_layout(
        **PLOTLY_LAYOUT,
        title="Alert Count over Time",
        title_font=dict(family="Syne, sans-serif", size=13, color="#8899bb"),
        showlegend=False,
        xaxis=dict(
            gridcolor="#1e2535",
            tickmode="auto",
            nticks=6,
            tickfont=dict(size=10),
        ),
    )
    st.plotly_chart(fig_line, use_container_width=True)

# ──────────────────────────── Table ───────────────────────────────────
st.markdown(
    "<div class='section-header'>Latest Sensor Readings</div>",
    unsafe_allow_html=True,
)

# Colour-map the temperature column
def color_temp(val):
    if val > alert_threshold + 10:
        return "color: #f87171; font-weight: 600"
    elif val > alert_threshold:
        return "color: #f7c948"
    return "color: #5ec47a"

display_df = df_raw[
    ["ts", "sensor_id", "location", "temperature", "humidity", "alert"]
].tail(20).sort_values("ts", ascending=False)

styled = (
    display_df.style
    .applymap(color_temp, subset=["temperature"])
    .format({"temperature": "{:.2f} °C", "humidity": "{:.1f} %"})
    .set_properties(**{
        "background-color": "#131720",
        "color": "#c9d1e0",
        "border-color": "#1e2535",
        "font-family": "DM Mono, monospace",
        "font-size": "12px",
    })
    .set_table_styles([
        {"selector": "thead th", "props": [
            ("background-color", "#0d0f14"),
            ("color", "#4a5570"),
            ("font-family", "Syne, sans-serif"),
            ("font-size", "10px"),
            ("letter-spacing", ".12em"),
            ("text-transform", "uppercase"),
            ("border-bottom", "1px solid #1e2535"),
        ]},
        {"selector": "tbody tr:hover td", "props": [
            ("background-color", "#1a2236"),
        ]},
    ])
)
st.dataframe(styled, use_container_width=True, hide_index=True)

# ──────────────────────────── Auto-refresh ────────────────────────────
if auto_refresh and st.session_state.job_running:
    time.sleep(5)
    st.rerun()