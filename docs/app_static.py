"""
San José Public Safety Dashboard — static build for GitHub Pages.

Reads pre-aggregated JSON files committed by the refresh-data workflow.
No network calls are made at runtime; the Gemini Q&A tab is omitted.
"""
import json
import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px

# ── Page config ──────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="San José Public Safety Dashboard",
    page_icon="🚨",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── Color palette ─────────────────────────────────────────────────────────────
C = {
    "bg": "#0a0f1a",
    "card": "#111827",
    "border": "#1e293b",
    "accent": "#f59e0b",
    "fire": "#ef4444",
    "medical": "#3b82f6",
    "police": "#8b5cf6",
    "sr311": "#10b981",
    "text": "#f1f5f9",
    "dim": "#94a3b8",
    "muted": "#64748b",
    "grid": "#1e293b",
}

# ── CSS ───────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap');
.stApp { background-color: #0a0f1a; }
header[data-testid="stHeader"] { background-color: #0a0f1a; }
.block-container { padding-top: 1.2rem; max-width: 1400px; }
.stTabs [data-baseweb="tab-list"] {
    gap: 0; background: #0f172a; border-radius: 10px 10px 0 0;
    padding: 4px 4px 0; border-bottom: 1px solid #1e293b;
}
.stTabs [data-baseweb="tab"] {
    padding: 10px 24px; font-family: 'Inter',sans-serif; font-weight: 600;
    font-size: 13px; color: #64748b; border-radius: 8px 8px 0 0;
}
.stTabs [aria-selected="true"] {
    background: #111827 !important; color: #f59e0b !important;
    border-bottom: 2px solid #f59e0b !important;
}
.metric-card {
    background: linear-gradient(135deg,#111827 0%,#0a0f1a 100%);
    border: 1px solid #1e293b; border-radius: 12px; padding: 20px 24px;
    position: relative; overflow: hidden;
}
.metric-card::before {
    content: ''; position: absolute; top: 0; left: 0;
    width: 4px; height: 100%; border-radius: 12px 0 0 12px;
}
.metric-card.fire::before  { background: #ef4444; }
.metric-card.police::before{ background: #8b5cf6; }
.metric-card.sr311::before { background: #10b981; }
.metric-card.accent::before{ background: #f59e0b; }
.metric-label { font-family: 'JetBrains Mono',monospace; font-size: 11px;
    color: #94a3b8; text-transform: uppercase; letter-spacing: 1.2px; }
.metric-value { font-family: 'Inter',sans-serif; font-size: 30px;
    font-weight: 800; color: #f1f5f9; }
.metric-sub   { font-family: 'JetBrains Mono',monospace; font-size: 12px;
    color: #64748b; margin-top: 6px; }
.chart-card   { background: #111827; border: 1px solid #1e293b;
    border-radius: 12px; padding: 20px; }
.chart-title  { font-family: 'Inter',sans-serif; font-size: 15px;
    font-weight: 600; color: #f1f5f9; }
.chart-sub    { font-family: 'JetBrains Mono',monospace; font-size: 11px;
    color: #64748b; margin-bottom: 12px; }
.freshness-badge {
    display: inline-block; padding: 5px 14px; border-radius: 20px;
    background: rgba(16,185,129,0.12); border: 1px solid rgba(16,185,129,0.25);
    font-family: 'JetBrains Mono',monospace; font-size: 11px; color: #10b981;
}
.stale-badge {
    display: inline-block; padding: 5px 14px; border-radius: 20px;
    background: rgba(245,158,11,0.12); border: 1px solid rgba(245,158,11,0.25);
    font-family: 'JetBrains Mono',monospace; font-size: 11px; color: #f59e0b;
}
#MainMenu,footer,.stDeployButton { visibility: hidden; }
</style>
""", unsafe_allow_html=True)


# ── Data loading ──────────────────────────────────────────────────────────────

@st.cache_data(show_spinner=False)
def load_json(filename: str) -> dict:
    try:
        with open(f"data/{filename}") as f:
            return json.load(f)
    except Exception:
        return {}


def to_df(records: list) -> pd.DataFrame:
    if not records:
        return pd.DataFrame()
    return pd.DataFrame(records)


def safe_series(df: pd.DataFrame, col: str) -> pd.Series:
    """Return column series, or a zero series of the same length if absent."""
    if col in df.columns:
        return df[col]
    return pd.Series([0] * len(df), index=df.index)


meta   = load_json("meta.json")
fire   = load_json("fire.json")
police = load_json("police.json")
sr311  = load_json("sr311.json")

fire_yearly   = to_df(fire.get("yearly", []))
police_yearly = to_df(police.get("yearly", []))
sr311_yearly  = to_df(sr311.get("yearly", []))

fire_ok   = not fire_yearly.empty
police_ok = not police_yearly.empty
sr311_ok  = not sr311_yearly.empty


# ── Helpers ───────────────────────────────────────────────────────────────────

PLOTLY_DEFAULTS = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(family="Inter,sans-serif", color=C["dim"], size=12),
    xaxis=dict(gridcolor=C["grid"], gridwidth=0.5, zeroline=False),
    yaxis=dict(gridcolor=C["grid"], gridwidth=0.5, zeroline=False),
    margin=dict(l=20, r=20, t=40, b=20),
    legend=dict(bgcolor="rgba(0,0,0,0)", font=dict(size=11, color=C["dim"])),
    hoverlabel=dict(bgcolor=C["card"], bordercolor=C["border"], font_size=12),
)


def style(fig: go.Figure, height: int = 320) -> go.Figure:
    fig.update_layout(**PLOTLY_DEFAULTS, height=height)
    return fig


def metric(label: str, value: str, sub: str = "", cls: str = "accent"):
    st.markdown(
        f'<div class="metric-card {cls}">'
        f'  <div class="metric-label">{label}</div>'
        f'  <div class="metric-value">{value}</div>'
        f'  <div class="metric-sub">{sub}</div>'
        f'</div>',
        unsafe_allow_html=True,
    )


def fmt(n: int | float) -> str:
    if n >= 1_000_000:
        return f"{n/1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n/1_000:.1f}K"
    return str(int(n))


# ── Header ────────────────────────────────────────────────────────────────────
last_updated = meta.get("last_updated", "")
if last_updated and "pending" not in last_updated:
    badge_cls  = "freshness-badge"
    badge_text = f"Data as of {last_updated}"
else:
    badge_cls  = "stale-badge"
    badge_text = "Data pending first workflow run"

st.markdown(f"""
<div style="background:linear-gradient(135deg,#0f172a 0%,#1e293b 50%,#0f172a 100%);
     border-bottom:1px solid #1e293b;padding:20px 0 16px;margin-bottom:8px;border-radius:12px;">
  <div style="padding:0 24px;">
    <div style="font-family:'Inter',sans-serif;font-size:26px;font-weight:800;
         background:linear-gradient(135deg,#f1f5f9 0%,#f59e0b 100%);
         -webkit-background-clip:text;-webkit-text-fill-color:transparent;letter-spacing:-0.8px;">
      🚨 San José Public Safety &amp; Services Intelligence
    </div>
    <div style="font-family:'JetBrains Mono',monospace;font-size:11.5px;color:#64748b;margin-top:4px;">
      Fire Incidents · Police Calls · 311 Service Requests · Official open data
    </div>
    <div style="margin-top:10px;">
      <span class="{badge_cls}">{badge_text}</span>
      &nbsp;
      <span style="font-family:'JetBrains Mono',monospace;font-size:11px;color:#475569;">
        Fire: {meta.get('fire_coverage','—')} &nbsp;|&nbsp;
        Police: {meta.get('police_coverage','—')} &nbsp;|&nbsp;
        311: {meta.get('sr311_coverage','—')}
      </span>
    </div>
  </div>
</div>
""", unsafe_allow_html=True)

# ── Summary metrics ───────────────────────────────────────────────────────────
c1, c2, c3, c4 = st.columns(4)
with c1:
    total_fire = int(fire_yearly["total"].sum()) if fire_ok else 0
    metric("Fire Incidents", fmt(total_fire), meta.get("fire_coverage", "—"), "fire")
with c2:
    total_police = int(police_yearly["total"].sum()) if police_ok else 0
    metric("Police Calls", fmt(total_police), meta.get("police_coverage", "—"), "police")
with c3:
    total_311 = int(sr311_yearly["total"].sum()) if sr311_ok else 0
    metric("311 Requests", fmt(total_311), meta.get("sr311_coverage", "—"), "sr311")
with c4:
    total_all = total_fire + total_police + total_311
    metric("Total Records", fmt(total_all), "across all datasets", "accent")

st.markdown("<br>", unsafe_allow_html=True)

if not any([fire_ok, police_ok, sr311_ok]):
    st.warning(
        "No data loaded yet. The first scheduled data-refresh workflow run will populate the charts."
    )
    st.stop()


# ── Tabs ──────────────────────────────────────────────────────────────────────
tabs = ["🔥 Fire Incidents", "🚔 Police Calls", "📋 311 Requests", "📊 Cross-Dataset"]
tab_fire, tab_police, tab_311, tab_cross = st.tabs(tabs)


# ══════════════════════════════════════════════════════════════════════════════
# FIRE TAB
# ══════════════════════════════════════════════════════════════════════════════
with tab_fire:
    if not fire_ok:
        st.info("Fire data not yet available.")
    else:
        d = fire_yearly
        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="chart-card"><div class="chart-title">Annual Fire + Medical Calls</div><div class="chart-sub">Total incidents per year</div>', unsafe_allow_html=True)
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=d["year"], y=d["total"], name="Total", mode="lines+markers", line=dict(color=C["fire"], width=3), marker=dict(size=7)))
            style(fig, 300)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)
        with col2:
            st.markdown('<div class="chart-card"><div class="chart-title">Calls by Type (Stacked)</div><div class="chart-sub">Medical vs fire vs other</div>', unsafe_allow_html=True)
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=d["year"], y=safe_series(d, "medical"), name="Medical", stackgroup="one", fillcolor="rgba(59,130,246,0.4)", line=dict(color=C["medical"])))
            fig.add_trace(go.Scatter(x=d["year"], y=safe_series(d, "fire_other"), name="Fire", stackgroup="one", fillcolor="rgba(239,68,68,0.4)", line=dict(color=C["fire"])))
            fig.add_trace(go.Scatter(x=d["year"], y=safe_series(d, "other"), name="Other", stackgroup="one", fillcolor="rgba(245,158,11,0.3)", line=dict(color=C["accent"])))
            style(fig, 300)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)
        col3, col4 = st.columns(2)
        hourly_fire = to_df(fire.get("hourly", []))
        with col3:
            st.markdown('<div class="chart-card"><div class="chart-title">Hour-of-Day Demand</div><div class="chart-sub">All years combined</div>', unsafe_allow_html=True)
            if not hourly_fire.empty:
                fig = go.Figure()
                if "medical" in hourly_fire.columns:
                    fig.add_trace(go.Scatter(x=hourly_fire["hour"], y=safe_series(hourly_fire, "medical"), name="Medical", stackgroup="one", fillcolor="rgba(59,130,246,0.5)", line=dict(color=C["medical"])))
                    fig.add_trace(go.Scatter(x=hourly_fire["hour"], y=safe_series(hourly_fire, "fire_other"), name="Fire", stackgroup="one", fillcolor="rgba(239,68,68,0.5)", line=dict(color=C["fire"])))
                else:
                    fig.add_trace(go.Bar(x=hourly_fire["hour"], y=hourly_fire.iloc[:, -1], marker_color=C["fire"]))
                fig.update_xaxes(title_text="Hour of Day")
                style(fig, 300)
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            else:
                st.info("Hourly breakdown not available.")
            st.markdown('</div>', unsafe_allow_html=True)
        with col4:
            inc_types = to_df(fire.get("incident_types", []))
            st.markdown('<div class="chart-card"><div class="chart-title">Top Incident Types</div><div class="chart-sub">All years combined</div>', unsafe_allow_html=True)
            if not inc_types.empty:
                fig = px.bar(inc_types.head(12), x="count", y="type", orientation="h", color_discrete_sequence=[C["fire"]])
                fig.update_layout(yaxis=dict(autorange="reversed"))
                style(fig, 300)
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            else:
                st.info("Type breakdown not available.")
            st.markdown('</div>', unsafe_allow_html=True)
        st_resp = to_df(fire.get("station_response", []))
        if not st_resp.empty:
            st.markdown('<div class="chart-card"><div class="chart-title">Station Response Times</div><div class="chart-sub">Average minutes, stations with 50+ incidents</div>', unsafe_allow_html=True)
            fig = px.bar(st_resp.head(20), x="station", y="avg_response", color="avg_response", color_continuous_scale=["#10b981", "#f59e0b", "#ef4444"], labels={"avg_response": "Avg Response (min)", "station": "Station"})
            style(fig, 320)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# POLICE TAB
# ══════════════════════════════════════════════════════════════════════════════
with tab_police:
    if not police_ok:
        st.info("Police data not yet available.")
    else:
        d = police_yearly
        col1, col2, col3 = st.columns(3)
        with col1:
            metric("Total Calls", fmt(int(d["total"].sum())), meta.get("police_coverage", "—"), "police")
        with col2:
            metric("Cancel Rate", f"{police.get('cancel_rate', 0)}%", "calls cancelled before dispatch", "accent")
        with col3:
            metric("No-Report Rate", f"{police.get('no_report_rate', 0)}%", "resolved without report", "sr311")
        st.markdown("<br>", unsafe_allow_html=True)
        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown('<div class="chart-card"><div class="chart-title">Annual Call Volume</div><div class="chart-sub">Year-over-year total calls</div>', unsafe_allow_html=True)
            fig = go.Figure()
            fig.add_trace(go.Bar(x=d["year"], y=d["total"], marker_color=C["police"]))
            style(fig, 300)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)
        with col_b:
            call_types = to_df(police.get("call_types", []))
            st.markdown('<div class="chart-card"><div class="chart-title">Top Call Types</div><div class="chart-sub">By volume</div>', unsafe_allow_html=True)
            if not call_types.empty:
                fig = px.bar(call_types.head(12), x="count", y="type", orientation="h", color_discrete_sequence=[C["police"]])
                fig.update_layout(yaxis=dict(autorange="reversed"))
                style(fig, 300)
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            else:
                st.info("Call type breakdown not available.")
            st.markdown('</div>', unsafe_allow_html=True)
        hourly_police = to_df(police.get("hourly", []))
        if not hourly_police.empty:
            st.markdown('<div class="chart-card"><div class="chart-title">Hour-of-Day Call Volume</div><div class="chart-sub">All years combined</div>', unsafe_allow_html=True)
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=hourly_police["hour"], y=hourly_police["count"], mode="lines+markers", fill="tozeroy", fillcolor="rgba(139,92,246,0.3)", line=dict(color=C["police"], width=2)))
            fig.update_xaxes(title_text="Hour of Day")
            style(fig, 300)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)
        dispos = to_df(police.get("dispositions", []))
        if not dispos.empty:
            st.markdown('<div class="chart-card"><div class="chart-title">Call Dispositions</div><div class="chart-sub">How calls were resolved</div>', unsafe_allow_html=True)
            fig = px.pie(dispos, names="disposition", values="count", color_discrete_sequence=px.colors.qualitative.Set3)
            fig.update_traces(textposition="inside", textinfo="percent+label")
            style(fig, 350)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# 311 TAB
# ══════════════════════════════════════════════════════════════════════════════
with tab_311:
    if not sr311_ok:
        st.info("311 data not yet available.")
    else:
        d = sr311_yearly
        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="chart-card"><div class="chart-title">Annual 311 Volume</div><div class="chart-sub">Service requests submitted per year</div>', unsafe_allow_html=True)
            fig = go.Figure()
            fig.add_trace(go.Bar(x=d["year"], y=d["total"], marker_color=C["sr311"]))
            style(fig, 300)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)
        with col2:
            cats = to_df(sr311.get("categories", []))
            st.markdown('<div class="chart-card"><div class="chart-title">Top Request Categories</div><div class="chart-sub">All years combined</div>', unsafe_allow_html=True)
            if not cats.empty:
                fig = px.bar(cats.head(12), x="count", y="category", orientation="h", color_discrete_sequence=[C["sr311"]])
                fig.update_layout(yaxis=dict(autorange="reversed"))
                style(fig, 300)
                st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            else:
                st.info("Category breakdown not available.")
            st.markdown('</div>', unsafe_allow_html=True)
        dist = to_df(sr311.get("district", []))
        if not dist.empty:
            st.markdown('<div class="chart-card"><div class="chart-title">Requests by Council District</div><div class="chart-sub">Total across all years</div>', unsafe_allow_html=True)
            fig = px.bar(dist, x="district", y="count", color="count", color_continuous_scale=["#064e3b", "#10b981", "#6ee7b7"], labels={"count": "Requests", "district": "District"})
            style(fig, 300)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)
        hourly_311 = to_df(sr311.get("hourly", []))
        if not hourly_311.empty:
            st.markdown('<div class="chart-card"><div class="chart-title">Hour-of-Day Submissions</div><div class="chart-sub">When residents submit requests</div>', unsafe_allow_html=True)
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=hourly_311["hour"], y=hourly_311["count"], mode="lines+markers", fill="tozeroy", fillcolor="rgba(16,185,129,0.3)", line=dict(color=C["sr311"], width=2)))
            fig.update_xaxes(title_text="Hour of Day")
            style(fig, 280)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
            st.markdown('</div>', unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# CROSS-DATASET TAB
# ══════════════════════════════════════════════════════════════════════════════
with tab_cross:
    st.markdown('<div class="chart-card"><div class="chart-title">Year-over-Year Trends — All Three Systems</div><div class="chart-sub">Volume from each dataset</div>', unsafe_allow_html=True)
    fig = go.Figure()
    if fire_ok:
        fig.add_trace(go.Scatter(x=fire_yearly["year"], y=fire_yearly["total"], name="Fire", mode="lines+markers", line=dict(color=C["fire"], width=3), marker=dict(size=7)))
    if police_ok:
        fig.add_trace(go.Scatter(x=police_yearly["year"], y=police_yearly["total"], name="Police", mode="lines+markers", line=dict(color=C["police"], width=3), marker=dict(size=7)))
    if sr311_ok:
        fig.add_trace(go.Scatter(x=sr311_yearly["year"], y=sr311_yearly["total"], name="311", mode="lines+markers", line=dict(color=C["sr311"], width=3), marker=dict(size=7)))
    style(fig, 400)
    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
    st.markdown('</div>', unsafe_allow_html=True)
    st.markdown("""
<div style="margin-top:24px;padding:20px 24px;background:#111827;border:1px solid #1e293b;border-radius:12px;">
  <div style="font-family:'Inter',sans-serif;font-size:14px;font-weight:600;color:#f1f5f9;margin-bottom:12px;">Data Sources</div>
  <div style="font-family:'JetBrains Mono',monospace;font-size:12px;color:#94a3b8;line-height:1.9;">
    🔥 Fire Incidents &nbsp;→&nbsp;<a href="https://data.sanjoseca.gov/dataset/san-jose-fire-incidents" style="color:#f59e0b;">data.sanjoseca.gov — San José Fire Incidents (2018–2025)</a><br>
    🚔 Police Calls &nbsp;→&nbsp;<a href="https://data.sanjoseca.gov/dataset/police-calls-for-service-quarterly" style="color:#8b5cf6;">data.sanjoseca.gov — Police Calls for Service Quarterly (2021–2024)</a><br>
    📋 311 Requests →&nbsp;<a href="https://data.sanjoseca.gov/dataset/311-service-request-data" style="color:#10b981;">data.sanjoseca.gov — 311 Service Request Data (2019–2025)</a>
  </div>
</div>
""", unsafe_allow_html=True)
