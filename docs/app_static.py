#!/usr/bin/env python3
"""
San José Public Safety & Services Intelligence Dashboard
Runs in-browser via stlite (Streamlit + Pyodide/WebAssembly).
"""
import json
import streamlit as st
import pandas as pd
import plotly.graph_objects as go

st.set_page_config(
    page_title="SJ Public Safety",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── CSS ───────────────────────────────────────────────────────────────────────
CSS = """
<style>
html,body,[data-testid="stApp"]{background:#060c18!important}
#MainMenu,footer,header,.stDeployButton{display:none!important}
.block-container{padding:1rem 1.5rem 2rem!important;max-width:1400px!important}
[data-testid="column"]{padding:0 6px!important}

.banner{background:linear-gradient(135deg,#0d1526 0%,#09111f 100%);border:1px solid #1a2744;border-radius:12px;padding:20px 24px;margin-bottom:20px}
.banner-title{font-size:20px;font-weight:700;color:#f1f5f9;letter-spacing:-0.3px;margin-bottom:4px;font-family:system-ui,-apple-system,sans-serif}
.banner-sub{font-size:13px;color:#64748b;margin-bottom:12px;font-family:system-ui,-apple-system,sans-serif}
.banner-badges{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
.bdg-date{background:rgba(245,158,11,.15);color:#f59e0b;border:1px solid rgba(245,158,11,.3);border-radius:20px;padding:3px 10px;font-size:11px;font-weight:600;font-family:system-ui,-apple-system,sans-serif}
.bdg-cov{background:rgba(100,116,139,.1);color:#94a3b8;border:1px solid #1e293b;border-radius:20px;padding:3px 10px;font-size:11px;font-family:system-ui,-apple-system,sans-serif}

.kpi{background:linear-gradient(135deg,#0d1526 0%,#09111f 100%);border:1px solid #1a2744;border-top:3px solid var(--ac);border-radius:10px;padding:18px 20px 14px;margin-bottom:4px;font-family:system-ui,-apple-system,sans-serif}
.kpi-lbl{font-size:10px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:#64748b;margin-bottom:6px}
.kpi-num{font-size:2.1rem;font-weight:800;color:#f1f5f9;line-height:1;margin-bottom:8px;letter-spacing:-1px}
.kpi-row{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.kpi-sub{font-size:11px;color:#475569}
.tbdg{font-size:11px;font-weight:600;padding:2px 7px;border-radius:20px}
.tbdg-up{color:#10b981;background:rgba(16,185,129,.12);border:1px solid rgba(16,185,129,.2)}
.tbdg-dn{color:#ef4444;background:rgba(239,68,68,.12);border:1px solid rgba(239,68,68,.2)}

.chd{margin:12px 0 6px}
.cht{font-size:13px;font-weight:600;color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif}
.chs{font-size:11px;color:#64748b;margin-top:1px;font-family:system-ui,-apple-system,sans-serif}

.nodata{background:rgba(13,20,38,.6);border:1px dashed #1a2744;border-radius:8px;padding:32px 20px;text-align:center;color:#475569;font-size:13px;font-family:system-ui,-apple-system,sans-serif}

[data-testid="stTabs"] [role="tablist"]{gap:2px;border-bottom:1px solid #1a2744!important;background:transparent;padding-bottom:0}
[data-testid="stTabs"] [role="tab"]{color:#64748b!important;font-weight:500;font-size:13px;padding:8px 16px;border-radius:6px 6px 0 0;transition:color .2s,background .2s;border:none!important}
[data-testid="stTabs"] [role="tab"]:hover{color:#94a3b8!important;background:rgba(255,255,255,.03)}
[data-testid="stTabs"] [role="tab"][aria-selected="true"]{color:#f1f5f9!important;border-bottom:2px solid #f59e0b!important;background:transparent}

[data-testid="stAlert"]{background:rgba(245,158,11,.08)!important;border:1px solid rgba(245,158,11,.2)!important;border-radius:8px!important;color:#f59e0b!important}

[data-testid="stDataFrame"]{background:#0d1526;border:1px solid #1a2744;border-radius:8px}
</style>
"""
st.markdown(CSS, unsafe_allow_html=True)

# ── Color tokens ──────────────────────────────────────────────────────────────
C = {
    "fire":    "#f97316",
    "police":  "#6366f1",
    "sr311":   "#10b981",
    "accent":  "#f59e0b",
    "medical": "#3b82f6",
    "neg":     "#ef4444",
}


# ── Plotly base layout ────────────────────────────────────────────────────────
def _layout(**kw):
    base = dict(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="system-ui,-apple-system,sans-serif", size=12, color="#94a3b8"),
        margin=dict(l=4, r=4, t=28, b=4),
        showlegend=False,
        xaxis=dict(
            gridcolor="#1e293b", zerolinecolor="#1e293b",
            tickcolor="#64748b", tickfont=dict(size=11), linecolor="#1e293b",
        ),
        yaxis=dict(
            gridcolor="#1e293b", zerolinecolor="#1e293b",
            tickcolor="#64748b", tickfont=dict(size=11), linecolor="#1e293b",
        ),
    )
    base.update(kw)
    return base


# ── Helpers ───────────────────────────────────────────────────────────────────
def fmt(n):
    n = float(n) if n else 0
    if n >= 1_000_000:
        return f"{n/1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n/1_000:.1f}K"
    return str(int(n))


def to_df(records):
    if not records:
        return pd.DataFrame()
    return pd.DataFrame(records)


def safe_series(df, col):
    if col in df.columns:
        return df[col]
    return pd.Series([0] * len(df), index=df.index)


def yoy_change(df, col="total"):
    if df.empty or col not in df.columns or len(df) < 2:
        return int(df[col].sum()) if (not df.empty and col in df.columns) else 0, None
    df2 = df.sort_values("year") if "year" in df.columns else df
    total = int(df2[col].sum())
    last = df2[col].iloc[-1]
    prev = df2[col].iloc[-2]
    if prev == 0:
        return total, None
    pct = round((last - prev) / prev * 100, 1)
    return total, pct


def trend_badge(pct):
    if pct is None:
        return ""
    if pct >= 0:
        return f'<span class="tbdg tbdg-up">&#8593; {pct}% YoY</span>'
    return f'<span class="tbdg tbdg-dn">&#8595; {abs(pct)}% YoY</span>'


def kpi(label, total, pct, sub, color):
    badge = trend_badge(pct)
    return (
        f'<div class="kpi" style="--ac:{color}">'
        f'<div class="kpi-lbl">{label}</div>'
        f'<div class="kpi-num">{fmt(total)}</div>'
        f'<div class="kpi-row"><span class="kpi-sub">{sub}</span>{badge}</div>'
        f"</div>"
    )


def card(title, sub=""):
    inner = f'<div class="cht">{title}</div>'
    if sub:
        inner += f'<div class="chs">{sub}</div>'
    st.markdown(f'<div class="chd">{inner}</div>', unsafe_allow_html=True)


def nodata(msg="Data not available."):
    st.markdown(f'<div class="nodata">{msg}</div>', unsafe_allow_html=True)


# ── Data loading ──────────────────────────────────────────────────────────────
@st.cache_data(show_spinner=False)
def load_json(filename):
    try:
        with open(f"data/{filename}") as f:
            return json.load(f)
    except Exception:
        return {}


meta   = load_json("meta.json")
fire   = load_json("fire.json")
police = load_json("police.json")
sr311  = load_json("sr311.json")

fire_yearly   = to_df(fire.get("yearly", []))
police_yearly = to_df(police.get("yearly", []))
sr311_yearly  = to_df(sr311.get("yearly", []))

fire_ok   = not fire_yearly.empty and "total" in fire_yearly.columns
police_ok = not police_yearly.empty and "total" in police_yearly.columns
sr311_ok  = not sr311_yearly.empty and "total" in sr311_yearly.columns

# ── Banner ────────────────────────────────────────────────────────────────────
last_updated = meta.get("last_updated", "")
fire_cov     = meta.get("fire_coverage", "")
police_cov   = meta.get("police_coverage", "")
sr311_cov    = meta.get("sr311_coverage", "")

badges = f'<span class="bdg-date">Data as of {last_updated}</span>' if last_updated else ""
if fire_cov:
    badges += f'<span class="bdg-cov">&#128293; Fire: {fire_cov}</span>'
if police_cov:
    badges += f'<span class="bdg-cov">&#128659; Police: {police_cov}</span>'
if sr311_cov:
    badges += f'<span class="bdg-cov">&#128222; 311: {sr311_cov}</span>'

st.markdown(
    f"""
    <div class="banner">
      <div class="banner-title">&#128203; San Jos&eacute; Public Safety &amp; Services Intelligence</div>
      <div class="banner-sub">Fire Incidents &middot; Police Calls &middot; 311 Service Requests &middot; Official open data</div>
      <div class="banner-badges">{badges}</div>
    </div>
    """,
    unsafe_allow_html=True,
)

# ── KPI row ───────────────────────────────────────────────────────────────────
fire_total,   fire_pct   = yoy_change(fire_yearly)   if fire_ok   else (0, None)
police_total, police_pct = yoy_change(police_yearly) if police_ok else (0, None)
sr311_total,  sr311_pct  = yoy_change(sr311_yearly)  if sr311_ok  else (0, None)
all_total = fire_total + police_total + sr311_total

c1, c2, c3, c4 = st.columns(4)
with c1:
    st.markdown(kpi("Fire Incidents", fire_total, fire_pct, fire_cov or "—", C["fire"]), unsafe_allow_html=True)
with c2:
    st.markdown(kpi("Police Calls", police_total, police_pct, police_cov or "—", C["police"]), unsafe_allow_html=True)
with c3:
    st.markdown(kpi("311 Requests", sr311_total, sr311_pct, sr311_cov or "—", C["sr311"]), unsafe_allow_html=True)
with c4:
    st.markdown(kpi("Total Records", all_total, None, "across all datasets", C["accent"]), unsafe_allow_html=True)

st.markdown("<div style='height:8px'></div>", unsafe_allow_html=True)

# ── No-data warning ───────────────────────────────────────────────────────────
if not any([fire_ok, police_ok, sr311_ok]):
    st.warning("No data loaded yet. The daily refresh may still be running.")
    st.stop()

# ── Tabs ──────────────────────────────────────────────────────────────────────
tab_fire, tab_police, tab_311, tab_cross = st.tabs([
    "🔥 Fire Incidents",
    "🚔 Police Calls",
    "📞 311 Requests",
    "📊 Cross-Dataset",
])

# ═══════════════════════════════════════════════════════════════════════════════
# FIRE TAB
# ═══════════════════════════════════════════════════════════════════════════════
with tab_fire:
    if not fire_ok:
        nodata("Fire incident data is not yet available.")
    else:
        d = fire_yearly.sort_values("year") if "year" in fire_yearly.columns else fire_yearly

        col_l, col_r = st.columns(2)

        # ── Annual Incidents ──────────────────────────────────────────────────
        with col_l:
            card("Annual Fire + Medical Incidents", "Total incidents per year")
            peak_row = d.loc[d["total"].idxmax()]
            peak_year = int(peak_row["year"])
            peak_val  = int(peak_row["total"])

            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=d["year"], y=d["total"],
                mode="lines+markers",
                line=dict(color=C["fire"], width=2.5),
                marker=dict(size=7, color=C["fire"],
                            line=dict(color="#0d1526", width=2)),
                fill="tozeroy",
                fillcolor="rgba(249,115,22,0.08)",
                hovertemplate="<b>%{x}</b><br>%{y:,.0f} incidents<extra></extra>",
            ))
            fig.add_annotation(
                x=peak_year, y=peak_val,
                text=f"Peak: {fmt(peak_val)}",
                showarrow=True, arrowhead=2, arrowsize=1,
                arrowcolor="#f97316", font=dict(size=11, color="#f97316"),
                bgcolor="rgba(13,21,38,0.85)", bordercolor="#f97316",
                borderwidth=1, borderpad=4, ay=-38,
            )
            layout = _layout()
            layout["yaxis"]["tickformat"] = ",.0f"
            fig.update_layout(**layout)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

        # ── Call Types by Year ────────────────────────────────────────────────
        with col_r:
            card("Call Types by Year", "Medical vs fire vs other (stacked)")
            has_types = (
                "medical" in d.columns
                and "fire_other" in d.columns
                and d["medical"].sum() > 0
            )
            if has_types:
                fig2 = go.Figure()
                fig2.add_trace(go.Bar(
                    x=d["year"], y=safe_series(d, "medical"),
                    name="Medical", marker_color=C["medical"],
                    hovertemplate="%{x}: %{y:,.0f} medical<extra></extra>",
                ))
                fig2.add_trace(go.Bar(
                    x=d["year"], y=safe_series(d, "fire_other"),
                    name="Fire", marker_color=C["fire"],
                    hovertemplate="%{x}: %{y:,.0f} fire<extra></extra>",
                ))
                fig2.add_trace(go.Bar(
                    x=d["year"], y=safe_series(d, "other"),
                    name="Other", marker_color="#64748b",
                    hovertemplate="%{x}: %{y:,.0f} other<extra></extra>",
                ))
                layout2 = _layout(barmode="stack", showlegend=True)
                layout2["legend"] = dict(
                    bgcolor="rgba(0,0,0,0)", font=dict(color="#94a3b8", size=11),
                    orientation="h", y=1.08, x=0,
                )
                layout2["yaxis"]["tickformat"] = ",.0f"
                fig2.update_layout(**layout2)
                st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})
            else:
                nodata("Type classification not available — column names may differ across source CSVs.")

        # ── Row 2: Hourly + Incident Types ────────────────────────────────────
        col2l, col2r = st.columns(2)

        hourly_fire = to_df(fire.get("hourly", []))
        with col2l:
            card("Hour-of-Day Demand", "Call volume by hour, all years combined")
            if not hourly_fire.empty and "hour" in hourly_fire.columns:
                vals = hourly_fire.iloc[:, -1] if len(hourly_fire.columns) > 1 else hourly_fire["hour"]
                y_col = [c for c in hourly_fire.columns if c != "hour"][0] if len(hourly_fire.columns) > 1 else "hour"
                fig3 = go.Figure()
                fig3.add_trace(go.Bar(
                    x=hourly_fire["hour"],
                    y=hourly_fire[y_col],
                    marker_color=C["fire"],
                    marker_opacity=0.85,
                    hovertemplate="Hour %{x}:00<br>%{y:,.0f} calls<extra></extra>",
                ))
                layout3 = _layout()
                layout3["xaxis"]["title"] = dict(text="Hour of day", font=dict(size=11))
                layout3["yaxis"]["tickformat"] = ",.0f"
                fig3.update_layout(**layout3)
                st.plotly_chart(fig3, use_container_width=True, config={"displayModeBar": False})
            else:
                nodata("Hourly breakdown not available — time-of-day column not found in source data.")

        inc_types = to_df(fire.get("incident_types", []))
        with col2r:
            card("Top Incident Types", "All years combined")
            if not inc_types.empty and "type" in inc_types.columns and "count" in inc_types.columns:
                top12 = inc_types.head(12).sort_values("count", ascending=True)
                fig4 = go.Figure()
                fig4.add_trace(go.Bar(
                    x=top12["count"], y=top12["type"],
                    orientation="h",
                    marker_color=C["fire"],
                    marker_opacity=0.85,
                    hovertemplate="%{y}<br>%{x:,.0f} incidents<extra></extra>",
                ))
                layout4 = _layout()
                layout4["xaxis"]["tickformat"] = ",.0f"
                layout4["margin"]["l"] = 160
                fig4.update_layout(**layout4)
                st.plotly_chart(fig4, use_container_width=True, config={"displayModeBar": False})
            else:
                nodata("Incident type breakdown not available.")

        # ── Station Response Times ────────────────────────────────────────────
        st_resp = to_df(fire.get("station_response", []))
        if not st_resp.empty and "station" in st_resp.columns and "avg_response" in st_resp.columns:
            card("Station Response Times", "Average response time in minutes — green ≤ median, amber > median")
            st_resp = st_resp.sort_values("avg_response", ascending=True)
            median_resp = st_resp["avg_response"].median()
            colors = [C["sr311"] if v <= median_resp else C["accent"] for v in st_resp["avg_response"]]
            fig5 = go.Figure()
            fig5.add_trace(go.Bar(
                x=st_resp["avg_response"], y=st_resp["station"],
                orientation="h",
                marker_color=colors,
                hovertemplate="Station %{y}<br>%{x:.1f} min avg<extra></extra>",
            ))
            layout5 = _layout()
            layout5["xaxis"]["title"] = dict(text="Avg response (min)", font=dict(size=11))
            layout5["margin"]["l"] = 100
            fig5.update_layout(**layout5)
            st.plotly_chart(fig5, use_container_width=True, config={"displayModeBar": False})

# ═══════════════════════════════════════════════════════════════════════════════
# POLICE TAB
# ═══════════════════════════════════════════════════════════════════════════════
with tab_police:
    if not police_ok:
        nodata("Police call data is not yet available.")
    else:
        d = police_yearly.sort_values("year") if "year" in police_yearly.columns else police_yearly

        # Mini KPI tiles
        mk1, mk2, mk3 = st.columns(3)
        with mk1:
            st.markdown(kpi("Total Calls", police_total, police_pct, police_cov or "—", C["police"]), unsafe_allow_html=True)
        with mk2:
            cancel = police.get("cancel_rate", 0)
            st.markdown(kpi("Cancel Rate", f"{cancel}", None, "calls cancelled before dispatch", C["accent"]), unsafe_allow_html=True)
        with mk3:
            noreport = police.get("no_report_rate", 0)
            st.markdown(kpi("No-Report Rate", f"{noreport}", None, "resolved without report", C["sr311"]), unsafe_allow_html=True)

        st.markdown("<div style='height:4px'></div>", unsafe_allow_html=True)

        col_l, col_r = st.columns(2)

        with col_l:
            card("Annual Call Volume", "Total calls for service by year")
            fig = go.Figure()
            fig.add_trace(go.Bar(
                x=d["year"], y=d["total"],
                marker_color=C["police"],
                marker_opacity=0.85,
                hovertemplate="<b>%{x}</b><br>%{y:,.0f} calls<extra></extra>",
            ))
            layout = _layout()
            layout["yaxis"]["tickformat"] = ",.0f"
            fig.update_layout(**layout)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

        call_types = to_df(police.get("call_types", []))
        with col_r:
            card("Top Call Types", "12 most common call reasons")
            if not call_types.empty and "type" in call_types.columns and "count" in call_types.columns:
                top12 = call_types.head(12).sort_values("count", ascending=True)
                fig2 = go.Figure()
                fig2.add_trace(go.Bar(
                    x=top12["count"], y=top12["type"],
                    orientation="h",
                    marker_color=C["police"],
                    marker_opacity=0.85,
                    hovertemplate="%{y}<br>%{x:,.0f} calls<extra></extra>",
                ))
                layout2 = _layout()
                layout2["xaxis"]["tickformat"] = ",.0f"
                layout2["margin"]["l"] = 180
                fig2.update_layout(**layout2)
                st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})
            else:
                nodata("Call type breakdown not available.")

        dispos = to_df(police.get("dispositions", []))
        if not dispos.empty and "disposition" in dispos.columns and "count" in dispos.columns:
            card("Disposition Breakdown", "How calls were resolved — hover for percentage")
            dispos = dispos.sort_values("count", ascending=True)
            fig3 = go.Figure()
            hover = (
                [f"{row['disposition']}<br>{row['count']:,} calls ({row['pct']}%)"
                 for _, row in dispos.iterrows()]
                if "pct" in dispos.columns
                else [f"{row['disposition']}<br>{row['count']:,} calls"
                      for _, row in dispos.iterrows()]
            )
            fig3.add_trace(go.Bar(
                x=dispos["count"], y=dispos["disposition"],
                orientation="h",
                marker_color=C["police"],
                marker_opacity=0.75,
                hovertext=hover,
                hoverinfo="text",
            ))
            layout3 = _layout()
            layout3["xaxis"]["tickformat"] = ",.0f"
            layout3["margin"]["l"] = 160
            fig3.update_layout(**layout3)
            st.plotly_chart(fig3, use_container_width=True, config={"displayModeBar": False})

# ═══════════════════════════════════════════════════════════════════════════════
# 311 TAB
# ═══════════════════════════════════════════════════════════════════════════════
with tab_311:
    if not sr311_ok:
        nodata("311 service request data is not yet available.")
    else:
        d = sr311_yearly.sort_values("year") if "year" in sr311_yearly.columns else sr311_yearly

        col_l, col_r = st.columns(2)

        with col_l:
            card("Annual 311 Requests", "Total service requests per year")
            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=d["year"], y=d["total"],
                mode="lines+markers",
                line=dict(color=C["sr311"], width=2.5),
                marker=dict(size=7, color=C["sr311"],
                            line=dict(color="#0d1526", width=2)),
                fill="tozeroy",
                fillcolor="rgba(16,185,129,0.08)",
                hovertemplate="<b>%{x}</b><br>%{y:,.0f} requests<extra></extra>",
            ))
            layout = _layout()
            layout["yaxis"]["tickformat"] = ",.0f"
            fig.update_layout(**layout)
            st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})

        cats = to_df(sr311.get("categories", []))
        with col_r:
            card("Top Request Categories", "12 most common service request types")
            if not cats.empty and "category" in cats.columns and "count" in cats.columns:
                top12 = cats.head(12).sort_values("count", ascending=True)
                fig2 = go.Figure()
                fig2.add_trace(go.Bar(
                    x=top12["count"], y=top12["category"],
                    orientation="h",
                    marker_color=C["sr311"],
                    marker_opacity=0.85,
                    hovertemplate="%{y}<br>%{x:,.0f} requests<extra></extra>",
                ))
                layout2 = _layout()
                layout2["xaxis"]["tickformat"] = ",.0f"
                layout2["margin"]["l"] = 200
                fig2.update_layout(**layout2)
                st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})
            else:
                nodata("Category breakdown not available.")

        dist = to_df(sr311.get("district", []))
        if not dist.empty and "district" in dist.columns and "count" in dist.columns:
            card("Requests by Council District", "Total requests per district — amber = highest")
            dist_s = dist.sort_values("district")
            max_dist = dist_s["count"].max()
            bar_colors = [C["accent"] if v == max_dist else C["sr311"] for v in dist_s["count"]]
            fig3 = go.Figure()
            fig3.add_trace(go.Bar(
                x=dist_s["district"].astype(str), y=dist_s["count"],
                marker_color=bar_colors,
                marker_opacity=0.85,
                hovertemplate="District %{x}<br>%{y:,.0f} requests<extra></extra>",
            ))
            layout3 = _layout()
            layout3["yaxis"]["tickformat"] = ",.0f"
            fig3.update_layout(**layout3)
            st.plotly_chart(fig3, use_container_width=True, config={"displayModeBar": False})

# ═══════════════════════════════════════════════════════════════════════════════
# CROSS-DATASET TAB
# ═══════════════════════════════════════════════════════════════════════════════
with tab_cross:
    card(
        "Relative Trend (Index = 100 at first year)",
        "Each dataset's volume relative to its own starting point — reveals growth rates independent of scale",
    )

    datasets = [
        ("Fire Incidents", fire_yearly,   C["fire"],   "fire"),
        ("Police Calls",   police_yearly, C["police"], "police"),
        ("311 Requests",   sr311_yearly,  C["sr311"],  "sr311"),
    ]

    fig = go.Figure()
    any_indexed = False

    for label, df_raw, color, key in datasets:
        if df_raw.empty or "year" not in df_raw.columns or "total" not in df_raw.columns:
            continue
        df_s = df_raw.sort_values("year")
        if len(df_s) < 2:
            continue
        base = df_s["total"].iloc[0]
        if base == 0:
            continue
        indexed = df_s["total"] / base * 100
        fig.add_trace(go.Scatter(
            x=df_s["year"], y=indexed,
            mode="lines+markers",
            name=label,
            line=dict(color=color, width=2),
            marker=dict(size=6, color=color, line=dict(color="#0d1526", width=1.5)),
            hovertemplate=f"<b>{label}</b><br>%{{x}}: %{{y:.1f}} (index)<extra></extra>",
        ))
        any_indexed = True

    if any_indexed:
        fig.add_hline(y=100, line_dash="dot", line_color="#334155",
                      annotation_text="Baseline (100)", annotation_font_color="#64748b",
                      annotation_font_size=10)
        layout = _layout(showlegend=True)
        layout["legend"] = dict(
            bgcolor="rgba(13,21,38,0.9)", bordercolor="#1a2744", borderwidth=1,
            font=dict(color="#94a3b8", size=12), x=0.01, y=0.99,
        )
        layout["yaxis"]["title"] = dict(text="Index (first year = 100)", font=dict(size=11))
        layout["margin"]["t"] = 12
        fig.update_layout(**layout)
        st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
    else:
        nodata("Not enough data for indexed comparison (need at least 2 years per dataset).")

    st.markdown("<div style='height:16px'></div>", unsafe_allow_html=True)
    card("Dataset Summary")

    rows = []
    for label, df_raw, _, key in datasets:
        if df_raw.empty or "total" not in df_raw.columns:
            rows.append({"Dataset": label, "Total Records": "—", "Coverage": "—", "Peak Year": "—", "Peak Count": "—"})
            continue
        df_s = df_raw.sort_values("year") if "year" in df_raw.columns else df_raw
        total = int(df_s["total"].sum())
        years = df_s["year"].tolist() if "year" in df_s.columns else []
        coverage = f"{int(years[0])}–{int(years[-1])}" if len(years) >= 2 else (str(int(years[0])) if years else "—")
        peak_idx = df_s["total"].idxmax()
        peak_year = int(df_s.loc[peak_idx, "year"]) if "year" in df_s.columns else "—"
        peak_count = int(df_s.loc[peak_idx, "total"])
        rows.append({
            "Dataset": label,
            "Total Records": f"{total:,}",
            "Coverage": coverage,
            "Peak Year": str(peak_year),
            "Peak Count": f"{peak_count:,}",
        })

    summary_df = pd.DataFrame(rows)
    st.dataframe(
        summary_df,
        use_container_width=True,
        hide_index=True,
    )
