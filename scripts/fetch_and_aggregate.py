#!/usr/bin/env python3
"""
Fetch data from San José Open Data Portal, compute compact aggregations,
and write docs/data/*.json for the static GitHub Pages dashboard.

Run this script from the repository root:
    python scripts/fetch_and_aggregate.py
"""
import json
import sys
from pathlib import Path
from datetime import datetime
import pandas as pd
import requests
from io import StringIO

OUT_DIR = Path(__file__).parent.parent / "docs" / "data"
OUT_DIR.mkdir(parents=True, exist_ok=True)

HEADERS = {"User-Agent": "SJ-PublicSafety-Dashboard/2.0 (github.com/rohitDurbha)"}

FIRE_URLS = {
    2018: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/af9983fb-c595-4cdf-a849-e597fa8c39a0/download/fire_incident_2018.csv",
    2019: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/2201d98a-65cf-428d-8be0-98e7041291e2/download/fire_incident_2019.csv",
    2020: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/c23db08c-6df9-41be-a08c-1d00f9b01dcf/download/san-jose-fire-incidents-data-2020.csv",
    2021: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/4b8be3ec-3bbd-446a-9f37-af0143d2b808/download/sanjosefireincidentdata_2021.csv",
    2022: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/545910d5-f787-4dc5-821d-b8fd64cd7cfc/download/sanjosefireincidentdata_2022.csv",
    2023: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/5c8dc717-1738-49e1-b063-10afd38d9423/download/sanjosefireincidentdata-2023.csv",
    2024: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/bf5cfcb6-c2b3-460f-be93-24d18e9ef793/download/sanjosefireincidentdata-2024.csv",
    2025: "https://data.sanjoseca.gov/dataset/8160209b-6da1-44d2-802b-c156a4b6feaf/resource/870c9ed5-bab3-403e-8cf1-c234c15ac7c5/download/sanjosefireincidentdata-2025.csv",
}

POLICE_QUARTERLY_BASE = "https://data.sanjoseca.gov/dataset/c414a023-8e2c-4ed0-a0e0-2731913161a1/resource/{rid}/download/{fname}"
POLICE_QUARTERLY = {
    "2021_Q1": ("0c2871c4-18fd-4b34-88e9-8d0a2164d479", "policecalls2021-q1.csv"),
    "2022_Q1": ("3e67e7dc-d949-494b-ae57-c4eca13fe625", "policecalls2022-q1.csv"),
    "2023_Q1": ("c7c8c01e-5230-42ac-a0fb-d1c9d6427f9c", "policecalls2023-q1.csv"),
    "2023_Q2": ("2b0b8ebe-89f4-44ef-9e87-904ae362d9ec", "policecalls2023-q2.csv"),
}

SR311_BASE = "https://data.sanjoseca.gov/dataset/5bd6605f-43fc-4ccc-b80b-3c15b5a02319/resource/{rid}/download/{fname}"
SR311_URLS = {
    2019: ("c5c5034a-b238-440c-84b5-5654799ca159", "311-service-requests-2019.csv"),
    2021: ("4b0563f3-ed85-4889-8c39-05f160dbe0eb", "311-service-requests-2021.csv"),
    2023: ("00b1c1ba-b83e-40a0-8260-e634c57e4fcc", "311-service-requests-2023.csv"),
    2024: ("ac55d3cd-b4fe-4f96-bf12-4ce3191c8bd4", "311-service-requests-2024.csv"),
}


def fetch_csv(url, timeout=60):
    try:
        resp = requests.get(url, headers=HEADERS, timeout=timeout, allow_redirects=True)
        resp.raise_for_status()
        content = resp.content.decode("utf-8-sig", errors="replace")
        return pd.read_csv(StringIO(content), low_memory=False)
    except Exception as e:
        print(f"  SKIP {url}: {e}", file=sys.stderr)
        return None


def normalize_col(df, candidates):
    lower = {c.lower().strip().replace(" ", "_"): c for c in df.columns}
    # also map with spaces preserved
    lower_space = {c.lower().strip(): c for c in df.columns}
    for c in candidates:
        key = c.lower().replace(" ", "_")
        if key in lower:
            return lower[key]
        key_space = c.lower()
        if key_space in lower_space:
            return lower_space[key_space]
    return None


def parse_datetime(df, col):
    return pd.to_datetime(df[col], errors="coerce", infer_datetime_format=True)


def to_records(df):
    return [
        {k: (None if (isinstance(v, float) and pd.isna(v)) else v) for k, v in row.items()}
        for row in df.to_dict("records")
    ]


def fetch_fire_data():
    frames = []
    logged_cols = False
    for year, url in FIRE_URLS.items():
        print(f"  Fetching fire {year}…")
        df = fetch_csv(url)
        if df is None:
            continue
        if not logged_cols:
            print(f"  [debug] fire columns: {list(df.columns)}", file=sys.stderr)
            logged_cols = True
        df["_year"] = year
        date_col = normalize_col(df, [
            "alarm_dttm", "alarm_date", "incident_date", "date", "call_date",
            "received_dttm", "dispatch_dttm", "alarm_dt", "incident_dt",
            "alm_dttm", "alarm_datetime", "call_datetime", "event_date",
            "creation_date", "created_date", "open_dt",
            "date_time_of_event", "event_datetime", "incident_datetime",
            "call_received_datetime", "time_of_event",
        ])
        # Compute response time from raw timestamps when no pre-computed column exists
        resp_raw_col = normalize_col(df, ["dispatched_time", "dispatch_time"])
        scene_raw_col = normalize_col(df, ["unit_on_scene_timestamp", "on_scene_timestamp",
                                           "arrival_time", "unit_arrival_time"])
        if resp_raw_col and scene_raw_col and "_response_min_computed" not in df.columns:
            t_disp  = pd.to_datetime(df[resp_raw_col],  errors="coerce")
            t_scene = pd.to_datetime(df[scene_raw_col], errors="coerce")
            diff = (t_scene - t_disp).dt.total_seconds() / 60
            # Only keep plausible values (1 sec to 60 min)
            df["_response_min_computed"] = diff.where((diff > 0.017) & (diff < 60))
        if date_col:
            dt = parse_datetime(df, date_col)
            df["_month"] = dt.dt.month
            df["_hour"] = dt.dt.hour
        frames.append(df)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def aggregate_fire(df):
    if df.empty:
        return {}
    result = {}

    type_col = normalize_col(df, [
        "incident_type", "call_type", "type", "type_desc", "call_type_desc",
        "event_type", "incident_type_description", "final_incident_type",
        "situation_found", "call_type_final", "call_final_disposition",
        "incident_description", "category",
    ])

    if type_col:
        s = df[type_col].str.upper().fillna("OTHER")
        df = df.copy()
        df["_medical"]   = s.str.contains("MEDICAL|EMS|AMBULANCE", na=False).astype(int)
        df["_fire_other"] = (
            s.str.contains("FIRE", na=False) & ~s.str.contains("MEDICAL|EMS", na=False)
        ).astype(int)
        df["_other"] = (
            ~s.str.contains("MEDICAL|EMS|AMBULANCE|FIRE", na=False)
        ).astype(int)

    yearly = (
        df.groupby("_year")
        .agg(total=("_year", "size"))
        .reset_index()
        .rename(columns={"_year": "year"})
    )
    if type_col:
        ty = (
            df.groupby("_year")
            .agg(medical=("_medical", "sum"),
                 fire_other=("_fire_other", "sum"),
                 other=("_other", "sum"))
            .reset_index()
            .rename(columns={"_year": "year"})
        )
        yearly = yearly.merge(ty, on="year", how="left")
    result["yearly"] = to_records(yearly.sort_values("year"))

    # Monthly aggregation
    if "_month" in df.columns:
        monthly = (
            df.groupby(["_year", "_month"])
            .size()
            .reset_index(name="count")
        )
        monthly.columns = ["year", "month", "count"]
        result["monthly"] = to_records(monthly.sort_values(["year", "month"]))

    if "_hour" in df.columns and type_col:
        hourly = (
            df.groupby("_hour")
            .agg(medical=("_medical", "sum"),
                 fire_other=("_fire_other", "sum"),
                 other=("_other", "sum"))
            .reset_index()
            .rename(columns={"_hour": "hour"})
        )
        result["hourly"] = to_records(hourly.sort_values("hour"))
    elif "_hour" in df.columns:
        hourly = (
            df.groupby("_hour")
            .size()
            .reset_index(name="total")
            .rename(columns={"_hour": "hour"})
        )
        result["hourly"] = to_records(hourly.sort_values("hour"))

    resp_col    = normalize_col(df, [
        "_response_min_computed",
        "response_min", "response_time", "resp_time", "unit_response_time",
        "response_time_min", "turnout_time", "travel_time", "chute_time",
    ])
    station_col = normalize_col(df, [
        "station", "fire_station", "station_area", "unit_station", "station_number",
    ])
    if resp_col and station_col:
        df[resp_col] = pd.to_numeric(df[resp_col], errors="coerce")
        st_stats = (
            df.groupby(station_col)
            .agg(avg_response=(resp_col, "mean"), incidents=(resp_col, "size"))
            .reset_index()
        )
        st_stats = st_stats[st_stats["incidents"] > 50]
        st_stats["avg_response"] = st_stats["avg_response"].round(1)
        result["station_response"] = to_records(
            st_stats.rename(columns={station_col: "station"}).sort_values("avg_response")
        )

    if type_col:
        top_types = df[type_col].value_counts().head(20).reset_index()
        top_types.columns = ["type", "count"]
        result["incident_types"] = to_records(top_types)

    years = sorted(df["_year"].dropna().unique().tolist())
    result["meta"] = {
        "coverage": f"{min(years)}–{max(years)}" if years else "unknown",
        "total_records": len(df),
        "last_updated": datetime.utcnow().strftime("%Y-%m-%d"),
    }
    return result


def fetch_police_data():
    frames = []
    for key, (rid, fname) in POLICE_QUARTERLY.items():
        url = POLICE_QUARTERLY_BASE.format(rid=rid, fname=fname)
        print(f"  Fetching police {key}…")
        df = fetch_csv(url)
        if df is None:
            continue
        df["_year"] = int(key[:4])
        frames.append(df)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def aggregate_police(df):
    if df.empty:
        return {}
    result = {}

    type_col = normalize_col(df, [
        "call_type", "type_desc", "type", "event_type", "call_type_desc",
        "incident_type", "call_description", "final_call_type", "call_type_final",
        "cad_call_type", "call_nature",
    ])
    if type_col:
        top = df[type_col].value_counts().head(20).reset_index()
        top.columns = ["type", "count"]
        result["call_types"] = to_records(top)

    disp_col = normalize_col(df, [
        "disposition", "final_disposition", "dispo", "call_disposition",
        "final_dispo", "unit_disposition", "event_disposition",
    ])
    if disp_col:
        dispos = df[disp_col].value_counts().head(10).reset_index()
        dispos.columns = ["disposition", "count"]
        total = dispos["count"].sum()
        dispos["pct"] = (dispos["count"] / total * 100).round(1)
        result["dispositions"] = to_records(dispos)
        result["cancel_rate"] = round(
            df[disp_col].str.upper().str.contains("CANCEL", na=False).sum() / len(df) * 100, 1
        )
        result["no_report_rate"] = round(
            df[disp_col].str.upper().str.contains("NO REPORT", na=False).sum() / len(df) * 100, 1
        )

    yearly = (
        df.groupby("_year")
        .size()
        .reset_index(name="total")
        .rename(columns={"_year": "year"})
    )
    result["yearly"] = to_records(yearly.sort_values("year"))
    result["total_records"] = len(df)
    years = sorted(df["_year"].dropna().unique().tolist())
    result["meta"] = {
        "coverage": f"{min(years)}–{max(years)}" if years else "unknown",
        "total_records": len(df),
        "last_updated": datetime.utcnow().strftime("%Y-%m-%d"),
    }
    return result


def fetch_311_data():
    frames = []
    for year, (rid, fname) in SR311_URLS.items():
        url = SR311_BASE.format(rid=rid, fname=fname)
        print(f"  Fetching 311 {year}…")
        df = fetch_csv(url)
        if df is None:
            continue
        df["_year"] = year
        frames.append(df)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def aggregate_311(df):
    if df.empty:
        return {}
    result = {}

    cat_col = normalize_col(df, [
        "service_type", "category", "request_type", "service_name",
        "problem_category", "request_category", "service_request_type",
        "sr_type", "call_reason", "call_type",
    ])
    if cat_col:
        cats = df[cat_col].value_counts().head(20).reset_index()
        cats.columns = ["category", "count"]
        result["categories"] = to_records(cats)

    dist_col = normalize_col(df, [
        "district", "council_district", "neighborhood", "geo_district",
        "political_district", "supervisor_district", "planning_district",
    ])
    if dist_col:
        dist = (
            df.groupby(dist_col)
            .size()
            .reset_index(name="count")
            .rename(columns={dist_col: "district"})
            .sort_values("count", ascending=False)
        )
        result["district"] = to_records(dist)

    yearly = (
        df.groupby("_year")
        .size()
        .reset_index(name="total")
        .rename(columns={"_year": "year"})
    )
    result["yearly"] = to_records(yearly.sort_values("year"))
    result["total_records"] = len(df)
    years = sorted(df["_year"].dropna().unique().tolist())
    result["meta"] = {
        "coverage": f"{min(years)}–{max(years)}" if years else "unknown",
        "total_records": len(df),
        "last_updated": datetime.utcnow().strftime("%Y-%m-%d"),
    }
    return result


def main():
    print("=== San José Public Safety Dashboard — Data Refresh ===")

    fire_df   = fetch_fire_data()
    fire_data = aggregate_fire(fire_df)
    print(f"  Fire: {len(fire_df)} rows, {fire_data.get('meta', {}).get('coverage', 'none')}")

    police_df   = fetch_police_data()
    police_data = aggregate_police(police_df)
    print(f"  Police: {len(police_df)} rows, {police_data.get('meta', {}).get('coverage', 'none')}")

    sr311_df   = fetch_311_data()
    sr311_data = aggregate_311(sr311_df)
    print(f"  311: {len(sr311_df)} rows, {sr311_data.get('meta', {}).get('coverage', 'none')}")

    meta = {
        "last_updated":    datetime.utcnow().strftime("%Y-%m-%d"),
        "fire_coverage":   fire_data.get("meta", {}).get("coverage", "unknown"),
        "police_coverage": police_data.get("meta", {}).get("coverage", "unknown"),
        "sr311_coverage":  sr311_data.get("meta", {}).get("coverage", "unknown"),
    }

    for name, data in [("meta", meta), ("fire", fire_data), ("police", police_data), ("sr311", sr311_data)]:
        path = OUT_DIR / f"{name}.json"
        with open(path, "w") as f:
            json.dump(data, f, separators=(",", ":"), default=str)
        print(f"  Wrote {path} ({path.stat().st_size / 1024:.1f} KB)")

    print("Done.")


if __name__ == "__main__":
    main()
