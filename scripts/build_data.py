#!/usr/bin/env python3
"""Build compact JSON for the city public safety site.

Every city gets one file in docs/data/cities/ and a shared docs/data/index.json
holds the yearly series used for cross-city comparison.

Socrata portals (San Francisco, Seattle, Chicago, New York) are aggregated on the
server with SoQL, so only small grouped results travel over the network. San José
runs CKAN without a query API, so its yearly CSV files are found through the CKAN
package API and aggregated one file at a time with pandas.

Run from the repository root:
    python scripts/build_data.py            # every city
    python scripts/build_data.py seattle    # one city, others keep their old file
"""

from __future__ import annotations

import json
import re
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from io import StringIO
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "data"
CITY_OUT = OUT / "cities"
H = {"User-Agent": "city-safety-dashboard (github.com/rohitDurbha/sj-public-safety-dashboard)"}

TODAY = date.today()
LFY = TODAY.year - 1  # last full calendar year
YEAR_FROM = 2016
MONTH_FROM = 2019
BIN = 0.5  # response time histogram bin, minutes
MAX_MIN = 60


def log(*a):
    print(*a, flush=True)


# ---------------------------------------------------------------- config


@dataclass
class Src:
    domain: str
    ds: str
    date: str
    cat: str | None = None
    where: str | None = None
    heat: bool = True
    resp_seconds: tuple[str, str] | None = None  # (column, validity filter)
    resp_pair: tuple[str, str] | None = None  # (start column, end column)
    year_from: int = YEAR_FROM
    top_drop: str | None = None  # category left out of the top list, used when a where filter is too slow there

    @property
    def page(self) -> str:
        return f"https://{self.domain}/d/{self.ds}"


@dataclass
class Stream:
    label: str
    sources: list[Src] = field(default_factory=list)
    resp_def: str | None = None
    note: str | None = None


SF = "data.sfgov.org"
SEA = "data.seattle.gov"
CHI = "data.cityofchicago.org"
NYC = "data.cityofnewyork.us"
SCC = "data.sccgov.org"

CITIES: list[dict] = [
    {
        "slug": "san-jose",
        "name": "San José",
        "state": "CA",
        "population": 1013240,
        "portal": "https://data.sanjoseca.gov",
        "ckan": True,
    },
    {
        "slug": "san-diego",
        "name": "San Diego",
        "state": "CA",
        "population": 1386932,
        "portal": "https://data.sandiego.gov",
        "csv_yearly": True,
    },
    {
        "slug": "santa-clara-county",
        "name": "Santa Clara County",
        "state": "CA",
        "population": 190540,
        "portal": "https://data.sccgov.org",
        "streams": {
            "crime": Stream(
                "Reported crimes",
                [Src(SCC, "n9u6-aijz", "incident_datetime", "parent_incident_type", year_from=2025)],
                note="Sheriff's Office CAD data covering unincorporated areas and contract cities (Cupertino, Saratoga, Los Altos Hills). Population is for the served area, not the full county. Data before 2025 is excluded because the portal shows inconsistent historical counts from a CAD system migration.",
            ),
        },
    },
    {
        "slug": "san-francisco",
        "name": "San Francisco",
        "state": "CA",
        "population": 873965,
        "portal": "https://data.sfgov.org",
        "streams": {
            "fire": Stream(
                "Fire and EMS calls",
                [
                    Src(
                        SF,
                        "nuek-vuh3",
                        "received_dttm",
                        "call_type",
                        where="unit_sequence_in_call_dispatch = 1",
                        resp_pair=("received_dttm", "on_scene_dttm"),
                    )
                ],
                resp_def="Call received to on scene for the first unit dispatched",
                note="One row per call, using the first unit dispatched.",
            ),
            "police": Stream(
                "Police calls for service",
                [Src(SF, "2zdj-bwza", "received_datetime", "call_type_final_desc")],
                note="Includes calls officers start themselves, such as passing calls and traffic stops.",
            ),
            "crime": Stream(
                "Reported crimes",
                [Src(SF, "wg3w-h783", "incident_datetime", "incident_category", year_from=2018)],
                note="Counts offense records, so one incident with two offenses counts twice.",
            ),
            "311": Stream("311 requests", [Src(SF, "vw6y-z8j6", "requested_datetime", "service_name")]),
        },
    },
    {
        "slug": "seattle",
        "name": "Seattle",
        "state": "WA",
        "population": 737015,
        "portal": "https://data.seattle.gov",
        "streams": {
            "fire": Stream("Fire and EMS calls", [Src(SEA, "kzjm-xkqj", "datetime", "type")]),
            "police": Stream(
                "Police calls for service",
                [Src(SEA, "33kz-ixgy", "cad_event_original_time_queued", "final_call_type")],
            ),
            "crime": Stream(
                "Reported crimes",
                [Src(SEA, "tazs-3rd5", "offense_date", "nibrs_offense_code_description")],
                note="Counts NIBRS offense records.",
            ),
            "311": Stream(
                "311 requests", [Src(SEA, "5ngg-rpne", "createddate", "webintakeservicerequests")]
            ),
        },
    },
    {
        "slug": "chicago",
        "name": "Chicago",
        "state": "IL",
        "population": 2746388,
        "portal": "https://data.cityofchicago.org",
        "streams": {
            "crime": Stream("Reported crimes", [Src(CHI, "ijzp-q8t2", "date", "primary_type")]),
            "311": Stream(
                "311 requests",
                [
                    Src(
                        CHI,
                        "v6vf-nfxy",
                        "created_date",
                        "sr_type",
                        where="sr_type != '311 INFORMATION ONLY CALL'",
                        year_from=2019,
                        top_drop="311 INFORMATION ONLY CALL",
                    )
                ],
                note="Information only calls are left out so the count reflects service requests.",
            ),
        },
    },
    {
        "slug": "new-york",
        "name": "New York",
        "state": "NY",
        "population": 8804190,
        "portal": "https://opendata.cityofnewyork.us",
        "streams": {
            "fire": Stream(
                "Fire and EMS calls",
                [
                    Src(
                        NYC,
                        "8m42-w767",
                        "incident_datetime",
                        "incident_classification_group",
                        where="incident_classification_group not like 'Medical%'",
                        resp_seconds=("incident_response_seconds_qy", "valid_incident_rspns_time_indc = 'Y'"),
                    ),
                    Src(
                        NYC,
                        "76xm-jjuj",
                        "incident_datetime",
                        "final_call_type",
                        resp_seconds=("incident_response_seconds_qy", "valid_incident_rspns_time_indc = 'Y'"),
                    ),
                ],
                resp_def="Incident created to first unit on scene",
                note="FDNY fire incidents plus EMS incidents. Fire unit responses to medical calls are left out because EMS already counts them.",
            ),
            "police": Stream(
                "Police calls for service",
                [
                    Src(NYC, "d6zx-ckhd", "create_date", "typ_desc", year_from=2018),
                    Src(NYC, "n2zq-pubd", "create_date", "typ_desc", year_from=2018),
                ],
                note="Includes officer initiated activity such as directed patrols and transit station checks, which makes the total much larger than in other cities.",
            ),
            "crime": Stream(
                "Reported crimes",
                [
                    Src(NYC, "qgea-i56i", "cmplnt_fr_dt", "ofns_desc", heat=False),
                    Src(NYC, "5uac-w243", "cmplnt_fr_dt", "ofns_desc", heat=False),
                ],
                note="NYPD complaints by the date the offense began.",
            ),
            "311": Stream(
                "311 requests",
                [Src(NYC, "erm2-nwe9", "created_date", "complaint_type", year_from=2020)],
            ),
        },
    },
]


# ---------------------------------------------------------------- helpers


class Agg:
    """Running counts for one stream, filled from either SoQL or pandas."""

    def __init__(self):
        self.yearly: Counter = Counter()
        self.monthly: Counter = Counter()
        self.heat: Counter = Counter()  # (dow Sunday=0, hour)
        self.top: dict[int, Counter] = defaultdict(Counter)
        self.resp: dict[int, Counter] = defaultdict(Counter)  # year -> bin -> n
        self.cat_yearly: dict[str, Counter] = defaultdict(Counter)  # category -> {year: count}
        self.last: str | None = None
        self.has_heat = False

    def merge(self, o: "Agg"):
        self.yearly.update(o.yearly)
        self.monthly.update(o.monthly)
        self.heat.update(o.heat)
        for y, c in o.top.items():
            self.top[y].update(c)
        for y, c in o.resp.items():
            self.resp[y].update(c)
        for cat, c in o.cat_yearly.items():
            self.cat_yearly[cat].update(c)
        if o.last and (not self.last or o.last > self.last):
            self.last = o.last
        self.has_heat = self.has_heat or o.has_heat


def soql(domain: str, ds: str, tries: int = 4, **params) -> list[dict]:
    url = f"https://{domain}/resource/{ds}.json"
    params = {f"${k}": v for k, v in params.items()}
    params.setdefault("$limit", 50000)
    for i in range(tries):
        try:
            r = requests.get(url, params=params, headers=H, timeout=900)
            r.raise_for_status()
            return r.json()
        except Exception as e:  # noqa: BLE001
            if i == tries - 1:
                raise
            log(f"    retry {ds} after {e}")
            time.sleep(10 * (i + 1))
    return []


def to_bin(minutes: float) -> float:
    return round((minutes // BIN) * BIN, 1)


def resp_summary(hist: Counter) -> dict | None:
    n = sum(hist.values())
    if n < 500:
        return None
    out = {"n": n}
    for name, q in (("median", 0.5), ("p90", 0.9)):
        target, run = q * n, 0
        for b in sorted(hist):
            if run + hist[b] >= target:
                frac = (target - run) / hist[b]
                out[name] = round(b + frac * BIN, 1)
                break
            run += hist[b]
    out["hist"] = [[b, hist[b]] for b in sorted(hist) if b < 30]
    return out


# ---------------------------------------------------------------- socrata


def agg_socrata(s: Src) -> Agg:
    a = Agg()
    d = s.date
    base = f"{d} >= '{s.year_from}-01-01T00:00:00' AND {d} < '{TODAY.isoformat()}T23:59:59'"
    if s.where:
        base += f" AND ({s.where})"
    lfy = f"{d} >= '{LFY}-01-01T00:00:00' AND {d} < '{LFY + 1}-01-01T00:00:00'"

    rows = soql(s.domain, s.ds, select=f"date_extract_y({d}) AS y, count(*) AS n", where=base,
                group=f"date_extract_y({d})")
    for r in rows:
        a.yearly[int(r["y"])] += int(r["n"])
    log(f"    {s.ds} yearly {dict(sorted(a.yearly.items()))}")

    mf = max(MONTH_FROM, s.year_from)
    rows = soql(s.domain, s.ds, select=f"date_trunc_ym({d}) AS m, count(*) AS n",
                where=f"{base} AND {d} >= '{mf}-01-01T00:00:00'", group=f"date_trunc_ym({d})")
    for r in rows:
        a.monthly[r["m"][:7]] += int(r["n"])

    rows = soql(s.domain, s.ds, select=f"max({d}) AS hi", where=base)
    if rows and rows[0].get("hi"):
        a.last = rows[0]["hi"][:10]

    if s.heat:
        rows = soql(s.domain, s.ds,
                    select=f"date_extract_dow({d}) AS w, date_extract_hh({d}) AS h, count(*) AS n",
                    where=f"{base} AND {lfy}", group=f"date_extract_dow({d}), date_extract_hh({d})")
        for r in rows:
            a.heat[(int(r["w"]), int(r["h"]))] += int(r["n"])
        a.has_heat = bool(rows)

    if s.cat:
        for y in (LFY, LFY - 1):
            yw = f"{d} >= '{y}-01-01T00:00:00' AND {d} < '{y + 1}-01-01T00:00:00'"
            tw = yw if s.top_drop else f"{base} AND {yw}"
            rows = soql(s.domain, s.ds, select=f"{s.cat} AS k, count(*) AS n",
                        where=tw, group=s.cat, order="n DESC", limit=80)
            for r in rows:
                k = (r.get("k") or "").strip()
                if k and k != s.top_drop:
                    a.top[y][k] += int(r["n"])

        # Category-by-year breakdown for the top categories across all years
        rows = soql(s.domain, s.ds,
                    select=f"date_extract_y({d}) AS y, {s.cat} AS k, count(*) AS n",
                    where=base, group=f"date_extract_y({d}), {s.cat}",
                    order="n DESC", limit=50000)
        for r in rows:
            k = (r.get("k") or "").strip()
            if k and k != s.top_drop:
                a.cat_yearly[k][int(r["y"])] += int(r["n"])

    if s.resp_seconds:
        col, valid = s.resp_seconds
        rows = soql(s.domain, s.ds, select=f"{col} AS s, count(*) AS n",
                    where=f"{base} AND {lfy} AND {valid} AND {col} > 0 AND {col} < {MAX_MIN * 60}",
                    group=col)
        for r in rows:
            a.resp[LFY][to_bin(float(r["s"]) / 60)] += int(r["n"])

    if s.resp_pair:
        c0, c1 = s.resp_pair
        off = 0
        while True:
            rows = soql(s.domain, s.ds, select=f"{c0}, {c1}",
                        where=f"{base} AND {lfy} AND {c1} IS NOT NULL", order=":id", limit=50000, offset=off)
            if not rows:
                break
            df = pd.DataFrame(rows)
            mins = (pd.to_datetime(df[c1]) - pd.to_datetime(df[c0])).dt.total_seconds() / 60
            mins = mins[(mins > 0) & (mins < MAX_MIN)]
            a.resp[LFY].update(Counter(to_bin(m) for m in mins))
            off += len(rows)
            if len(rows) < 50000 or off > 1_500_000:
                break
        log(f"    {s.ds} response rows {off}")
    return a


# ---------------------------------------------------------------- san josé (ckan)

SJ_PACKAGES = {
    "fire": "8160209b-6da1-44d2-802b-c156a4b6feaf",
    "police": "c414a023-8e2c-4ed0-a0e0-2731913161a1",
    "311": "5bd6605f-43fc-4ccc-b80b-3c15b5a02319",
}
SJ_DATE = {
    "fire": ["date_time_of_event"],
    "police": ["start_date", "offense_date", "report_date", "cdts"],
    "311": ["date_created", "created_date", "date_opened", "requested_datetime", "open_date"],
}
SJ_CAT = {
    "fire": ["final_incident_category", "final_incident_type"],
    "police": ["call_type", "calltype_code"],
    "311": ["service_type", "category", "request_type", "service_name"],
}


def _key(c: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", c.strip().lower()).strip("_")


def _pick(df: pd.DataFrame, names: list[str]) -> str | None:
    keys = {_key(c): c for c in df.columns}
    for n in names:
        if n in keys:
            return keys[n]
    return None


def _guess_date(df: pd.DataFrame) -> str | None:
    for c in df.columns:
        k = _key(c)
        if "date" in k or "time" in k or k.endswith("dttm"):
            parsed = pd.to_datetime(df[c].head(200), errors="coerce", format="mixed")
            if parsed.notna().mean() > 0.8 and parsed.dt.hour.nunique() > 1:
                return c
    return None


def ckan_resources(pkg: str) -> list[tuple[str, str]]:
    r = requests.get("https://data.sanjoseca.gov/api/3/action/package_show", params={"id": pkg},
                     headers=H, timeout=90)
    r.raise_for_status()
    out = []
    for res in r.json()["result"]["resources"]:
        if (res.get("format") or "").upper() != "CSV":
            continue
        m = re.search(r"(20\d\d)", res.get("name") or res.get("url"))
        if m and int(m.group(1)) >= YEAR_FROM:
            out.append((res.get("name") or "", res["url"]))
    return out


def agg_sj_stream(kind: str) -> tuple[Agg, list[dict]]:
    a = Agg()
    files = ckan_resources(SJ_PACKAGES[kind])
    logged = False
    for name, url in files:
        try:
            r = requests.get(url, headers=H, timeout=300)
            r.raise_for_status()
            df = pd.read_csv(StringIO(r.content.decode("utf-8-sig", errors="replace")), low_memory=False)
        except Exception as e:  # noqa: BLE001
            log(f"    SKIP {name}: {e}")
            continue
        if not logged:
            log(f"    [{kind}] columns: {list(df.columns)}")
            logged = True
        dcol = _pick(df, SJ_DATE[kind]) or _guess_date(df)
        if not dcol:
            log(f"    SKIP {name}: no date column")
            continue
        dt = pd.to_datetime(df[dcol], errors="coerce", format="mixed")
        if kind == "police":
            tcol = _pick(df, ["offense_time"])
            if dcol and _key(dcol) == "offense_date" and tcol:
                dt = pd.to_datetime(df[dcol].astype(str).str[:10] + " " + df[tcol].astype(str),
                                    errors="coerce", format="mixed")
        ok = dt.notna() & (dt.dt.year >= YEAR_FROM) & (dt.dt.date <= TODAY)
        df, dt = df[ok], dt[ok]
        a.yearly.update(dt.dt.year.value_counts().to_dict())
        mdt = dt[dt.dt.year >= MONTH_FROM]
        a.monthly.update(mdt.dt.strftime("%Y-%m").value_counts().to_dict())
        if len(dt):
            hi = dt.max().date().isoformat()
            a.last = max(a.last or hi, hi)
        ly = dt.dt.year == LFY
        if ly.any() and dt[ly].dt.hour.nunique() > 1:
            w = (dt[ly].dt.dayofweek + 1) % 7  # pandas Monday=0, output Sunday=0
            a.heat.update(Counter(zip(w.tolist(), dt[ly].dt.hour.tolist())))
            a.has_heat = True
        ccol = _pick(df, SJ_CAT[kind])
        if ccol:
            for y in (LFY, LFY - 1):
                sel = df.loc[dt.dt.year == y, ccol].dropna().astype(str).str.strip()
                a.top[y].update(sel[sel != ""].value_counts().to_dict())
            # Category-by-year breakdown
            cats = df[ccol].dropna().astype(str).str.strip()
            years = dt.dt.year
            for cat, year in zip(cats, years):
                if cat:
                    a.cat_yearly[cat][int(year)] += 1
        if kind == "fire":
            ecol = _pick(df, ["unit_on_scene_timestamp"])
            if ecol:
                mins = (pd.to_datetime(df[ecol], errors="coerce", format="mixed") - dt).dt.total_seconds() / 60
                good = (mins > 0) & (mins < MAX_MIN)
                for y, grp in mins[good].groupby(dt[good].dt.year):
                    a.resp[int(y)].update(Counter(to_bin(m) for m in grp))
        log(f"    {name}: {ok.sum()} rows")
    sources = [{"name": n, "url": u} for n, u in files]
    return a, sources


SJ_STREAMS = {
    "fire": Stream("Fire and EMS calls", resp_def="Call received to first unit on scene"),
    "police": Stream("Police calls for service"),
    "311": Stream("311 requests"),
}


# ---------------------------------------------------------------- san diego (yearly csv)

SD_BASE = "https://seshat.datasd.org"

SD_STREAMS: dict[str, dict] = {
    "fire": {
        "stream": Stream(
            "Fire and EMS calls",
            note="Includes fire, medical, and other emergency calls dispatched by San Diego Fire-Rescue.",
        ),
        "url_pattern": f"{SD_BASE}/fire_ems_incidents/fd_incidents_{{year}}_datasd.csv",
        "date_col": "date_response",
        "cat_col": "problem",
        "year_from": YEAR_FROM,
    },
    "police": {
        "stream": Stream(
            "Police calls for service",
            note="Sensitive incidents such as domestic violence, child abuse, suicide and sex crimes are excluded from this dataset.",
        ),
        "url_pattern": f"{SD_BASE}/police_calls_for_service/pd_calls_for_service_{{year}}_datasd.csv",
        "date_col": "date_time",
        "cat_col": "call_type",
        "year_from": 2016,
    },
    "311": {
        "stream": Stream(
            "311 requests",
            note="San Diego Get It Done program. Counts are based on the date a request was submitted.",
        ),
        "url_pattern": f"{SD_BASE}/get_it_done_reports/get_it_done_requests_closed_{{year}}_datasd.csv",
        "date_col": "date_requested",
        "cat_col": "service_name",
        "year_from": 2017,
    },
}


def agg_sd_stream(kind: str) -> tuple[Agg, list[dict]]:
    """Aggregate a San Diego yearly CSV stream."""
    cfg = SD_STREAMS[kind]
    a = Agg()
    sources: list[dict] = []
    pattern = cfg["url_pattern"]
    dcol_name = cfg["date_col"]
    ccol_name = cfg["cat_col"]
    year_from = cfg["year_from"]
    logged = False

    for year in range(year_from, TODAY.year + 1):
        url = pattern.format(year=year)
        try:
            r = requests.get(url, headers=H, timeout=300, stream=True)
            if r.status_code == 404:
                log(f"    {year}: not found, skipping")
                continue
            r.raise_for_status()
            # Read in chunks for large files
            chunks = pd.read_csv(
                StringIO(r.content.decode("utf-8-sig", errors="replace")),
                low_memory=False,
            )
            df = chunks
        except Exception as e:  # noqa: BLE001
            log(f"    SKIP {year}: {e}")
            continue

        # Normalise column names to lowercase
        df.columns = [c.strip().lower() for c in df.columns]
        dcol = dcol_name.lower()
        ccol = ccol_name.lower()

        if not logged:
            log(f"    [{kind}] columns: {list(df.columns)}")
            logged = True

        # Deduplicate by incident identifier when present
        id_col = None
        for candidate in ("incident_num", "service_request_id"):
            if candidate in df.columns:
                id_col = candidate
                break
        if id_col:
            before = len(df)
            df = df.drop_duplicates(subset=[id_col])
            if before > len(df):
                log(f"    {year}: dropped {before - len(df)} duplicate rows by {id_col}")

        if dcol not in df.columns:
            log(f"    SKIP {year}: no {dcol} column (have {list(df.columns)})")
            continue

        dt = pd.to_datetime(df[dcol], errors="coerce", format="mixed")
        ok = dt.notna() & (dt.dt.year >= year_from) & (dt.dt.date <= TODAY)
        df, dt = df[ok], dt[ok]

        a.yearly.update(dt.dt.year.value_counts().to_dict())
        mdt = dt[dt.dt.year >= MONTH_FROM]
        a.monthly.update(mdt.dt.strftime("%Y-%m").value_counts().to_dict())

        if len(dt):
            hi = dt.max().date().isoformat()
            a.last = max(a.last or hi, hi)

        ly = dt.dt.year == LFY
        if ly.any() and dt[ly].dt.hour.nunique() > 1:
            w = (dt[ly].dt.dayofweek + 1) % 7
            a.heat.update(Counter(zip(w.tolist(), dt[ly].dt.hour.tolist())))
            a.has_heat = True

        if ccol in df.columns:
            for y in (LFY, LFY - 1):
                sel = df.loc[dt.dt.year == y, ccol].dropna().astype(str).str.strip()
                a.top[y].update(sel[sel != ""].value_counts().to_dict())
            cats = df[ccol].dropna().astype(str).str.strip()
            years_col = dt.dt.year
            for cat, yr in zip(cats, years_col):
                if cat:
                    a.cat_yearly[cat][int(yr)] += 1

        sources.append({"name": f"{year}", "url": url})
        log(f"    {year}: {ok.sum()} rows")

    return a, sources


# ---------------------------------------------------------------- output


def stream_json(st: Stream, a: Agg, sources: list[dict]) -> dict:
    years = sorted(y for y in a.yearly if a.yearly[y] > 0)
    out = {
        "label": st.label,
        "note": st.note,
        "sources": sources,
        "last_date": a.last,
        "yearly": [[y, a.yearly[y]] for y in years],
        "monthly": [[m, a.monthly[m]] for m in sorted(a.monthly)],
        "heat": None,
        "top": None,
        "resp": None,
    }
    if a.has_heat and a.heat:
        out["heat"] = {"year": LFY, "cells": [[w, h, n] for (w, h), n in sorted(a.heat.items())]}
    if a.top.get(LFY):
        prev = a.top.get(LFY - 1, Counter())
        out["top"] = {
            "year": LFY,
            "items": [[k, n, prev.get(k)] for k, n in a.top[LFY].most_common(12)],
        }
    if a.resp:
        by_year = []
        for y in sorted(a.resp):
            s = resp_summary(a.resp[y])
            if s:
                by_year.append([y, s["median"], s["p90"]])
        cur = resp_summary(a.resp.get(LFY, Counter()))
        if cur:
            cur.update({"year": LFY, "def": st.resp_def, "by_year": by_year})
            out["resp"] = cur
    # Breakdown: yearly series for the top categories
    if a.cat_yearly and a.top.get(LFY):
        top_cats = [k for k, _ in a.top[LFY].most_common(6)]
        bd = []
        for cat in top_cats:
            series = [[y, a.cat_yearly[cat].get(y, 0)] for y in years]
            if any(n > 0 for _, n in series):
                bd.append({"cat": cat, "yearly": series})
        if bd:
            out["breakdown"] = bd
    return out


def build_city(c: dict) -> dict:
    log(f"== {c['name']}")
    old_path = CITY_OUT / f"{c['slug']}.json"
    old = json.loads(old_path.read_text()) if old_path.exists() else {}
    streams, errors = {}, []

    if c.get("ckan"):
        items = SJ_STREAMS.items()
    elif c.get("csv_yearly"):
        items = [(k, v["stream"]) for k, v in SD_STREAMS.items()]
    else:
        items = c["streams"].items()

    for key, st in items:
        log(f"  {key}")
        try:
            if c.get("ckan"):
                a, sources = agg_sj_stream(key)
            elif c.get("csv_yearly"):
                a, sources = agg_sd_stream(key)
            else:
                a, sources = Agg(), []
                for s in st.sources:
                    try:
                        a.merge(agg_socrata(s))
                        sources.append({"name": s.ds, "url": s.page})
                    except Exception as e:  # noqa: BLE001
                        if len(st.sources) == 1:
                            raise
                        log(f"  partial {key} {s.ds}: {e}")
                        errors.append(f"{key} {s.ds}: {e}")
            if not a.yearly:
                raise RuntimeError("no rows")
            streams[key] = stream_json(st, a, sources)
        except Exception as e:  # noqa: BLE001
            log(f"  FAILED {key}: {e}")
            errors.append(f"{key}: {e}")
            if key in old.get("streams", {}):
                streams[key] = old["streams"][key]
                streams[key]["stale"] = True

    return {
        "slug": c["slug"],
        "name": c["name"],
        "state": c["state"],
        "population": c["population"],
        "portal": c["portal"],
        "generated": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "lfy": LFY,
        "streams": streams,
        "errors": errors,
    }


def main(argv: list[str]) -> int:
    CITY_OUT.mkdir(parents=True, exist_ok=True)
    index_only = "--index-only" in argv
    argv = [a for a in argv if not a.startswith("--")]
    wanted = [] if index_only else [c for c in CITIES if not argv or c["slug"] in argv]
    with ThreadPoolExecutor(max_workers=5) as pool:
        built = list(pool.map(build_city, wanted))
    for city in built:
        p = CITY_OUT / f"{city['slug']}.json"
        p.write_text(json.dumps(city, separators=(",", ":"), ensure_ascii=False, sort_keys=True))
        log(f"wrote {p.relative_to(ROOT)} {p.stat().st_size / 1024:.1f} KB errors={city['errors']}")

    index = {"generated": datetime.now(timezone.utc).strftime("%Y-%m-%d"), "lfy": LFY, "cities": []}
    for c in CITIES:
        p = CITY_OUT / f"{c['slug']}.json"
        if not p.exists():
            continue
        city = json.loads(p.read_text())
        index["cities"].append({
            "slug": city["slug"],
            "name": city["name"],
            "state": city["state"],
            "population": city["population"],
            "streams": {
                k: {
                    "label": v["label"],
                    "yearly": v["yearly"],
                    "last_date": v["last_date"],
                    "resp_median": (v.get("resp") or {}).get("median"),
                    "resp_year": (v.get("resp") or {}).get("year"),
                    "resp_p90": (v.get("resp") or {}).get("p90"),
                    "resp_def": (v.get("resp") or {}).get("def"),
                }
                for k, v in city["streams"].items()
            },
        })
    (OUT / "index.json").write_text(json.dumps(index, separators=(",", ":"), ensure_ascii=False, sort_keys=True))
    failed = sum(len(c["errors"]) for c in built)
    log(f"done, {failed} stream errors")
    return 0 if index_only or any(c["streams"] for c in built) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
