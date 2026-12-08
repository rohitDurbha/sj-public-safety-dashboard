#!/usr/bin/env python3
"""Print the schema and date range of every candidate source.

Run by hand or from the workflow when adding a city. It never writes files.
"""

import json
import sys

import requests

H = {"User-Agent": "sj-public-safety-dashboard probe (github.com/rohitdurbha)"}

SOCRATA = [
    ("data.sfgov.org", "nuek-vuh3"),
    ("data.sfgov.org", "wg3w-h783"),
    ("data.sfgov.org", "2zdj-bwza"),
    ("data.sfgov.org", "vw6y-z8j6"),
    ("data.seattle.gov", "kzjm-xkqj"),
    ("data.seattle.gov", "33kz-ixgy"),
    ("data.seattle.gov", "tazs-3rd5"),
    ("data.seattle.gov", "5ngg-rpne"),
    ("data.lacity.org", "2nrs-mtv8"),
    ("data.lacity.org", "n44u-wxe4"),
    ("data.cityofchicago.org", "ijzp-q8t2"),
    ("data.cityofchicago.org", "v6vf-nfxy"),
    ("data.cityofnewyork.us", "8m42-w767"),
    ("data.cityofnewyork.us", "76xm-jjuj"),
    ("data.cityofnewyork.us", "qgea-i56i"),
    ("data.cityofnewyork.us", "5uac-w243"),
    ("data.cityofnewyork.us", "erm2-nwe9"),
    ("data.cityofnewyork.us", "d6zx-ckhd"),
    ("data.sccgov.org", "n9u6-aijz"),
]

CATALOG = [
    ("data.lacity.org", "crime"),
    ("data.lacity.org", "311"),
    ("data.lacity.org", "LAFD"),
    ("data.seattle.gov", "customer service request"),
    ("data.sfgov.org", "dispatched calls"),
    ("data.cityofnewyork.us", "calls for service"),
]

CKAN = [
    "8160209b-6da1-44d2-802b-c156a4b6feaf",
    "c414a023-8e2c-4ed0-a0e0-2731913161a1",
    "5bd6605f-43fc-4ccc-b80b-3c15b5a02319",
]


def get(url, **params):
    r = requests.get(url, params=params, headers=H, timeout=90)
    r.raise_for_status()
    return r.json()


def main():
    for dom, ds in SOCRATA:
        print(f"\n### {dom} {ds}")
        try:
            meta = get(f"https://{dom}/api/views/{ds}.json")
            print("name:", meta.get("name"))
            cols = [(c["fieldName"], c["dataTypeName"]) for c in meta.get("columns", [])]
            print("cols:", cols)
            row = get(f"https://{dom}/resource/{ds}.json", **{"$limit": 1})
            print("row:", json.dumps(row[0] if row else {}, default=str)[:900])
            dates = [c for c, t in cols if t == "calendar_date"]
            if dates:
                d = dates[0]
                agg = get(
                    f"https://{dom}/resource/{ds}.json",
                    **{"$select": f"min({d}) as lo, max({d}) as hi, count(*) as n"},
                )
                print("range:", d, agg)
        except Exception as e:  # noqa: BLE001
            print("ERROR", e)

    for dom, q in CATALOG:
        print(f"\n### catalog {dom} q={q}")
        try:
            res = get("https://api.us.socrata.com/api/catalog/v1", domains=dom, q=q, limit=8)
            for r in res.get("results", []):
                rr = r["resource"]
                print(" ", rr["id"], "|", rr["name"], "|", rr.get("data_updated_at"))
        except Exception as e:  # noqa: BLE001
            print("ERROR", e)

    for pid in CKAN:
        print(f"\n### ckan {pid}")
        try:
            pkg = get("https://data.sanjoseca.gov/api/3/action/package_show", id=pid)["result"]
            print("title:", pkg["title"])
            for r in pkg["resources"]:
                print(" ", r.get("format"), "|", r.get("name"), "|", r.get("url"))
        except Exception as e:  # noqa: BLE001
            print("ERROR", e)
    sys.stdout.flush()


if __name__ == "__main__":
    main()
