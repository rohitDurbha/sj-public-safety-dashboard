# San José Public Safety Dashboard — Roadmap

## Live link

**https://rohitdurbha.github.io/sj-public-safety-dashboard/**

The live site runs entirely in the browser using stlite (Streamlit + Pyodide).
Data files in `docs/data/` are refreshed weekly by the `refresh-data` workflow
and committed to the repository. The browser reads those files — it never makes
cross-origin requests to the portal at runtime.

## Bugs found on the live site

- Stacked area chart crashed when a column (fire_other, other) was absent because
  `DataFrame.get(col, 0)` returns a scalar 0, which Plotly rejects. Fixed in
  `docs/app_static.py` via `safe_series()` which returns a zero `pd.Series`
  of the correct length. Same fix applied to main `app.py`.

## Completed work

1. **GitHub Pages live link** — `docs/index.html` with stlite 0.74, `docs/app_static.py`
   reads pre-aggregated JSON, `pages.yml` deploys on every push to main.
2. **Weekly data refresh** — `refresh-data.yml` runs `scripts/fetch_and_aggregate.py`
   every Sunday and commits updated `docs/data/*.json` files.
3. **Expanded fire coverage** — added 2023 and 2025 resource IDs to both
   `app.py` and `fetch_and_aggregate.py`. Fire now spans 2018–2025.
4. **Stacked area chart bug fix** — `safe_series()` guard prevents scalar-0
   crash when type columns are absent.
5. **Data freshness badge** — header shows last-updated date and per-dataset
   year ranges pulled from `docs/data/meta.json`.

## In progress

6. **Expand police quarterly coverage** — current app has 4 quarters (2021-Q1,
   2022-Q1, 2023-Q1, 2023-Q2). Full 2021-Q1 through 2024-Q4 coverage needs the
   resource IDs for the 12 missing quarters from data.sanjoseca.gov.
7. **Expand 311 coverage** — missing 2020, 2022, 2025 resource IDs.

## Needs Rohit

- **Enable GitHub Pages** in the repository settings → Pages → Source → GitHub Actions.
  Without this, the `pages.yml` deployment will fail on first run.
  Steps: GitHub repo → Settings → Pages → Source: GitHub Actions → Save.
  After saving, re-run the "Deploy GitHub Pages" workflow from the Actions tab.

- **Police quarterly resource IDs** for missing quarters (2021-Q2 through Q4,
  2022-Q2 through Q4, 2023-Q3 through Q4, 2024-Q1 through Q4). These can be
  found at: https://data.sanjoseca.gov/dataset/police-calls-for-service-quarterly

- **311 resource IDs** for 2020, 2022, and 2025. Find at:
  https://data.sanjoseca.gov/dataset/311-service-request-data

## Backlog

- Year-over-year comparison view with percentage change annotations
- Per-capita figures (SJ population ~1.03M)
- Crime type breakdowns within police calls
- Time-of-day heatmap (hour × day-of-week)
- Response time distributions by battalion
- Neighboring cities: Santa Clara, Sunnyvale, Milpitas, Campbell, Los Gatos
- Santa Clara County comparison view

## Data sources

| Dataset | Portal | Years |
|---------|--------|-------|
| Fire Incidents | [data.sanjoseca.gov/dataset/san-jose-fire-incidents](https://data.sanjoseca.gov/dataset/san-jose-fire-incidents) | 2018–2025 |
| Police Calls for Service | [data.sanjoseca.gov/dataset/police-calls-for-service-quarterly](https://data.sanjoseca.gov/dataset/police-calls-for-service-quarterly) | 2021–2024 (partial) |
| 311 Service Requests | [data.sanjoseca.gov/dataset/311-service-request-data](https://data.sanjoseca.gov/dataset/311-service-request-data) | 2019–2024 (partial) |

All data is from official San José open-data portals and carries a Creative Commons
CC0 / CC-BY license.
