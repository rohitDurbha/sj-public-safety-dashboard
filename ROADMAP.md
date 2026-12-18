# City Safety — Roadmap

## Live link

**https://rohitdurbha.github.io/sj-public-safety-dashboard/**

The site is plain HTML, CSS and JavaScript with hand-drawn SVG charts. Data
files in `docs/data/` are rebuilt every Sunday by the `refresh-data` workflow
and committed to the repository. The browser reads those static JSON files and
never makes cross-origin requests at runtime.

## Bugs found on the live site

No open bugs as of December 2026.

## Completed work

1. **Five-city static site** — rewrote the original Streamlit dashboard as a
   dependency-free HTML/CSS/JS site with hand-drawn SVG charts, hash-based SPA
   routing and Cal Sans / Geist Serif typography. Light and dark themes.
2. **Socrata and CKAN data pipeline** — `scripts/build_data.py` aggregates
   Socrata portals (SF, Seattle, Chicago, NYC) with SoQL and San José through
   the CKAN package API. Writes per-city JSON and a shared index.
3. **Weekly data refresh** — `refresh-data.yml` runs every Sunday and commits
   updated data. `pages.yml` deploys on every push to main.
4. **Response times** — median and 90th percentile response times for fire and
   EMS, with histograms, for cities that publish arrival timestamps.
5. **Per-capita comparison** — every count divided by the 2020 Census population
   and shown as a rate per 1,000 residents.
6. **Hour-by-weekday heatmaps** — when calls peak by day and hour, drawn for
   the most recent full year.
7. **Top call types** — the 12 most common categories with year-over-year change.
8. **Santa Clara County expansion** — added Sheriff's Office crime data from
   data.sccgov.org, covering unincorporated areas and contract cities.
9. **Year-over-year views** — added percentage-change annotations above each
   bar in the yearly column charts, colored by direction of change.
10. **Department breakdowns** — added a multi-line "Breakdown by type" chart
    for every stream that has a category field, showing the six largest
    categories from the latest full year as separate trend lines. The pipeline
    now collects category-by-year counts; the chart appears after the next
    scheduled data refresh.

## Backlog

- More Santa Clara County streams if the county publishes fire, 311 or police
  CAD data on data.sccgov.org.
- Neighboring cities (Sunnyvale, Santa Clara, Milpitas, Campbell, Los Gatos)
  if any publish Socrata or API-accessible public safety data in the future.
- Response time distributions by district or battalion.
- Crime type breakdowns with per-capita rates by category.
- Time-series forecasting for the next quarter, shown as a dashed projection.

## Needs Rohit

Nothing is currently blocked on Rohit.

## Data sources

| Entity | Portal | Streams | Years |
|--------|--------|---------|-------|
| San José | [data.sanjoseca.gov](https://data.sanjoseca.gov) | Fire, Police, 311 | 2016 on |
| Santa Clara County | [data.sccgov.org](https://data.sccgov.org) | Crime (Sheriff CAD) | 2016 on |
| San Francisco | [data.sfgov.org](https://data.sfgov.org) | Fire, Police, Crime, 311 | 2016 on |
| Seattle | [data.seattle.gov](https://data.seattle.gov) | Fire, Police, Crime, 311 | 2016 on |
| Chicago | [data.cityofchicago.org](https://data.cityofchicago.org) | Crime, 311 | 2016 on |
| New York | [opendata.cityofnewyork.us](https://opendata.cityofnewyork.us) | Fire, Police, Crime, 311 | 2016 on |

All data is from official government open-data portals.
