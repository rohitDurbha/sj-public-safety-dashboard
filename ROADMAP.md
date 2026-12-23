# City Safety Roadmap

## Live link

**https://rohitdurbha.github.io/sj-public-safety-dashboard/**

The site is plain HTML, CSS and JavaScript with hand-drawn SVG charts. Data files in `docs/data/` are rebuilt every Sunday by the `refresh-data` workflow and committed to the repository. The browser reads those static JSON files and never makes cross-origin requests at runtime.

## Bugs found on the live site

1. **Santa Clara County crime counts look broken.** The yearly series in `docs/data/index.json` falls from 108,765 in 2020 to 45,137 in 2021, then to 5,745 in 2024, before rising to 14,036 in 2025. The series also starts in 2020, although the source is described as covering 2016 onward. Swings that large usually mean a change in how the Sheriff's dataset (n9u6-aijz) records events, a date column that changed meaning, or a paging limit in the query. Check the raw monthly counts on data.sccgov.org, fix the query or the date column, and add a note on the chart if the break is real.
2. **First-year totals can be partial.** San José 311 shows 88,756 requests in 2017 and 164,044 in 2018, which suggests the 2017 file starts partway through the year. Partial first and current years should be marked in the chart, or left out of year-over-year percentages, so they do not read as real drops or jumps.

## Completed work

1. **Static site.** Rewrote the original Streamlit dashboard as a dependency-free HTML, CSS and JavaScript site with hand-drawn SVG charts, hash routing, light and dark themes, and Cal Sans with Geist Serif typography.
2. **Socrata and CKAN pipeline.** `scripts/build_data.py` aggregates Socrata portals with SoQL and reads San José through the CKAN package API, then writes one JSON file per city and a shared index.
3. **Weekly refresh.** `refresh-data.yml` runs every Sunday and commits updated data, and `pages.yml` deploys on every push to main.
4. **Response times.** Median and 90th percentile fire and EMS response times with histograms, for cities that publish arrival timestamps.
5. **Per-capita comparison.** Every count is divided by the 2020 Census population and shown as a rate per 1,000 residents.
6. **Hour by weekday heatmaps** for the most recent full year.
7. **Top call types**, showing the 12 most common categories with year-over-year change.
8. **Santa Clara County** Sheriff's Office crime data from data.sccgov.org, covering unincorporated areas and the contract cities.
9. **Year-over-year annotations** above each bar in the yearly charts, colored by direction of change.
10. **Breakdown by type**, a multi-line chart of the six largest categories for every stream with a category field, with per-capita rates in the tooltips and table.

## City expansion plan

The goal is one new city added on every scheduled alternate-day session that lands on this repository. Each city must come from an official government portal and must appear on the live site with accurate, checked numbers before the session ends.

### Steps for each new city

1. **Discover.** Take the next city from the queue below. Search its official open data portal and its police and fire department pages for calls for service, reported crime, fire and EMS incidents, and 311 requests. Record each dataset URL, licence, update frequency, date column, category column and the years covered.
2. **Ingest.** Add the city to `CITIES` in `scripts/build_data.py`. Socrata portals use the existing SoQL path. Portals that publish one CSV per year, such as San Diego, need a new source type that downloads each yearly file in the workflow, aggregates it with pandas and keeps only the grouped result. Never commit raw files, because several of these CSVs are 40 to 90 MB each.
3. **Clean.** Parse dates in the city's local time zone, drop duplicate incident numbers, drop rows with missing or impossible dates, and drop test or cancelled records where the dataset flags them. Log how many rows each rule removed so a later session can check the effect.
4. **Relate.** Map the city's call types and offense codes to the shared categories listed below, using a checked-in file at `scripts/category_map.csv`, so the breakdown charts compare like with like across cities. Use the 2020 Census population, as every existing city does, and note any agency whose service area differs from the city boundary.
5. **Transform.** Produce the same JSON shape as the existing cities, with yearly counts, monthly counts from 2019, category breakdowns, the heatmap and response times where arrival timestamps exist. Mark partial years.
6. **Visualize.** Give the new city a color, add it to the coverage table in the README and the data sources table below, and confirm the hero headline count updates on its own.
7. **Verify.** Compare one recent year against a figure the agency publishes itself, such as an annual report or its own dashboard, and accept a gap of no more than five percent once definitions are matched. Load the live site after deployment and confirm that every chart for the new city renders with real numbers.

If a city has no usable official source, record it under "Cities checked without usable data" with the reason and the date, then move to the next city in the same session.

### Shared categories

Calls and incidents map into Violent crime, Property crime, Drugs and vice, Disorder and quality of life, Traffic, Medical, Fire, Alarms, and Other. Reported crime should also keep the FBI NIBRS group where the source provides it, because that is the most widely used common standard.

### City queue

The site already compares San José with Seattle, Chicago and New York, so the queue keeps mixing California cities with large cities in other states.

| Order | City | Official source | Status |
|---|---|---|---|
| 1 | San Diego, CA | [Police Calls for Service](https://data.sandiego.gov/datasets/police-calls-for-service/) (2015 on) and [Fire and EMS calls](https://data.sandiego.gov/datasets/fire-incidents/) (2016 on), yearly CSV files | Datasets confirmed, needs the yearly CSV source type |
| 2 | New Orleans, LA | [data.nola.gov](https://data.nola.gov) Calls for Service, published as one Socrata dataset per year (for example [2025](https://data.nola.gov/d/4xwx-sfte) and [2024](https://data.nola.gov/d/2zcj-b6ts)) | Datasets confirmed, the yearly dataset IDs need to be listed in the config |
| 3 | Austin, TX | [APD dispatched incidents (22de-7rzg)](https://data.austintexas.gov/d/22de-7rzg), [Crime Reports (fdj4-gpfu)](https://data.austintexas.gov/d/fdj4-gpfu) and [EMS Incidents by Month (gjtj-jt2d)](https://data.austintexas.gov/d/gjtj-jt2d) | Datasets confirmed, Socrata path should work as is |
| 4 | Palo Alto, CA | [data.paloalto.gov](https://data.paloalto.gov) police calls for service files | Dataset confirmed, file format to check |
| 5 | Oakland, CA | [data.oaklandca.gov](https://data.oaklandca.gov) Socrata portal | CrimeWatch covers only 90 days, so a historical dataset must be found first |
| 6 | Boston, MA | [data.boston.gov](https://data.boston.gov) crime incident reports and 311 | To verify |
| 7 | Philadelphia, PA | [OpenDataPhilly](https://opendataphilly.org) crime incidents through the Carto API | To verify |
| 8 | Berkeley, CA | City of Berkeley open data portal, police calls for service | Portal confirmed, dataset ID to pin down |
| 9 | Denver, CO | Denver open data catalog, crime and 311 | To verify |
| 10 | Los Angeles, CA | [data.lacity.org](https://data.lacity.org) crime and fire datasets | To verify |

After that, keep checking large US cities with strong portals, such as Dallas, Washington DC, Baltimore, Kansas City and Cincinnati, plus Santa Monica in California.

### Comparing cities in other states fairly

Agencies count calls differently, so each new city needs a short note on what its stream includes, such as whether officer-initiated stops are counted as calls and whether the 911 center covers a wider area than the city. New Orleans says its call data should not be used to compare totals over time, and that warning must appear on its charts. Reported crime from states that have fully moved to NIBRS is not directly comparable with older summary counts, so the year each city switched should be marked on its trend lines.

Sunnyvale, Santa Clara city, Milpitas, Campbell and Los Gatos were checked in December 2026 and had no API-accessible public safety data. They should be checked again every few months, and added as soon as one of them publishes.

### Cities checked without usable data

Sunnyvale, Santa Clara city, Milpitas, Campbell and Los Gatos, checked on 2026-12-08, with no Socrata or API-accessible public safety datasets found.

## Scaling the site past six cities

1. Extend the color palette beyond `--c6` with colors that stay distinct in light and dark themes and for color-blind readers.
2. Group cities in the picker by region (Bay Area, rest of California, other states) and let readers choose which cities appear in the comparison charts, with San José always included.
3. Keep `docs/data/index.json` small by holding only yearly series there and loading each city's detail file only when its page opens.
4. Add a coverage matrix on the home page that shows which streams and years each city has, so a missing line reads as "not published" and never as zero.

## Analysis backlog

1. Crime type breakdowns with per-capita rates by shared category across all cities.
2. Response time distributions by district or battalion where the data has those fields.
3. Seasonal decomposition of monthly calls, so a reader can separate the yearly pattern from the trend.
4. A next-quarter projection shown as a dashed line with an uncertainty band, fitted only on complete months.

## Data quality checks

Every refresh should fail loudly, without overwriting good data, when a city's yearly count moves by more than 40 percent from the year before, when a stream returns no rows, or when a category map leaves more than 10 percent of rows in Other. The previous file stays in place and is marked stale when a source fails.

## Needs Rohit

Nothing in this roadmap is currently blocked on Rohit.

## Data sources

| Entity | Portal | Streams | Years |
|--------|--------|---------|-------|
| San José | [data.sanjoseca.gov](https://data.sanjoseca.gov) | Fire, Police, 311 | 2016 on |
| Santa Clara County | [data.sccgov.org](https://data.sccgov.org) | Crime (Sheriff CAD) | 2016 on, see the bug above |
| San Francisco | [data.sfgov.org](https://data.sfgov.org) | Fire, Police, Crime, 311 | 2016 on |
| Seattle | [data.seattle.gov](https://data.seattle.gov) | Fire, Police, Crime, 311 | 2016 on |
| Chicago | [data.cityofchicago.org](https://data.cityofchicago.org) | Crime, 311 | 2016 on |
| New York | [opendata.cityofnewyork.us](https://opendata.cityofnewyork.us) | Fire, Police, Crime, 311 | 2016 on |

All data comes from official government open data portals. New city sources are added to this table and to the README in the same commit that adds the city.
