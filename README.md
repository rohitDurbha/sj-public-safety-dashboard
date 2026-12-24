# City Safety

**Live site: https://rohitdurbha.github.io/sj-public-safety-dashboard/**

City Safety compares public safety records across seven American cities and counties. It follows fire and medical calls, police calls for service, reported crimes and 311 requests for San José, Santa Clara County, San Francisco, Seattle, Chicago, New York and San Diego. Every number is rebuilt each week from the official open data portals.

The site started as a San José dashboard, and San José is still the city it knows best. It now places that data next to six peers so a reader can see what is typical and what stands out. Santa Clara County covers the Sheriff's Office jurisdiction (unincorporated areas and contract cities including Cupertino, Saratoga and Los Altos Hills) and provides a local comparison point alongside the Bay Area cities.

## What the site shows

| Measure | San José | SCC Sheriff | San Francisco | Seattle | Chicago | New York | San Diego |
|---------|----------|-------------|---------------|---------|---------|----------|-----------|
| Fire and EMS calls | 2016 on | — | 2016 on | 2016 on | — | 2016 on | 2016 on |
| Police calls for service | 2021 on | — | 2016 on | 2016 on | — | 2018 on | 2016 on |
| Reported crimes | — | 2025 on | 2018 on | 2016 on | 2016 on | 2016 on | — |
| 311 requests | 2017 on | — | 2016 on | 2016 on | 2019 on | 2020 on | 2017 on |
| Response times | yes | no | yes | no | no | yes | no |

Each city page shows yearly totals, monthly trends, an hour by weekday grid of when calls arrive, the most common call types with their change from the year before, and response times where the city publishes arrival times. The compare page divides every count by the 2020 Census population, so cities of very different sizes can sit on one chart.

## How it is built

The `Refresh dashboard data` workflow runs `scripts/build_data.py` every Sunday morning. For the five Socrata portals (San Francisco, Seattle, Chicago, New York and Santa Clara County) the script asks the server to do the counting with SoQL, so only small grouped results travel over the network. San José publishes yearly CSV files through its CKAN catalog API, and San Diego publishes yearly CSV files on its data portal. The script downloads each yearly file, deduplicates by incident number, counts with pandas and keeps only the grouped result. New quarters and years appear on the site without any change to the code.

The script writes one small JSON file per city into `docs/data/cities/` and a shared `docs/data/index.json`. The site in `docs/` is plain HTML, CSS and JavaScript with hand drawn SVG charts, so it loads in well under a second and has no build step. If one source fails during a refresh, the site keeps the previous numbers for that source and marks them as stale.

```bash
pip install pandas requests
python scripts/build_data.py              # rebuild every city
python scripts/build_data.py seattle      # rebuild one city
python scripts/build_data.py --index-only # rebuild the index from existing city files
python scripts/probe_sources.py           # print schemas for every candidate dataset
python -m http.server -d docs 8000        # preview the site locally
```

The original Streamlit app with the Gemini question tab still lives in `app.py` and runs with `streamlit run app.py`.

## Reading the numbers

Cities define calls, crimes and requests in their own ways, and the `How it works` page on the site lists every difference that affects a comparison. The rates are best for spotting trends within a city, and the cross city charts are a starting point for questions more than a final ranking.

## License

The code is MIT licensed. The data comes from the open data portals of each city under their own open licenses.
