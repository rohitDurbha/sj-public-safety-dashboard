# San José Public Safety & Services Intelligence Dashboard

**Live site: https://rohitdurbha.github.io/sj-public-safety-dashboard/**

The live site runs entirely in the browser using stlite (Streamlit + Pyodide).
Data files are refreshed weekly by a GitHub Actions workflow and committed to the repository,
so the browser never makes cross-origin requests to the data portal at runtime.

A comprehensive multi-dataset analysis combining **Fire Incidents**, **Police Calls for Service**,
and **311 Service Requests** from the City of San José Open Data Portal.

## Datasets Used

| Dataset | Source | Years |
|---------|--------|-------|
| Fire Incidents | [data.sanjoseca.gov/dataset/san-jose-fire-incidents](https://data.sanjoseca.gov/dataset/san-jose-fire-incidents) | 2018–2025 |
| Police Calls for Service | [data.sanjoseca.gov/dataset/police-calls-for-service-quarterly](https://data.sanjoseca.gov/dataset/police-calls-for-service-quarterly) | 2021–2024 |
| 311 Service Requests | [data.sanjoseca.gov/dataset/311-service-request-data](https://data.sanjoseca.gov/dataset/311-service-request-data) | 2019–2024 |

## Local Development

```bash
# Clone the repo
git clone https://github.com/rohitDurbha/sj-public-safety-dashboard.git
cd sj-public-safety-dashboard

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Run the full app (live data fetched on load)
streamlit run app.py

# Or refresh the static data files and run locally
python scripts/fetch_and_aggregate.py
streamlit run docs/app_static.py
```

The dashboard will open at `http://localhost:8501`.

## Architecture

The repository has two modes:

1. **Full app** (`app.py`): fetches data live from data.sanjoseca.gov on every load.
   Includes a Gemini Q&A tab (requires entering an API key).

2. **Static site** (`docs/app_static.py`): reads pre-aggregated JSON from `docs/data/`.
   Runs in the browser via stlite. No API keys needed. No cross-origin requests.
   Refreshed weekly by the `refresh-data` workflow.

## GitHub Actions

| Workflow | Schedule | Purpose |
|----------|----------|---------|
| Refresh dashboard data | Every Sunday | Fetches CSVs, computes aggregations, commits JSON |
| Deploy GitHub Pages | On push to main (docs/) | Deploys static site to GitHub Pages |

## License

Analysis code: MIT
Data: Creative Commons CC0 / CC-BY (San José Open Data Portal)
