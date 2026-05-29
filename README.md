# Last.fm Top Music Trends Pipeline

An end-to-end data engineering pipeline that ingests music data from the Last.fm API, transforms it through a **medallion architecture** (Bronze → Silver → Gold), and serves insights through an interactive **Streamlit** dashboard.

![Dashboard preview](assets/dashboard.png)

View the Streamlit dashboard here: https://xinnilan-lastfm-project-dashboard.streamlit.app

---

## Overview

This project demonstrates a production-style **ELT pipeline** built entirely with open-source, local-first tools — no cloud account required. Raw API responses are preserved in the **Bronze layer**, cleaned and typed in the **Silver layer**, and aggregated into analytics-ready tables in the **Gold layer**. The full pipeline is orchestrated with **Prefect** for observability and retry logic.

---

## Architecture

```
Last.fm API
    │
    ▼
Bronze  ── raw JSON, date-partitioned, never modified
    │        data/bronze/<dataset>/extracted_date=YYYY-MM-DD/
    ▼
Silver  ── flattened, typed, deduplicated Parquet files
    │        data/silver/*.parquet
    ▼
Gold    ── aggregated, business-ready Parquet files
             data/gold/*.parquet
    │
    ▼
Streamlit Dashboard
```

---

## Tech Stack

| Layer | Tool | Why |
|---|---|---|
| Ingestion | Python + `requests` | Lightweight HTTP client with retry logic |
| Storage | Apache Parquet | Columnar format, efficient for analytics |
| Compute | DuckDB | In-process SQL engine — same queries as Snowflake/BigQuery |
| Orchestration | Prefect | `@flow` / `@task` decorators, built-in retries and observability |
| Visualization | Streamlit | Interactive dashboard in pure Python |

---

## Key Data Engineering Concepts

- **Medallion architecture** — Bronze → Silver → Gold separation of concerns
- **Idempotent ingestion** — date-partitioned output means re-running never overwrites existing data
- **Schema-on-read (Bronze) vs schema-on-write (Silver)** — raw data is preserved exactly as received; contracts are enforced at the Silver layer
- **ELT over ETL** — data lands raw first, transformations happen downstream in DuckDB SQL
- **Pipeline orchestration** — Prefect tracks task dependencies, handles transient failures with exponential backoff, and provides a local observability UI

---

## Dashboard

The Streamlit dashboard reads directly from the Gold Parquet files and shows:

- **Top artists** by total playcount (adjustable top-N slider)
- **Most dedicated fanbases** ranked by plays-per-listener ratio
- **Top genres** by total playcount and by artist count
- **Artist track diversity** — scatter plot of track breadth vs. average plays per track

---

## Getting Started

**1. Clone the repo and install dependencies**

```bash
git clone https://github.com/xinnilan/lastfm_project.git
cd lastfm_project
pip install -r requirements.txt
```

**2. Add your Last.fm credentials to `.env`**

Get a free API key at [last.fm/api/account/create](https://www.last.fm/api/account/create).

```
LASTFM_API_KEY=your_api_key
LASTFM_API_SECRET=your_api_secret
LASTFM_SESSION_KEY=your_session_key   # obtained by running the auth step below
```

**3. Authenticate**

```bash
python data_project.py auth
```

**4. Run the full pipeline**

```bash
python pipeline.py
```

This runs Bronze extraction → Silver transformation → Gold aggregation in one Prefect flow. Logs and task status are printed to the terminal. Optionally run `prefect server start` in a separate terminal first to see the full observability UI at `http://localhost:4200`.

**5. Launch the dashboard**

```bash
streamlit run dashboard.py
```

Open `http://localhost:8501` in your browser.

---

## Project Structure

```
lastfm_project/
├── data_project.py   # core pipeline logic (ingestion, transformation, aggregation)
├── pipeline.py       # Prefect flow wiring the three layers together
├── dashboard.py      # Streamlit dashboard
├── requirements.txt  # all dependencies
├── .env              # credentials — never committed
└── data/
    ├── bronze/       # raw JSON, partitioned by extraction date
    ├── silver/       # cleaned Parquet files
    └── gold/         # aggregated Parquet files
```

---

## Running Without the API

The Gold Parquet files are committed to this repo, so the dashboard works out of the box without an API key:

```bash
pip install -r requirements.txt
streamlit run dashboard.py
```
