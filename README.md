# Weather ELT Pipeline

An end-to-end ELT pipeline: [WeatherAPI](https://www.weatherapi.com/) history extract with Apache Airflow (Astronomer Astro Runtime) → raw landing zone → dbt Medallion models on DuckDB → parquet export → static browser dashboard (duckdb-wasm + Chart.js).

## Architecture

```
WeatherAPI history.json
   │
   ▼
dags/weather_etl.py  (Airflow 2.10.5 / astro-runtime 12.11.0)
   │
   ▼
data/raw/dt=YYYY-MM-DD/<city_slug>.json        ← raw landing zone (idempotent)
   │
   ▼
include/dbt  (dbt-duckdb → data/warehouse/weather.duckdb)
   ├─ bronze:  bronze_weather_history          ← read_json_auto over raw files
   ├─ silver:  silver_weather_daily            ← dedup to one row per city/day
   └─ gold:    dim_city (seed)
               fct_weather_daily               ← fact + surrogate weather_key
               mart_city_summary               ← per-city aggregates
   │
   ▼
dashboard/data/*.parquet                       ← export_gold task
   │
   ▼
dashboard/  (duckdb-wasm + Chart.js, no build step)
```

## Cities & schedule

- **Petrolina/PE** and **Juazeiro/BA** (city queries include the state — bare `"Juazeiro"` resolves to Juazeiro do Norte/CE).
- Daily at 06:00 (`0 6 * * *`), `catchup=False`, `start_date=2026-01-01`.
- Each run extracts `[logical_date − 3 … logical_date − 1]`. The WeatherAPI free plan only serves history up to ~8 days back; dates outside the window are skipped with a log line.

## Project structure

```
weather-etl/
├── dags/
│   └── weather_etl.py               # the single DAG (extract → dbt → export)
├── include/
│   ├── weather_client.py            # HTTP client + raw file writer
│   └── dbt/                         # dbt project (Medallion)
│       ├── dbt_project.yml
│       ├── profiles.yml             # duckdb target (DUCKDB_PATH or default)
│       ├── models/{bronze,silver,gold}/
│       ├── seeds/dim_city.csv
│       └── tests/assert_fct_sane_values.sql
├── dashboard/                       # static dashboard (index.html, app.mjs, style.css)
│   └── data/                        # *.parquet written by export_gold (gitignored)
├── data/                            # local runtime state (gitignored, .gitkeep tracked)
│   ├── raw/dt=YYYY-MM-DD/*.json
│   └── warehouse/weather.duckdb
├── docker-compose.override.yml      # mounts ./data and ./dashboard into scheduler
├── Dockerfile                       # astro-runtime 12.11.0 + PYTHONPATH=include
├── airflow_settings.yaml            # gitignored: api_key Variable (Astro local only)
└── requirements.txt                 # requests, dbt-duckdb, duckdb, ruff
```

## DAG tasks

```
extract_history_data >> dbt_seed >> dbt_run >> dbt_test >> export_gold
```

| Task | What it does |
|------|--------------|
| `extract_history_data` | Calls `history.json` for 3 days × 2 cities, writes `data/raw/dt=…/<slug>.json` with lineage keys. Fails only if nothing was written. |
| `dbt_seed` | Loads `dim_city` into the `gold` schema. |
| `dbt_run` | `dbt run` — builds bronze → silver → gold tables in DuckDB. |
| `dbt_test` | `dbt test` — 17 tests (not_null / unique / accepted_values / relationships + one singular sanity test). |
| `export_gold` | `COPY`s every `gold` table to `dashboard/data/*.parquet`. |

## dbt models & tests

| Layer | Model | Notes |
|-------|-------|-------|
| bronze | `bronze_weather_history` | One row per city × forecast date from the raw JSON. |
| silver | `silver_weather_daily` | `row_number()` dedup on `(city_slug, weather_date)`; accepted values for `city_slug`. |
| gold | `dim_city` (seed) | Conformed city list (slug, name, state, country). |
| gold | `fct_weather_daily` | Fact joined to `dim_city`; unique `weather_key`; `relationships` test → `dim_city`. |
| gold | `mart_city_summary` | Per-city aggregates (days, avg/max/min temp, total precip). |
| test | `assert_fct_sane_values` | Singular: `chance_of_rain` in 0–100, `mintemp ≤ avgtemp ≤ maxtemp`, precip ≥ 0. |

Run locally: `cd include/dbt && ../../venv/bin/dbt build` (needs backfill data in `data/raw/`).

## Dashboard

Static page, no build step. CDN dependencies: `@duckdb/duckdb-wasm@1.32.0` and `chart.js@4.6.3` (unpkg), `apache-arrow@17.0.0` (esm.sh import map).

- Summary cards per city, daily temperature line chart, daily precipitation bar chart, last-observations table.
- Serve over HTTP (never `file://`):

  ```bash
  python3 -m http.server 8000 --directory dashboard
  ```

  Then open http://localhost:8000. Requires `dashboard/data/*.parquet` (produced by the DAG's `export_gold` task).

## Prerequisites

- [Docker](https://www.docker.com/)
- [Astronomer CLI](https://www.astronomer.io/docs/astro/cli/install-cli)
- A free API key from [WeatherAPI](https://www.weatherapi.com/)

## Setup

1. Clone the repository and put your API key in `airflow_settings.yaml` (gitignored — Astro loads it into local Airflow as the `api_key` Variable):

   ```yaml
   airflow:
     variables:
       - variable_name: api_key
         variable_value: YOUR_WEATHERAPI_KEY
   ```

   > A `.env` file with `api_key=…` is only used by ad-hoc host scripts; the DAG reads the Airflow Variable.

2. Start the environment:

   ```bash
   astro dev start
   ```

3. Open http://localhost:8080 (admin/admin) and trigger the `weather_etl` DAG manually (schedule is daily at 06:00; `catchup=False` so no backfill runs).

4. Serve the dashboard:

   ```bash
   python3 -m http.server 8000 --directory dashboard
   ```

## Idempotency

Re-running for the same date is safe at every layer:

1. **Extract** overwrites `data/raw/dt=…/<slug>.json` (same path per date/city).
2. **dbt** rebuilds full-refresh tables from whatever is in the landing zone.
3. **Export** overwrites the parquet files.

## Error handling

- History outside the free-plan window → HTTP 400 → logged and skipped (other dates still process).
- Network/HTTP failures on other statuses → `raise_for_status()` → task retries (3 attempts, 10s delay).
- The DAG fails if the landing zone ends up empty, if dbt fails, or if no `gold` tables exist at export time.

## Dependencies

| Package | Version |
|---------|---------|
| requests | 2.34.2 |
| dbt-duckdb | 1.11.1 |
| duckdb | 1.5.5 |
| ruff | >=0.15.14 |

## Development commands

```bash
astro dev start | stop | kill     # local Airflow environment
astro dev parse                   # fast DAG import check
astro dev pytest                  # tests inside the container
venv/bin/ruff check .             # lint
cd include/dbt && ../../venv/bin/dbt build   # dbt seed+run+test on host
python3 -m http.server 8000 --directory dashboard  # dashboard
```
