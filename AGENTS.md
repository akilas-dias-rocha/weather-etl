# AGENTS.md

## What this is

Astro Runtime (Astronomer) project — an ELT pipeline, not a Python package.

- Runtime pinned in `Dockerfile`: `quay.io/astronomer/astro-runtime:12.11.0` = **Airflow 2.10.5**. Do not bump without checking Astro CLI compat.
- One DAG: `weather_etl` (WeatherAPI history extract → dbt on DuckDB → parquet export), built with **Dag Factory** from `dags/configs/weather_etl.yml` and loaded by `dags/weather_etl_factory.py`. Python callables (`extract_history_data`, `export_gold`) live in `include/tasks/` (`extract.py`, `export.py`); helper HTTP/IO code is `include/weather_client.py`.
- dbt project: `include/dbt/` (Medallion bronze/silver/gold on DuckDB). dbt tests are the only automated tests; `tests/` is empty (no pytest by choice).
- Static dashboard: `dashboard/` (duckdb-wasm + Chart.js via CDN, no build step). It reads `dashboard/data/*.parquet`, which the DAG's `export_gold` task writes.
- `docker-compose.override.yml` only adds volume mounts (`./data` and `./dashboard` on the scheduler). The Astro CLI reads **only** the override file — never create a base `docker-compose.yml` (the old one was deleted; compose-go merges override into Astro's generated file).
- `ENV PYTHONPATH=/usr/local/airflow/include` (Dockerfile) makes `from weather_client import ...` work in all containers, including DAG parsing.

## Commands

- `astro dev start` / `stop` / `kill` — local environment. UI: http://localhost:8080 (admin/admin).
- `astro dev parse` — fast check that all DAGs import without errors. Prefer this before heavier steps.
- `astro dev pytest` — runs pytest **inside** the container against `tests/`. Plain `pytest` fails (not in local `venv/`).
- `venv/bin/ruff check .` — lint (ruff in `requirements.txt`; no config → default rules). There is no CI, pre-commit, typechecker, or formatter config. `ruff format` is not enforced — don't mass-reformat.
- dbt on host: `cd include/dbt && ../../venv/bin/dbt build` (venv has `dbt-duckdb`; requires `WEATHER_DATA_DIR` backfill data in `data/raw/` first). Inside Airflow, dbt runs as `BashOperator`s with `cwd=include/dbt`.
- Dashboard: `python3 -m http.server 8000 --directory dashboard` → http://localhost:8000. Requires `dashboard/data/*.parquet` from a DAG run; do not open `index.html` via `file://` (fetch/worker restrictions).

## Secrets & config gotchas

- The DAG reads the API key via `Variable.get("api_key")` (`include/tasks/extract.py`), **not** from `.env`. The value comes from gitignored `airflow_settings.yaml` (`variable_name: api_key`), which Astro loads into local Airflow. `.env` also contains a real key for ad-hoc host scripts — never commit or print either.
- `airflow_settings.yaml` still defines a legacy `postgres_default` connection. The current DAG does not use it (safe to delete in a cleanup).
- `DUCKDB_PATH` env is optional: DAG default `/usr/local/airflow/data/warehouse/weather.duckdb`; dbt `profiles.yml` default `../../data/warehouse/weather.duckdb` (relative to cwd `include/dbt`).

## Pipeline conventions

- Extract window: `[logical_date − 1]` only (previous day), via `history.json` (free plan serves ≤ 8 days back). Dates outside the window return HTTP 400 → task logs a skip; the task fails only if **nothing** was written.
- City queries must include the state: `"Petrolina, Pernambuco"`, `"Juazeiro, Bahia"` — bare `"Juazeiro"` resolves to Juazeiro do Norte/CE.
- Raw landing zone: `data/raw/dt=YYYY-MM-DD/<city_slug>.json`, idempotent overwrite, lineage keys `_dt`, `_city_slug`, `_extracted_at`.
- dbt bronze reads `../../data/raw/dt=*/*.json` (path relative to cwd = `include/dbt`).
- dbt schemas are literal `bronze`/`silver`/`gold` (custom `generate_schema_name` macro). `export_gold` queries `information_schema.tables WHERE table_schema = 'gold'` — keep macro and task in sync.
- Incremental models: `bronze_weather_history`, `silver_weather_daily`, `fct_weather_daily` use `materialized: incremental` + `merge` (unique keys `[city_slug, weather_date]` / `weather_key`) with a trailing 8-day window (`max(date) - interval '8 days'`, matching the API free-plan horizon). `mart_city_summary` is deliberately full-refresh (aggregates over full history). The DAG runs `dbt run` **without** `--full-refresh`; full rebuilds are manual on host.
- DAG flow: `extract_history_data >> dbt_seed >> dbt_run >> dbt_test >> export_gold`. Schedule `0 6 * * *`, `catchup=False`, `start_date=2026-01-01`. Defined in `dags/configs/weather_etl.yml` (Dag Factory list format; `python_callable` dotted paths resolve via `PYTHONPATH`; `retry_delay` needs `__type__: datetime.timedelta`).
- Idempotent by construction: extract overwrites raw files, dbt merges the trailing window by unique key (re-extracts replace, never duplicate), export overwrites parquet.

## Other

- `.astro/*` files are Astro CLI-generated (`DO NOT EDIT` markers) — regenerate via CLI, don't hand-edit.
- `assets/*.png` show the **old** Postgres pipeline (historical; README no longer references them).
- Commit style: conventional prefixes (`feat:`, `fix:`, `docs:`).
