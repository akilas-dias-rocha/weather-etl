"""ELT DAG: WeatherAPI history -> raw landing zone -> dbt (DuckDB) -> dashboard export."""

import os
from datetime import date, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from pendulum import datetime

from weather_client import fetch_history, save_raw

# The only API filter is the city; the state is needed so WeatherAPI
# resolves "Juazeiro" to Juazeiro/BA, not Juazeiro do Norte/CE.
CITIES = [
    ("Petrolina, Pernambuco", "petrolina_pe"),
    ("Juazeiro, Bahia", "juazeiro_ba"),
]
LOOKBACK_DAYS = 3  # extract window: [logical_date - 3, logical_date - 1]
DBT_PROJECT_DIR = "/usr/local/airflow/include/dbt"
DUCKDB_PATH = os.environ.get("DUCKDB_PATH", "/usr/local/airflow/data/warehouse/weather.duckdb")
EXPORT_DIR = Path("/usr/local/airflow/dashboard/data")


@dag(
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    default_args={"owner": "Astro", "retries": 2},
    tags=["weather", "elt"],
    catchup=False,
)
def weather_etl():

    @task(retries=3, retry_delay=10)
    def extract_history_data():
        """Land raw history JSON for [ds-3 .. ds-1] x both cities."""
        api_key = Variable.get("api_key")
        logical = date.fromisoformat(get_current_context()["ds"])

        written, skipped = [], []
        for offset in range(LOOKBACK_DAYS, 0, -1):
            dt = logical - timedelta(days=offset)
            for city_query, slug in CITIES:
                payload = fetch_history(api_key, city_query, dt)
                if payload is None:
                    skipped.append(f"{slug}@{dt.isoformat()}")
                    continue
                written.append(str(save_raw(payload, dt, slug)))

        if not written:
            raise ValueError(f"No history extracted; skipped: {skipped}")
        return {"written": written, "skipped": skipped}

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command="dbt seed --project-dir . --profiles-dir .",
        cwd=DBT_PROJECT_DIR,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt run --project-dir . --profiles-dir .",
        cwd=DBT_PROJECT_DIR,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="dbt test --project-dir . --profiles-dir .",
        cwd=DBT_PROJECT_DIR,
    )

    @task
    def export_gold():
        """Copy every gold table to parquet for the duckdb-wasm dashboard."""
        import duckdb

        EXPORT_DIR.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(DUCKDB_PATH, read_only=True)
        try:
            tables = [
                row[0]
                for row in con.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'gold'"
                ).fetchall()
            ]
            if not tables:
                raise ValueError("No gold tables in the warehouse - did dbt run succeed?")
            exports = []
            for table in tables:
                target = EXPORT_DIR / f"{table}.parquet"
                con.execute(
                    f"COPY (SELECT * FROM gold.{table}) TO '{target}' (FORMAT PARQUET)"
                )
                exports.append(str(target))
        finally:
            con.close()
        return exports

    extract_history_data() >> dbt_seed >> dbt_run >> dbt_test >> export_gold()


weather_etl()
