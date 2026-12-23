"""Export task: copy every gold table to parquet for the duckdb-wasm dashboard."""

import os
from pathlib import Path

DUCKDB_PATH = os.environ.get("DUCKDB_PATH", "/usr/local/airflow/data/warehouse/weather.duckdb")
EXPORT_DIR = Path("/usr/local/airflow/dashboard/data")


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
