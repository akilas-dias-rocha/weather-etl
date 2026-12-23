"""Build the weather_etl DAG from dags/configs/weather_etl.yml via Dag Factory."""

from pathlib import Path

# The following import is here so Airflow parses this file
from airflow import DAG  # noqa: F401
from dagfactory import load_yaml_dags

CONFIG_DIR = Path(__file__).resolve().parent / "configs"

load_yaml_dags(
    globals_dict=globals(),
    dags_folder=str(CONFIG_DIR),
)
