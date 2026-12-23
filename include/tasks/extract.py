"""Extract task: land raw WeatherAPI history JSON for the previous day."""

from datetime import date, timedelta

from airflow.models import Variable
from airflow.operators.python import get_current_context

from weather_client import fetch_history, save_raw

# The only API filter is the city; the state is needed so WeatherAPI
# resolves "Juazeiro" to Juazeiro/BA, not Juazeiro do Norte/CE.
CITIES = [
    ("Petrolina, Pernambuco", "petrolina_pe"),
    ("Juazeiro, Bahia", "juazeiro_ba"),
]


def extract_history_data():
    """Land raw history JSON for the previous day (ds - 1) x both cities."""
    api_key = Variable.get("api_key")
    logical = date.fromisoformat(get_current_context()["ds"])
    dt = logical - timedelta(days=1)

    written, skipped = [], []
    for city_query, slug in CITIES:
        payload = fetch_history(api_key, city_query, dt)
        if payload is None:
            skipped.append(f"{slug}@{dt.isoformat()}")
            continue
        written.append(str(save_raw(payload, dt, slug)))

    if not written:
        raise ValueError(f"No history extracted; skipped: {skipped}")
    return {"written": written, "skipped": skipped}
