"""WeatherAPI history client and raw landing-zone writer for the ELT pipeline."""

import json
import logging
import os
from datetime import date, datetime, timezone
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

BASE_URL = "https://api.weatherapi.com/v1"
DATA_DIR = Path(os.environ.get("WEATHER_DATA_DIR", "/usr/local/airflow/data"))
TIMEOUT_SECONDS = 10


def fetch_history(api_key: str, city_query: str, dt: date) -> dict | None:
    """Fetch one historical day for one city from /history.json.

    Returns the parsed JSON body, or None when the API rejects the date
    with HTTP 400 (e.g. outside the free-plan history window of ~8 days),
    so the caller can skip it without failing the run.
    """
    response = requests.get(
        f"{BASE_URL}/history.json",
        params={"key": api_key, "q": city_query, "dt": dt.isoformat()},
        timeout=TIMEOUT_SECONDS,
    )
    if response.status_code == 400:
        logger.warning(
            "Skipping history for %s on %s: HTTP 400 (%s)",
            city_query,
            dt,
            response.text[:200],
        )
        return None
    response.raise_for_status()
    return response.json()


def save_raw(payload: dict, dt: date, city_slug: str, data_dir: Path | None = None) -> Path:
    """Write the raw response to <data_dir>/raw/dt=YYYY-MM-DD/<slug>.json.

    Re-running overwrites the file, keeping the landing zone idempotent.
    Underscore-prefixed keys carry lineage and never collide with API fields.
    """
    root = data_dir or DATA_DIR
    out_dir = root / "raw" / f"dt={dt.isoformat()}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{city_slug}.json"
    record = {
        **payload,
        "_dt": dt.isoformat(),
        "_city_slug": city_slug,
        "_extracted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    out_path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    return out_path
