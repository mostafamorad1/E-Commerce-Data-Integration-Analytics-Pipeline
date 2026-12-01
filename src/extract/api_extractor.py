"""REST API extraction with retry + backoff, cache, and a fallback file.

Which API to use is still a team decision (the plan requires one REST
source, FR-01). The helper `fetch_json` is generic; `extract_fx_rate` is an
example that gets a currency rate (Olist prices are in BRL).
Set FX_API_URL to the endpoint the team picks.
"""
import json
import logging
import os
import time
from pathlib import Path

import pandas as pd
import requests

from .config import CACHE_DIR, FALLBACK_DIR
from .errors import ExtractError

log = logging.getLogger(__name__)

RETRY_STATUS = {429, 500, 502, 503, 504}


def fetch_json(url, params=None, retries=3, backoff=2.0, timeout=10,
               cache_path=None, fallback_path=None):
    """GET a URL and return parsed JSON.

    1. Try up to `retries` times, waiting backoff, backoff*2, ... seconds.
    2. On success, save the response to `cache_path`.
    3. If every attempt fails, use the cache, then the fallback file.
    4. If nothing is available, raise ExtractError (the Airflow task fails).
    """
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=timeout)
            if resp.status_code in RETRY_STATUS:
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            data = resp.json()
            if cache_path:
                cache_path = Path(cache_path)
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_text(json.dumps(data), encoding="utf-8")
            return data
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            log.warning("API attempt %d/%d failed: %s", attempt, retries, exc)
            if attempt < retries:
                time.sleep(backoff * 2 ** (attempt - 1))

    for label, path in (("cache", cache_path), ("fallback", fallback_path)):
        if path and Path(path).exists():
            log.warning("API unavailable, using %s file %s", label, path)
            return json.loads(Path(path).read_text(encoding="utf-8"))

    raise ExtractError(f"API failed after {retries} attempts and no cache/fallback: {last_error}")


def extract_fx_rate(base="USD", target="BRL"):
    """Return a one-row DataFrame with the latest base->target rate.

    The response parsing below matches the Frankfurter format
    ({"date": ..., "rates": {"BRL": 5.0}}). If the team picks another API,
    only the URL and these few lines change.
    """
    url = os.getenv("FX_API_URL", "https://api.frankfurter.dev/v1/latest")
    data = fetch_json(
        url, params={"base": base, "symbols": target},
        cache_path=CACHE_DIR / "fx_rate.json",
        fallback_path=FALLBACK_DIR / "fx_rate.json",
    )
    try:
        rate = float(data["rates"][target])
        rate_date = data["date"]
    except (KeyError, TypeError, ValueError) as exc:
        raise ExtractError(f"Unexpected API response format: {data}") from exc

    return pd.DataFrame([{"rate_date": rate_date, "base_currency": base,
                          "target_currency": target, "rate": rate}])
