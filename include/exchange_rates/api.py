"""Frankfurter API client."""

import json
import random
import time
import urllib.error
import urllib.parse
import urllib.request

from include.exchange_rates import config


def rates_url(from_date: str, to_date: str) -> str:
    """URL of the rates of every quote currency for [from_date, to_date] (inclusive)."""
    query = urllib.parse.urlencode(
        {
            "from": from_date,
            "to": to_date,
            "base": config.BASE_CURRENCY,
            "quotes": config.QUOTE_CURRENCIES,
        }
    )
    return f"{config.API_URL}?{query}"


def fetch_json(url: str):
    """GET a JSON document, retrying transient failures with exponential backoff.

    Retried: network errors, timeouts, HTTP 429 (rate limited) and 5xx (server side).
    Not retried: other HTTP errors (e.g. 400, 404), which won't fix themselves.
    """
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    for attempt in range(1, config.API_MAX_ATTEMPTS + 1):
        retry_after = None
        try:
            with urllib.request.urlopen(
                request, timeout=config.API_TIMEOUT.total_seconds()
            ) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:  # subclass of URLError: catch it first
            if e.code != 429 and e.code < 500:
                raise
            error = e
            retry_after = e.headers.get("Retry-After")
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            error = e

        if attempt == config.API_MAX_ATTEMPTS:
            raise error

        # 2 s, 4 s, 8 s, ... capped, with jitter so parallel clients don't retry in sync
        backoff = min(
            config.API_BACKOFF_INITIAL.total_seconds() * 2 ** (attempt - 1),
            config.API_BACKOFF_MAX.total_seconds(),
        )
        delay = backoff / 2 + random.uniform(0, backoff / 2)
        if retry_after and retry_after.isdigit():  # the server says how long to wait
            delay = min(max(delay, int(retry_after)), config.API_BACKOFF_MAX.total_seconds())
        print(
            f"Attempt {attempt}/{config.API_MAX_ATTEMPTS} failed ({error}), "
            f"retrying in {delay:.1f} s"
        )
        time.sleep(delay)
