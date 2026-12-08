"""Pure transformations: interval resolution and flattening of the API records."""

import json
from collections import Counter
from datetime import date, timedelta

from include.exchange_rates import config


def resolve_interval(
    from_date: str | None,
    to_date: str | None,
    run_after: date,
    lookback_days: int = config.LOOKBACK_DAYS,
) -> dict:
    """Interval [from_date, to_date] (inclusive) to load, as ISO dates.

    - neither given (scheduled run): the last lookback_days days before run_after,
      i.e. [run_after - lookback_days, run_after - 1]
    - from_date given, to_date not: that single day
    - both given: that interval
    """
    if lookback_days < 1:
        raise ValueError(f"lookback_days must be at least 1, got {lookback_days}")

    if from_date:
        start = date.fromisoformat(from_date)
        end = date.fromisoformat(to_date) if to_date else start
    elif to_date:
        raise ValueError("to_date is set without from_date: set both, or neither")
    else:
        start = run_after - timedelta(days=lookback_days)
        end = run_after - timedelta(days=1)

    if end < start:
        raise ValueError(f"to_date ({end}) is before from_date ({start})")

    return {"from_date": start.isoformat(), "to_date": end.isoformat()}


def check_completeness(
    records: list[dict],
    interval: dict,
    quotes: list[str] = config.QUOTE_CURRENCY_CODES,
    min_ratio: float = config.MIN_COMPLETENESS,
) -> str:
    """Fail if the API response has too few records for the interval to be loaded.

    Expected: one record per day of the interval and per quote currency (the API
    returns weekends too). Raises ValueError if the response is empty, or has fewer
    than min_ratio of the expected records. Returns a one-line summary otherwise.
    """
    days = (
        date.fromisoformat(interval["to_date"]) - date.fromisoformat(interval["from_date"])
    ).days + 1
    expected = days * len(quotes)
    received = len(records)
    summary = (
        f"{received} records for {interval['from_date']} -> {interval['to_date']}, "
        f"expected {expected} ({days} days x {len(quotes)} currencies)"
    )

    if received == 0:
        raise ValueError(f"The API returned no records: {summary}")
    if received < min_ratio * expected:
        per_quote = Counter(record["quote"] for record in records)
        counts = ", ".join(f"{quote}: {per_quote.get(quote, 0)}" for quote in quotes)
        raise ValueError(
            f"Incomplete API response, below {min_ratio:.0%} of the expected records: "
            f"{summary}. Records per currency: {counts}. Loading it would delete the "
            "missing rows: check the API, or trigger the run with allow_incomplete "
            "if this is expected."
        )
    return summary


def to_ndjson(records: list[dict]) -> str:
    """Newline-delimited JSON with the schema's columns only (the format BigQuery loads).

    BigQuery can't load a JSON array, hence one JSON object per line.
    """
    fields = [name for name, _ in config.SCHEMA_FIELDS]
    return "\n".join(json.dumps({k: record[k] for k in fields}) for record in records)
