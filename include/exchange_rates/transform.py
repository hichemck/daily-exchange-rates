"""Pure transformations: interval resolution and flattening of the API records."""

import json
from datetime import date, timedelta

from include.exchange_rates import config


def resolve_interval(from_date: str | None, to_date: str | None, run_after: date) -> dict:
    """Interval [from_date, to_date] (inclusive) to load, as ISO dates.

    - from_date not given (scheduled run): the day before run_after
    - to_date not given: same as from_date (a single day)
    """
    start = date.fromisoformat(from_date) if from_date else run_after - timedelta(days=1)
    end = date.fromisoformat(to_date) if to_date else start

    if end < start:
        raise ValueError(f"to_date ({end}) is before from_date ({start})")

    return {"from_date": start.isoformat(), "to_date": end.isoformat()}


def to_ndjson(records: list[dict]) -> str:
    """Newline-delimited JSON with the schema's columns only (the format BigQuery loads).

    BigQuery can't load a JSON array, hence one JSON object per line.
    """
    fields = [name for name, _ in config.SCHEMA_FIELDS]
    return "\n".join(json.dumps({k: record[k] for k in fields}) for record in records)
