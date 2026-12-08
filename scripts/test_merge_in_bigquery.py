"""
Run the loader's MERGE against real BigQuery, on throwaway tables, and check the result.

The unit tests (tests/dags/) fake BigQuery, so they can't tell whether the MERGE does
what it should. This script runs the real statement (bq.merge_interval, i.e.
sql.MERGE_SQL) on a small hand-made target and staging table covering every case:

  key                  target      staging     expected after the MERGE
  2026-11-30 USD       1.04        -           kept      (before the interval)
  2026-12-01 USD       1.05        1.05        untouched (same rate: metadata unchanged)
  2026-12-01 GBP       0.85        0.86        updated
  2026-12-02 USD       1.06        -           deleted   (requested, not returned)
  2026-12-02 JPY       160.0       -           kept      (currency not requested)
  2026-12-03 GBP       -           0.87        inserted

then runs it a second time, which must change nothing (idempotency).

Safe to run: the tables are created in the dev dataset (DBT_DEV_DATASET, never the
dataset Airflow writes to), with a random suffix, expire after an hour and are dropped
at the end. Cost: a few small queries, within the free tier.

Run from the repository root, with the variables of .env and credentials for a
service account / user that can write to the dev dataset (README step 5):

    set -a; source .env; set +a
    dbt_projects/exchange_rates/.venv/bin/python scripts/test_merge_in_bigquery.py

(the dbt virtualenv already has google-cloud-bigquery, a dbt-bigquery dependency).
"""

import os
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # import include.*

from google.cloud import bigquery  # noqa: E402

from include.exchange_rates import bq, config  # noqa: E402

FROM_DATE, TO_DATE = "2026-12-01", "2026-12-03"
OLD_RUN = "seed_run"
OLD_TS = datetime(2026, 1, 1, tzinfo=timezone.utc)

TARGET_ROWS = [  # (date, quote, rate)
    ("2026-11-30", "USD", 1.04),
    ("2026-12-01", "USD", 1.05),
    ("2026-12-01", "GBP", 0.85),
    ("2026-12-02", "USD", 1.06),
    ("2026-12-02", "JPY", 160.0),
]
STAGING_ROWS = [
    ("2026-12-01", "USD", 1.05),
    ("2026-12-01", "GBP", 0.86),
    ("2026-12-03", "GBP", 0.87),
]
EXPECTED = {  # (date, quote) -> rate, after the MERGE
    ("2026-11-30", "USD"): 1.04,
    ("2026-12-01", "USD"): 1.05,
    ("2026-12-01", "GBP"): 0.86,
    ("2026-12-02", "JPY"): 160.0,
    ("2026-12-03", "GBP"): 0.87,
}


def load_rows(client, table_ref, schema, rows):
    """Load rows with a load job (free, no streaming buffer to wait for)."""
    job_config = bigquery.LoadJobConfig(
        schema=schema, write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )
    client.load_table_from_json(rows, table_ref, job_config=job_config).result()


def read_target(client, table_ref):
    query = f"SELECT date, quote, rate, _updated_at, _dag_run_id FROM `{table_ref}`"
    return {(r.date.isoformat(), r.quote): r for r in client.query(query).result()}


def merge(client, target_ref, staging_ref, run_id):
    return bq.merge_interval(
        client, target_ref, staging_ref,
        from_date=FROM_DATE, to_date=TO_DATE,
        dag_run_id=run_id, run_type="manual",
        source="scripts/test_merge_in_bigquery.py",
        extracted_at=datetime.now(timezone.utc),
    )


def main():
    # quotes that will be requested: JPY must not be one of them for this test
    assert "JPY" not in config.QUOTE_CURRENCY_CODES, "pick another 'not requested' currency"
    assert {"USD", "GBP"} <= set(config.QUOTE_CURRENCY_CODES)

    dataset = os.getenv("DBT_DEV_DATASET", "exchange_rates_dev")
    assert dataset != config.DATASET_ID, "refusing to run in the dataset Airflow writes to"

    client = bigquery.Client(project=config.PROJECT_ID)
    suffix = uuid.uuid4().hex[:8]
    target_ref = f"{config.PROJECT_ID}.{dataset}.merge_test_target_{suffix}"
    staging_ref = f"{config.PROJECT_ID}.{dataset}.merge_test_staging_{suffix}"
    print(f"Tables: {target_ref}, {staging_ref}")

    try:
        expires = datetime.now(timezone.utc) + timedelta(hours=1)
        for ref, schema in ((target_ref, bq.TARGET_SCHEMA), (staging_ref, bq.STAGING_SCHEMA)):
            table = bigquery.Table(ref, schema=schema)
            table.expires = expires  # cleaned up by BigQuery even if this script dies
            client.create_table(table)

        load_rows(client, target_ref, bq.TARGET_SCHEMA, [
            {"date": d, "base": "EUR", "quote": q, "rate": r,
             "_inserted_at": OLD_TS.isoformat(), "_updated_at": OLD_TS.isoformat(),
             "_dag_run_id": OLD_RUN}
            for d, q, r in TARGET_ROWS
        ])
        load_rows(client, staging_ref, bq.STAGING_SCHEMA, [
            {"date": d, "base": "EUR", "quote": q, "rate": r} for d, q, r in STAGING_ROWS
        ])

        # --- first run
        stats = merge(client, target_ref, staging_ref, "test_run_1")
        print(f"Run 1: {stats.inserted_row_count} inserted, {stats.updated_row_count} "
              f"updated, {stats.deleted_row_count} deleted")
        rows = read_target(client, target_ref)

        got = {key: row.rate for key, row in rows.items()}
        assert got == EXPECTED, f"Wrong rows after the MERGE:\n  got      {got}\n  expected {EXPECTED}"

        unchanged = rows[("2026-12-01", "USD")]
        assert unchanged._dag_run_id == OLD_RUN, "unchanged row was rewritten"
        assert unchanged._updated_at == OLD_TS, "unchanged row got a new _updated_at"
        assert rows[("2026-12-01", "GBP")]._dag_run_id == "test_run_1", "update not traced"
        assert rows[("2026-12-03", "GBP")]._dag_run_id == "test_run_1", "insert not traced"
        assert (stats.inserted_row_count, stats.updated_row_count, stats.deleted_row_count) == (1, 1, 1)
        for key in (("2026-11-30", "USD"), ("2026-12-02", "JPY")):
            assert rows[key]._dag_run_id == OLD_RUN, f"{key} is outside the MERGE's scope but was rewritten"

        # --- second run: same staging, the table must not change
        stats = merge(client, target_ref, staging_ref, "test_run_2")
        print(f"Run 2: {stats.inserted_row_count} inserted, {stats.updated_row_count} "
              f"updated, {stats.deleted_row_count} deleted")
        again = read_target(client, target_ref)
        assert {k: r.rate for k, r in again.items()} == EXPECTED, "second run changed the rates"
        assert (stats.inserted_row_count, stats.updated_row_count, stats.deleted_row_count) == (0, 0, 0)
        assert all(r._dag_run_id != "test_run_2" for r in again.values()), "second run rewrote rows"

        print("OK: the MERGE inserts, updates, deletes and keeps the right rows, and is idempotent")
    finally:
        for ref in (target_ref, staging_ref):
            client.delete_table(ref, not_found_ok=True)
        print("Test tables dropped")


if __name__ == "__main__":
    main()
