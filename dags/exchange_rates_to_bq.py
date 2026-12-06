"""
Load EUR exchange rates (USD, GBP, CHF, PLN) from the Frankfurter API into BigQuery.

The DAG works on a date interval [from_date, to_date] (both inclusive):
  1. extract  - fetch the rates for the interval from the API
  2. flatten  - write the records as newline-delimited JSON
  3. load     - load the file into a staging table, then replace the interval
                in the target table (one atomic MERGE: delete + insert)

Idempotent: running it again for the same interval replaces that interval's rows
instead of duplicating them.

Interval:
  - Manual run: trigger with params, e.g. {"from_date": "2026-11-01", "to_date": "2026-11-30"}
  - Scheduled run (daily): loads the previous day.

Authentication uses a service account key stored as a JSON Airflow Variable
named "bq_loader_sacc_key" (Admin -> Variables): paste the full content of the
service account key file as its value.
"""

import json
import os
import urllib.parse
import urllib.request
from datetime import date, timedelta

from airflow.sdk import Param, Variable, dag, get_current_context, task
from pendulum import datetime

API_URL = "https://api.frankfurter.dev/v2/rates"
BASE_CURRENCY = "eur"
QUOTE_CURRENCIES = "usd,gbp,chf,pln"

PROJECT_ID = os.getenv("BQ_PROJECT_ID", "cedar-league-516812-u6")
DATASET_ID = os.getenv("BQ_DATASET_ID", "exchange_rates")
TABLE_ID = os.getenv("BQ_TABLE_ID", "daily_exchange_rates_raw")

# Airflow Variable holding the service account key (JSON) used to write to BigQuery
SA_KEY_VARIABLE = "bq_loader_sacc_key"

# Where intermediate files are written (shared by tasks when running locally with astro dev)
DATA_DIR = "/tmp/exchange_rates"

SCHEMA_FIELDS = [
    ("date", "DATE"),
    ("base", "STRING"),
    ("quote", "STRING"),
    ("rate", "FLOAT64"),
]


@dag(
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,  # avoid concurrent runs writing the same table
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["exchange_rates", "bigquery"],
    params={
        "from_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="First date to load (YYYY-MM-DD). Leave empty to load the previous day.",
        ),
        "to_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Last date to load, inclusive (YYYY-MM-DD). Leave empty to use from_date.",
        ),
    },
)
def exchange_rates_to_bq():
    @task
    def get_interval() -> dict:
        context = get_current_context()
        params = context["params"]

        if params.get("from_date"):
            from_date = date.fromisoformat(params["from_date"])
        else:
            # Scheduled run: the day before the run
            run_after = context["dag_run"].run_after
            from_date = run_after.date() - timedelta(days=1)

        to_date = date.fromisoformat(params["to_date"]) if params.get("to_date") else from_date

        if to_date < from_date:
            raise ValueError(f"to_date ({to_date}) is before from_date ({from_date})")

        print(f"Interval: {from_date} -> {to_date}")
        return {"from_date": from_date.isoformat(), "to_date": to_date.isoformat()}

    @task
    def extract(interval: dict) -> str:
        query = urllib.parse.urlencode(
            {
                "from": interval["from_date"],
                "to": interval["to_date"],
                "base": BASE_CURRENCY,
                "quotes": QUOTE_CURRENCIES,
            }
        )
        request = urllib.request.Request(
            f"{API_URL}?{query}", headers={"Accept": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=60) as response:
            data = json.load(response)

        os.makedirs(DATA_DIR, exist_ok=True)
        raw_path = f"{DATA_DIR}/raw_{interval['from_date']}_{interval['to_date']}.json"
        with open(raw_path, "w") as f:
            json.dump(data, f)

        print(f"Fetched {len(data)} records into {raw_path}")
        return raw_path

    @task
    def flatten(raw_path: str) -> str:
        # Flatten json records: one JSON object per line (newline-delimited JSON for BigQuery)
        with open(raw_path) as f:
            json_data = json.load(f)

        flattened_path = raw_path.replace("raw_", "flattened_")
        fields = [name for name, _ in SCHEMA_FIELDS]
        with open(flattened_path, "w") as f:
            f.write("\n".join(json.dumps({k: record[k] for k in fields}) for record in json_data))

        print(f"Flattened {len(json_data)} records into {flattened_path}")
        return flattened_path

    @task
    def load(flattened_path: str, interval: dict):
        from google.cloud import bigquery
        from google.oauth2 import service_account

        if os.path.getsize(flattened_path) == 0:
            # Don't wipe the interval if the API returned nothing (e.g. rates not published yet)
            print("No records for this interval, nothing to load")
            return

        sa_key = Variable.get(SA_KEY_VARIABLE, deserialize_json=True)
        credentials = service_account.Credentials.from_service_account_info(
            sa_key, scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        client = bigquery.Client(project=PROJECT_ID, credentials=credentials)
        table_ref = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"
        staging_ref = (
            f"{table_ref}_staging_"
            f"{interval['from_date'].replace('-', '')}_{interval['to_date'].replace('-', '')}"
        )
        schema = [
            bigquery.SchemaField(name, field_type, mode="REQUIRED")
            for name, field_type in SCHEMA_FIELDS
        ]

        # Make sure the target table exists (no-op if the initial load already created it)
        client.create_table(bigquery.Table(table_ref, schema=schema), exists_ok=True)

        # 1. Load the flattened file into a staging table (overwritten on every run)
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        )
        with open(flattened_path, "rb") as f:
            load_job = client.load_table_from_file(f, staging_ref, job_config=job_config)
        load_job.result()
        print(f"Loaded {load_job.output_rows} rows into {staging_ref}")

        try:
            # 2. Write the interval into the target table with a single MERGE statement.
            #    A single DML statement is atomic, and unlike a multi-statement
            #    transaction, BigQuery retries it by itself when it conflicts with
            #    another update of the table.
            #
            #    Two ways to write it (both idempotent: re-running an interval gives
            #    the same table):
            #
            #    A) Replace the interval (ACTIVE): ON FALSE never matches, so every
            #       target row of the interval is deleted and every staging row is
            #       inserted. The interval ends up exactly equal to the API response.
            #       Use it when:
            #       - the table is raw data that should mirror the source
            #       - rows can disappear from the source (they are removed here too)
            #       - you want re-runs to clean up earlier damage (e.g. duplicates)
            #       - staging may contain duplicate keys (no error, though they would
            #         be inserted as-is)
            #       Drawback: unchanged rows are rewritten too, so every row of the
            #       interval looks "new" to change tracking (CHANGES(), incremental
            #       dbt models, an updated_at column).
            #
            #    B) Upsert on the key (date, base, quote) (COMMENTED OUT below):
            #       update the rate when it changed, insert new rows, leave unchanged
            #       rows untouched, delete rows of the interval missing from staging.
            #       Use it when:
            #       - you add an updated_at / loaded_at column that should only change
            #         when the rate really changed
            #       - downstream jobs read only changed rows (CHANGES(), incremental
            #         dbt models, CDC)
            #       Requirements: the key must be unique in staging (ensured below with
            #       QUALIFY, otherwise the MERGE fails because a target row may match
            #       only one source row) and in the target (existing duplicates are
            #       not cleaned up, they are all matched and updated).
            #       It costs about the same as A: BigQuery bills bytes scanned and DML
            #       rewrites whole storage files, so skipping unchanged rows saves little.
            #
            #    To switch, comment out the A query and uncomment the B query.

            # A) Replace the interval
            sql = f"""
            MERGE `{table_ref}` AS t
            USING (
                SELECT date, base, quote, rate
                FROM `{staging_ref}`
                WHERE date BETWEEN @from_date AND @to_date
            ) AS s
            ON FALSE
            WHEN NOT MATCHED BY SOURCE AND t.date BETWEEN @from_date AND @to_date THEN
                DELETE
            WHEN NOT MATCHED BY TARGET THEN
                INSERT (date, base, quote, rate) VALUES (s.date, s.base, s.quote, s.rate)
            """

            # B) Upsert on the key (date, base, quote)
            # sql = f"""
            # MERGE `{table_ref}` AS t
            # USING (
            #     SELECT date, base, quote, rate
            #     FROM `{staging_ref}`
            #     WHERE date BETWEEN @from_date AND @to_date
            #     -- keep one row per key, otherwise the MERGE fails on duplicates
            #     QUALIFY ROW_NUMBER() OVER (PARTITION BY date, base, quote) = 1
            # ) AS s
            # ON t.date = s.date AND t.base = s.base AND t.quote = s.quote
            # -- same key, different rate: update it
            # WHEN MATCHED AND t.rate != s.rate THEN
            #     UPDATE SET rate = s.rate
            # -- same key, same rate: no clause applies, the row is left untouched
            # -- new key: insert it
            # WHEN NOT MATCHED BY TARGET THEN
            #     INSERT (date, base, quote, rate) VALUES (s.date, s.base, s.quote, s.rate)
            # -- key of the interval no longer returned by the API: delete it
            # WHEN NOT MATCHED BY SOURCE AND t.date BETWEEN @from_date AND @to_date THEN
            #     DELETE
            # """

            query_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("from_date", "DATE", interval["from_date"]),
                    bigquery.ScalarQueryParameter("to_date", "DATE", interval["to_date"]),
                ]
            )
            client.query(sql, job_config=query_config).result()
        finally:
            client.delete_table(staging_ref, not_found_ok=True)

        print(
            f"Replaced {interval['from_date']} -> {interval['to_date']} in {table_ref} "
            f"with {load_job.output_rows} rows"
        )

    interval = get_interval()
    raw_path = extract(interval)
    flattened_path = flatten(raw_path)
    load(flattened_path, interval)


exchange_rates_to_bq()
