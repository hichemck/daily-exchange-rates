"""
Load EUR exchange rates (USD, GBP, CHF, PLN) from the Frankfurter API into BigQuery.

The DAG works on a date interval [from_date, to_date] (both inclusive):
  1. extract  - fetch the rates for the interval from the API
  2. flatten  - write the records as newline-delimited JSON
  3. load     - load the file into a staging table, then upsert the interval
                into the target table (one atomic MERGE on date, base, quote:
                update changed rates, insert new keys, delete keys no longer
                returned, leave unchanged rows untouched)

Idempotent: running it again for the same interval gives the same rows instead of
duplicating them.

Every row carries metadata to trace it back to the load that wrote it:
  _inserted_at     when the key (date, base, quote) first appeared in the table
  _updated_at      when its rate last changed (= _inserted_at if it never changed)
  _dag_run_id      Airflow run that wrote the row (find its logs in the Airflow UI)
  _run_type        manual / scheduled / backfill / asset_triggered
  _load_from_date  interval requested by that run (a row may belong to a larger reload)
  _load_to_date
  _source          exact API request URL, to replay it
  _extracted_at    when the API was called (can be earlier than the load if it retried)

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

import pendulum
from airflow.sdk import Param, Variable, dag, get_current_context, task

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

# Traceability columns of the target table (NULLABLE: rows loaded before they were
# added have no value until they are reloaded). Not part of the staging table: they
# are filled in by the MERGE.
METADATA_FIELDS = [
    ("_inserted_at", "TIMESTAMP"),
    ("_updated_at", "TIMESTAMP"),
    ("_dag_run_id", "STRING"),
    ("_run_type", "STRING"),
    ("_load_from_date", "DATE"),
    ("_load_to_date", "DATE"),
    ("_source", "STRING"),
    ("_extracted_at", "TIMESTAMP"),
]


@dag(
    start_date=pendulum.datetime(2026, 1, 1),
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
    def extract(interval: dict) -> dict:
        query = urllib.parse.urlencode(
            {
                "from": interval["from_date"],
                "to": interval["to_date"],
                "base": BASE_CURRENCY,
                "quotes": QUOTE_CURRENCIES,
            }
        )
        source = f"{API_URL}?{query}"
        request = urllib.request.Request(source, headers={"Accept": "application/json"})
        extracted_at = pendulum.now("UTC")
        with urllib.request.urlopen(request, timeout=60) as response:
            data = json.load(response)

        os.makedirs(DATA_DIR, exist_ok=True)
        raw_path = f"{DATA_DIR}/raw_{interval['from_date']}_{interval['to_date']}.json"
        with open(raw_path, "w") as f:
            json.dump(data, f)

        print(f"Fetched {len(data)} records from {source} into {raw_path}")
        return {
            "raw_path": raw_path,
            "source": source,
            "extracted_at": extracted_at.isoformat(),
        }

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
    def load(flattened_path: str, interval: dict, extracted: dict):
        from google.cloud import bigquery
        from google.oauth2 import service_account

        context = get_current_context()
        run_type = context["dag_run"].run_type
        run_type = getattr(run_type, "value", run_type)  # DagRunType enum -> "manual"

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

        target_schema = schema + [
            bigquery.SchemaField(name, field_type, mode="NULLABLE")
            for name, field_type in METADATA_FIELDS
        ]

        # Make sure the target table exists (no-op if the initial load already created it)
        table = client.create_table(
            bigquery.Table(table_ref, schema=target_schema), exists_ok=True
        )
        # Add the metadata columns to a table created before they existed (no-op afterwards)
        existing = {field.name for field in table.schema}
        missing = [field for field in target_schema if field.name not in existing]
        if missing:
            table.schema = list(table.schema) + missing
            client.update_table(table, ["schema"])
            print(f"Added columns to {table_ref}: {[field.name for field in missing]}")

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
            #    A) Replace the interval (COMMENTED OUT below): ON FALSE never matches, so every
            #       target row of the interval is deleted and every staging row is
            #       inserted. The interval ends up exactly equal to the API response.
            #       Use it when:
            #       - the table is raw data that should mirror the source
            #       - rows can disappear from the source (they are removed here too)
            #       - you want re-runs to clean up earlier damage (e.g. duplicates)
            #       - staging may contain duplicate keys (no error, though they would
            #         be inserted as-is)
            #       _inserted_at / _updated_at are carried over from the previous
            #       version of each key (LEFT JOIN on the target), so they still mean
            #       "first seen" / "rate last changed". The run metadata (_dag_run_id,
            #       _source, ...) always points to the last run that wrote the row.
            #       Drawback: unchanged rows are rewritten too, so every row of the
            #       interval looks "new" to change tracking (CHANGES(), incremental
            #       dbt models).
            #
            #    B) Upsert on the key (date, base, quote) (ACTIVE):
            #       update the rate when it changed, insert new rows, leave unchanged
            #       rows untouched, delete rows of the interval missing from staging.
            #       Use it when:
            #       - the run metadata (_dag_run_id, _source, ...) should point to the
            #         run that last CHANGED the row, not the last one that reloaded it
            #       - downstream jobs read only changed rows (CHANGES(), incremental
            #         dbt models, CDC)
            #       Requirements: the key must be unique in staging (ensured below with
            #       QUALIFY, otherwise the MERGE fails because a target row may match
            #       only one source row) and in the target (existing duplicates are
            #       not cleaned up, they are all matched and updated).
            #       It costs about the same as A: BigQuery bills bytes scanned and DML
            #       rewrites whole storage files, so skipping unchanged rows saves little.
            #
            #    To switch, comment out the B query and uncomment the A query.

            # A) Replace the interval (to use it, comment out B below and uncomment this)
            # sql = f"""
            # MERGE `{table_ref}` AS t
            # USING (
            #     SELECT
            #         stg.date, stg.base, stg.quote, stg.rate,
            #         -- carry over when the key first appeared (now if it is new)
            #         COALESCE(prev._inserted_at, CURRENT_TIMESTAMP()) AS _inserted_at,
            #         -- carry over when the rate last changed, unless it changes now
            #         IF(
            #             prev.rate = stg.rate,
            #             COALESCE(prev._updated_at, CURRENT_TIMESTAMP()),
            #             CURRENT_TIMESTAMP()
            #         ) AS _updated_at
            #     FROM `{staging_ref}` AS stg
            #     LEFT JOIN (
            #         -- current version of each key (one per key, in case of duplicates)
            #         SELECT date, base, quote, rate, _inserted_at, _updated_at
            #         FROM `{table_ref}`
            #         WHERE date BETWEEN @from_date AND @to_date
            #         QUALIFY ROW_NUMBER() OVER (
            #             PARTITION BY date, base, quote
            #             ORDER BY _inserted_at IS NULL, _inserted_at
            #         ) = 1
            #     ) AS prev
            #         ON prev.date = stg.date AND prev.base = stg.base AND prev.quote = stg.quote
            #     WHERE stg.date BETWEEN @from_date AND @to_date
            # ) AS s
            # ON FALSE
            # WHEN NOT MATCHED BY SOURCE AND t.date BETWEEN @from_date AND @to_date THEN
            #     DELETE
            # WHEN NOT MATCHED BY TARGET THEN
            #     INSERT (
            #         date, base, quote, rate,
            #         _inserted_at, _updated_at, _dag_run_id, _run_type,
            #         _load_from_date, _load_to_date, _source, _extracted_at
            #     )
            #     VALUES (
            #         s.date, s.base, s.quote, s.rate,
            #         s._inserted_at, s._updated_at, @dag_run_id, @run_type,
            #         @from_date, @to_date, @source, @extracted_at
            #     )
            # """

            # B) Upsert on the key (date, base, quote)
            sql = f"""
            MERGE `{table_ref}` AS t
            USING (
                SELECT date, base, quote, rate
                FROM `{staging_ref}`
                WHERE date BETWEEN @from_date AND @to_date
                -- keep one row per key, otherwise the MERGE fails on duplicates
                QUALIFY ROW_NUMBER() OVER (PARTITION BY date, base, quote) = 1
            ) AS s
            ON t.date = s.date AND t.base = s.base AND t.quote = s.quote
            -- same key, different rate (or a row loaded before the metadata
            -- columns existed): update it
            WHEN MATCHED AND (t.rate != s.rate OR t._inserted_at IS NULL) THEN
                UPDATE SET
                    rate = s.rate,
                    _inserted_at = COALESCE(t._inserted_at, CURRENT_TIMESTAMP()),
                    _updated_at = CURRENT_TIMESTAMP(),
                    _dag_run_id = @dag_run_id,
                    _run_type = @run_type,
                    _load_from_date = @from_date,
                    _load_to_date = @to_date,
                    _source = @source,
                    _extracted_at = @extracted_at
            -- same key, same rate: no clause applies, the row is left untouched
            -- new key: insert it
            WHEN NOT MATCHED BY TARGET THEN
                INSERT (
                    date, base, quote, rate,
                    _inserted_at, _updated_at, _dag_run_id, _run_type,
                    _load_from_date, _load_to_date, _source, _extracted_at
                )
                VALUES (
                    s.date, s.base, s.quote, s.rate,
                    CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), @dag_run_id, @run_type,
                    @from_date, @to_date, @source, @extracted_at
                )
            -- key of the interval no longer returned by the API: delete it
            WHEN NOT MATCHED BY SOURCE AND t.date BETWEEN @from_date AND @to_date THEN
                DELETE
            """

            query_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("from_date", "DATE", interval["from_date"]),
                    bigquery.ScalarQueryParameter("to_date", "DATE", interval["to_date"]),
                    bigquery.ScalarQueryParameter("dag_run_id", "STRING", context["run_id"]),
                    bigquery.ScalarQueryParameter("run_type", "STRING", str(run_type)),
                    bigquery.ScalarQueryParameter("source", "STRING", extracted["source"]),
                    bigquery.ScalarQueryParameter(
                        "extracted_at", "TIMESTAMP", pendulum.parse(extracted["extracted_at"])
                    ),
                ]
            )
            merge_job = client.query(sql, job_config=query_config)
            merge_job.result()
        finally:
            client.delete_table(staging_ref, not_found_ok=True)

        stats = merge_job.dml_stats
        print(
            f"Merged {interval['from_date']} -> {interval['to_date']} into {table_ref}: "
            f"{stats.inserted_row_count} inserted, {stats.updated_row_count} updated, "
            f"{stats.deleted_row_count} deleted"
        )

    interval = get_interval()
    extracted = extract(interval)
    flattened_path = flatten(extracted["raw_path"])
    load(flattened_path, interval, extracted)


exchange_rates_to_bq()
