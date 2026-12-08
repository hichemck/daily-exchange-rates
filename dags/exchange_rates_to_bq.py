"""
Load EUR exchange rates (USD, GBP, CHF, PLN, AED, ZAR, AUD, CAD) from the Frankfurter API into BigQuery.

The DAG works on a date interval [from_date, to_date] (both inclusive):
  1. get_interval - resolve the interval from the params or the run date
  2. extract      - fetch the rates for the interval from the API, and fail if the
                    response is empty or incomplete (transform.check_completeness)
  3. flatten      - write the records as newline-delimited JSON
  4. load         - load the file into a staging table, then upsert the interval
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
  - Scheduled run (daily): reloads the last config.LOOKBACK_DAYS days, up to the
    previous day, so a failed day or a revised rate is caught up by the next runs.

Authentication uses a service account key stored as a JSON Airflow Variable
named "bq_loader_sacc_key" (Admin -> Variables): paste the full content of the
service account key file as its value.

The logic lives in include/exchange_rates (config, api, transform, bq, sql); this
file only defines the DAG and its tasks.

Downstream: a successful load updates the Asset assets.RAW_TABLE, which triggers the
exchange_rates_dbt DAG (dbt models in dbt_projects/exchange_rates, run with Cosmos).
"""

import json
import os

import pendulum
from airflow.sdk import Param, Variable, dag, get_current_context, task

from include.exchange_rates import api, assets, config, transform


@dag(
    start_date=pendulum.datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,  # avoid concurrent runs writing the same table
    dagrun_timeout=config.DAG_RUN_TIMEOUT,  # fail the run if it is still going after this
    default_args={
        "retries": config.TASK_RETRIES,
        "retry_delay": config.TASK_RETRY_DELAY,
        "retry_exponential_backoff": config.TASK_RETRY_BACKOFF,
        "max_retry_delay": config.TASK_MAX_RETRY_DELAY,
        # default for any task without its own execution_timeout
        "execution_timeout": config.SHORT_TASK_TIMEOUT,
    },
    tags=["exchange_rates", "bigquery"],
    params={
        "from_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="First date to load (YYYY-MM-DD). Leave both dates empty to reload the last days, as scheduled runs do.",
        ),
        "to_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Last date to load, inclusive (YYYY-MM-DD). Leave empty to load from_date only.",
        ),
        "allow_incomplete": Param(
            False,
            type="boolean",
            description=(
                "Load the API response even if it is empty or incomplete (e.g. reloading "
                "an old date where a currency had no rate). Missing rows are deleted."
            ),
        ),
    },
)
def exchange_rates_to_bq():
    @task(execution_timeout=config.SHORT_TASK_TIMEOUT)
    def get_interval() -> dict:
        context = get_current_context()
        params = context["params"]
        interval = transform.resolve_interval(
            params.get("from_date"),
            params.get("to_date"),
            run_after=context["dag_run"].run_after.date(),
        )
        print(f"Interval: {interval['from_date']} -> {interval['to_date']}")
        return {**interval, "allow_incomplete": bool(params.get("allow_incomplete"))}

    @task(execution_timeout=config.EXTRACT_TASK_TIMEOUT)
    def extract(interval: dict) -> dict:
        source = api.rates_url(interval["from_date"], interval["to_date"])
        extracted_at = pendulum.now("UTC")
        records = api.fetch_json(source)

        # Fails the task (retried: the rates may be published late) rather than load
        # a response that would delete rows from the table
        if interval.get("allow_incomplete"):
            print("Completeness check skipped (allow_incomplete)")
        else:
            print(transform.check_completeness(records, interval))

        os.makedirs(config.DATA_DIR, exist_ok=True)
        raw_path = f"{config.DATA_DIR}/raw_{interval['from_date']}_{interval['to_date']}.json"
        with open(raw_path, "w") as f:
            json.dump(records, f)

        print(f"Fetched {len(records)} records from {source} into {raw_path}")
        return {
            "raw_path": raw_path,
            "source": source,
            "extracted_at": extracted_at.isoformat(),
        }

    @task(execution_timeout=config.SHORT_TASK_TIMEOUT)
    def flatten(raw_path: str) -> str:
        with open(raw_path) as f:
            records = json.load(f)

        flattened_path = raw_path.replace("raw_", "flattened_")
        with open(flattened_path, "w") as f:
            f.write(transform.to_ndjson(records))

        print(f"Flattened {len(records)} records into {flattened_path}")
        return flattened_path

    # outlets: a successful load marks the raw table as updated, which triggers the
    # exchange_rates_dbt DAG (dbt models built on top of it)
    @task(execution_timeout=config.LOAD_TASK_TIMEOUT, outlets=[assets.RAW_TABLE])
    def load(flattened_path: str, interval: dict, extracted: dict):
        # Imported here: google-cloud-bigquery is slow to load, keep DAG parsing fast
        from include.exchange_rates import bq

        if os.path.getsize(flattened_path) == 0:
            # Only with allow_incomplete (extract fails otherwise): don't wipe the interval
            print("No records for this interval, nothing to load")
            return

        context = get_current_context()
        run_type = context["dag_run"].run_type
        run_type = getattr(run_type, "value", run_type)  # DagRunType enum -> "manual"

        client = bq.make_client(Variable.get(config.SA_KEY_VARIABLE, deserialize_json=True))
        target_ref = bq.target_table()
        staging_ref = bq.staging_table(interval["from_date"], interval["to_date"])

        added = bq.ensure_target_table(client, target_ref)
        if added:
            print(f"Added columns to {target_ref}: {added}")

        # 1. Load the flattened file into the interval's staging table
        rows = bq.load_to_staging(client, flattened_path, staging_ref)
        print(f"Loaded {rows} rows into {staging_ref}")

        # 2. MERGE the interval into the target table, then drop the staging table
        try:
            stats = bq.merge_interval(
                client,
                target_ref,
                staging_ref,
                from_date=interval["from_date"],
                to_date=interval["to_date"],
                dag_run_id=context["run_id"],
                run_type=str(run_type),
                source=extracted["source"],
                extracted_at=pendulum.parse(extracted["extracted_at"]),
            )
        finally:
            bq.drop_table(client, staging_ref)

        print(
            f"Merged {interval['from_date']} -> {interval['to_date']} into {target_ref}: "
            f"{stats.inserted_row_count} inserted, {stats.updated_row_count} updated, "
            f"{stats.deleted_row_count} deleted"
        )

    interval = get_interval()
    extracted = extract(interval)
    flattened_path = flatten(extracted["raw_path"])
    load(flattened_path, interval, extracted)


exchange_rates_to_bq()
