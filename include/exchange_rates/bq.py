"""BigQuery operations: client, target table, staging load and MERGE.

Imports google-cloud-bigquery, which is slow to load: import this module inside a
task, not at the top of a DAG file, to keep DAG parsing fast.
"""

from datetime import datetime

from google.cloud import bigquery
from google.cloud.bigquery.retry import DEFAULT_JOB_RETRY, DEFAULT_RETRY
from google.oauth2 import service_account

from include.exchange_rates import config, sql

# BigQuery's built-in retry policies (exponential backoff 1 s -> 60 s, on transient
# errors only), bounded so they fit within the task timeout:
#  - RETRY: one API call (create/update/delete table, polling a job)
#  - JOB_RETRY: re-submits the whole MERGE if it fails with a transient error
#    (e.g. backendError, rateLimitExceeded); safe because the MERGE is idempotent
RETRY = DEFAULT_RETRY.with_timeout(config.BQ_RETRY_TIMEOUT.total_seconds())
JOB_RETRY = DEFAULT_JOB_RETRY.with_timeout(config.BQ_JOB_TIMEOUT.total_seconds())

API_TIMEOUT_S = config.BQ_API_TIMEOUT.total_seconds()
JOB_TIMEOUT_MS = int(config.BQ_JOB_TIMEOUT.total_seconds() * 1000)
# Wait a bit longer than the job timeout, so a slow job fails with BigQuery's own
# "job timed out" error rather than a client-side wait timeout
JOB_WAIT_S = (config.BQ_JOB_TIMEOUT + config.BQ_API_TIMEOUT).total_seconds()

STAGING_SCHEMA = [
    bigquery.SchemaField(name, field_type, mode="REQUIRED")
    for name, field_type in config.SCHEMA_FIELDS
]
TARGET_SCHEMA = STAGING_SCHEMA + [
    bigquery.SchemaField(name, field_type, mode="NULLABLE")
    for name, field_type in config.METADATA_FIELDS
]


def target_table() -> str:
    return f"{config.PROJECT_ID}.{config.DATASET_ID}.{config.TABLE_ID}"


def staging_table(from_date: str, to_date: str) -> str:
    """One staging table per interval, e.g. <target>_staging_19990104_19990115."""
    return f"{target_table()}_staging_{from_date.replace('-', '')}_{to_date.replace('-', '')}"


def make_client(sa_key: dict) -> bigquery.Client:
    """BigQuery client authenticated with a service account key (parsed JSON)."""
    credentials = service_account.Credentials.from_service_account_info(
        sa_key, scopes=["https://www.googleapis.com/auth/cloud-platform"]
    )
    return bigquery.Client(project=config.PROJECT_ID, credentials=credentials)


def ensure_target_table(client: bigquery.Client, table_ref: str) -> list[str]:
    """Create the target table if needed and add missing columns (no-op otherwise).

    Returns the names of the columns added, if any.
    """
    table = client.create_table(
        bigquery.Table(table_ref, schema=TARGET_SCHEMA),
        exists_ok=True,
        retry=RETRY,
        timeout=API_TIMEOUT_S,
    )
    # e.g. the metadata columns, on a table created before they existed
    existing = {field.name for field in table.schema}
    missing = [field for field in TARGET_SCHEMA if field.name not in existing]
    if missing:
        table.schema = list(table.schema) + missing
        client.update_table(table, ["schema"], retry=RETRY, timeout=API_TIMEOUT_S)
    return [field.name for field in missing]


def load_to_staging(client: bigquery.Client, ndjson_path: str, staging_ref: str) -> int:
    """Load a newline-delimited JSON file into the staging table, replacing its content.

    Returns the number of rows loaded.
    """
    job_config = bigquery.LoadJobConfig(
        schema=STAGING_SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        # BigQuery cancels the job itself if it runs longer
        job_timeout_ms=JOB_TIMEOUT_MS,
    )
    with open(ndjson_path, "rb") as f:
        # (the file upload itself is retried by the client, up to 6 times)
        load_job = client.load_table_from_file(
            f, staging_ref, job_config=job_config, timeout=API_TIMEOUT_S
        )
    load_job.result(retry=RETRY, timeout=JOB_WAIT_S)
    return load_job.output_rows


def merge_interval(
    client: bigquery.Client,
    target_ref: str,
    staging_ref: str,
    from_date: str,
    to_date: str,
    dag_run_id: str,
    run_type: str,
    source: str,
    extracted_at: datetime,
):
    """Write the interval from staging into the target table with sql.MERGE_SQL.

    Returns the job's DML statistics (inserted / updated / deleted row counts).
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("from_date", "DATE", from_date),
            bigquery.ScalarQueryParameter("to_date", "DATE", to_date),
            # currencies requested from the API: the only ones the MERGE may delete
            bigquery.ScalarQueryParameter("base", "STRING", config.BASE_CURRENCY.upper()),
            bigquery.ArrayQueryParameter("quotes", "STRING", config.QUOTE_CURRENCY_CODES),
            bigquery.ScalarQueryParameter("dag_run_id", "STRING", dag_run_id),
            bigquery.ScalarQueryParameter("run_type", "STRING", run_type),
            bigquery.ScalarQueryParameter("source", "STRING", source),
            bigquery.ScalarQueryParameter("extracted_at", "TIMESTAMP", extracted_at),
        ],
        job_timeout_ms=JOB_TIMEOUT_MS,
    )
    merge_job = client.query(
        sql.MERGE_SQL.format(target=target_ref, staging=staging_ref),
        job_config=job_config,
        retry=RETRY,
        job_retry=JOB_RETRY,
        timeout=API_TIMEOUT_S,
    )
    merge_job.result(retry=RETRY, timeout=JOB_WAIT_S)
    return merge_job.dml_stats


def drop_table(client: bigquery.Client, table_ref: str) -> None:
    client.delete_table(table_ref, not_found_ok=True, retry=RETRY, timeout=API_TIMEOUT_S)
