"""Settings of the exchange rates pipeline."""

import os
from datetime import timedelta

# --- Source: Frankfurter API
API_URL = "https://api.frankfurter.dev/v2/rates"
BASE_CURRENCY = "eur"
QUOTE_CURRENCIES = "usd,gbp,chf,pln,aed,zar,aud,cad"  # comma-separated list of currencies to fetch


def _required_env(name: str) -> str:
    """Value of a required environment variable, with a clear error if it is unset."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is not set: see .env.example for the "
            "variables to set (in .env for astro dev, or in the deployment settings)."
        )
    return value


# --- Destination: BigQuery. No defaults in the code: set them in the environment
# (.env for astro dev, see .env.example). Also read by the dbt project.
PROJECT_ID = _required_env("BQ_PROJECT_ID")
DATASET_ID = _required_env("BQ_DATASET_ID")
TABLE_ID = _required_env("BQ_TABLE_ID")

# Airflow Variable holding the service account key (JSON) used to write to BigQuery
SA_KEY_VARIABLE = "bq_loader_sacc_key"

# Where intermediate files are written (shared by tasks when running locally with astro dev)
DATA_DIR = "/tmp/exchange_rates"

# Columns of the API records, loaded into staging (all REQUIRED)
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

# --- Timeouts. Two layers:
#  - inner timeouts (API request, BigQuery calls and jobs) make a stuck call fail with
#    a clear error, and cancel the BigQuery job on Google's side (a job keeps running
#    if only Airflow gives up on it);
#  - execution_timeout on each task is the safety net: Airflow kills the task if it
#    runs longer, whatever it is stuck on. It applies per attempt; retries start over.
API_TIMEOUT = timedelta(seconds=60)  # API connection / response wait
BQ_API_TIMEOUT = timedelta(seconds=60)  # one BigQuery API call (create/update/delete table)
BQ_JOB_TIMEOUT = timedelta(minutes=10)  # one BigQuery job (load into staging, MERGE)

SHORT_TASK_TIMEOUT = timedelta(minutes=2)  # get_interval, flatten: local work only
EXTRACT_TASK_TIMEOUT = timedelta(minutes=6)  # API request, with its retries (worst ~4.5 min)
LOAD_TASK_TIMEOUT = timedelta(minutes=30)  # 2 BigQuery jobs + table calls
DAG_RUN_TIMEOUT = timedelta(hours=3)  # whole run, all task retries included

# --- Retries with exponential backoff. Two layers as well:
#  - inside a task, transient errors (network, rate limits, 5xx) are retried within
#    seconds, so a short glitch doesn't fail the task;
#  - Airflow retries the whole task with growing delays if it still fails, giving a
#    longer outage time to pass. Each delay gets random jitter from Airflow.
API_MAX_ATTEMPTS = 4  # 1 call + 3 retries
API_BACKOFF_INITIAL = timedelta(seconds=2)  # then 4 s, 8 s, ... (with jitter)
API_BACKOFF_MAX = timedelta(seconds=30)
BQ_RETRY_TIMEOUT = timedelta(minutes=2)  # total time retrying one BigQuery API call

TASK_RETRIES = 3
TASK_RETRY_DELAY = timedelta(minutes=2)  # then about 4 min, 8 min
TASK_RETRY_BACKOFF = 2.0  # multiplier between two Airflow retries
TASK_MAX_RETRY_DELAY = timedelta(minutes=20)
