"""Settings of the exchange rates pipeline."""

import os
from datetime import timedelta
from pathlib import Path

# --- Source: Frankfurter API
API_URL = "https://api.frankfurter.dev/v2/rates"
BASE_CURRENCY = "eur"
QUOTE_CURRENCIES = "usd,gbp,chf,pln,aed,zar,aud,cad"  # comma-separated list of currencies to fetch
# The same currencies as the API returns them (upper case), e.g. to compare with records
QUOTE_CURRENCY_CODES = [code.strip().upper() for code in QUOTE_CURRENCIES.split(",")]

# Completeness check of each API response (transform.check_completeness), before
# anything is loaded: the API returns a rate for every calendar day and currency, so
# a response with fewer than this share of the expected (days x currencies) records
# fails the extract task instead of being loaded. Without it, a partial response would
# be merged as is, and the MERGE would delete the missing rows from the table.
# 0.9 lets through a few missing quotes (the dbt fill covers them; the whole history
# since 1999 is 99.6% complete), not a currency missing altogether (1 of 8 = 12.5%).
# A run can skip the check with the DAG param allow_incomplete.
MIN_COMPLETENESS = 0.9

# Scheduled runs reload the last LOOKBACK_DAYS days (up to the previous day), not only
# the previous day:
#  - a day whose run failed (all retries) is loaded by the next runs, without a manual
#    reload (catchup is off, so Airflow never re-creates a missed run);
#  - recent rates are provisional (the API already serves the current day's rate):
#    later revisions are picked up.
# The MERGE leaves unchanged rows untouched, so reloading them costs nothing extra
# and their metadata (_updated_at, _dag_run_id, ...) still points to the last change.
LOOKBACK_DAYS = 7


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

# --- dbt (dbt_projects/exchange_rates), run by the exchange_rates_dbt and
# exchange_rates_freshness DAGs from its own virtualenv (built in the Dockerfile)
AIRFLOW_HOME = Path(os.getenv("AIRFLOW_HOME", "/usr/local/airflow"))
DBT_PROJECT_DIR = AIRFLOW_HOME / "dbt_projects" / "exchange_rates"
DBT_EXECUTABLE = AIRFLOW_HOME / "dbt_venv" / "bin" / "dbt"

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
