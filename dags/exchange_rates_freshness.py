"""
Check every day that the raw exchange rates are up to date (dbt source freshness).

The other two DAGs can't catch stale data by themselves: if the loader doesn't run
(paused DAG) or fails, nothing new is loaded and exchange_rates_dbt, triggered by
successful loads only, doesn't run either. This DAG runs on its own schedule, after
the daily load should have finished, and fails when the latest rate date of the raw
table is too old.

The rule lives in the dbt project (models/staging/_sources.yml, source
exchange_rates_raw: loaded_at_field and freshness): warn after 2 days, fail after 3,
i.e. when two daily loads in a row brought no new date. The same check runs locally
with `dbt source freshness` (see README.md).

Authentication: the same service account key as the other DAGs (Airflow Variable
"bq_loader_sacc_key", passed to dbt as BQ_SA_KEY_JSON, masked in the logs).
"""

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from include.exchange_rates import config

# dbt writes its artifacts and logs next to the project by default: send them to a
# temporary folder instead (the project folder is part of the deployed image)
DBT_OUTPUT_DIR = "/tmp/dbt_freshness"


@dag(
    # 06:00 UTC: the daily load (00:00 UTC) and its retries have had time to finish
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,  # a transient BigQuery error shouldn't raise a false alarm
        "retry_delay": config.TASK_RETRY_DELAY,
        "execution_timeout": config.EXTRACT_TASK_TIMEOUT,
    },
    tags=["exchange_rates", "bigquery", "dbt", "monitoring"],
    doc_md=__doc__,
)
def exchange_rates_freshness():
    BashOperator(
        task_id="dbt_source_freshness",
        bash_command=(
            f"{config.DBT_EXECUTABLE} source freshness"
            f" --project-dir {config.DBT_PROJECT_DIR}"
            f" --profiles-dir {config.DBT_PROJECT_DIR}"
            " --target prod"
            f" --target-path {DBT_OUTPUT_DIR}/target"
            f" --log-path {DBT_OUTPUT_DIR}/logs"
        ),
        env={"BQ_SA_KEY_JSON": f"{{{{ var.value.{config.SA_KEY_VARIABLE} }}}}"},
        append_env=True,  # keep PATH, BQ_PROJECT_ID, ... from the worker
    )


exchange_rates_freshness()
