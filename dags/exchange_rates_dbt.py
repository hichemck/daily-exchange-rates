"""
Build the dbt models on top of the raw exchange rates table, with Astronomer Cosmos.

Triggered by data, not by time: it runs whenever exchange_rates_to_bq successfully
loads new raw data (Asset assets.RAW_TABLE). Several loads in a row (e.g. a
backfill) are batched into one run.

Cosmos turns every dbt model into Airflow tasks: one task group per model, running
`dbt run` then `dbt test` for it, so a failing test stops the models built on top
of it and shows exactly which model / test failed.
Tests reading several models run in their own task, after all of those models.

dbt project: dbt_projects/exchange_rates (models, tests, profiles.yml), a standalone
project that can also be run locally (see README.md, "Running dbt locally"); Airflow uses its "prod"
target.
dbt runs from its own virtualenv (dbt_venv, built in the Dockerfile) to keep its
dependencies apart from Airflow's.

Authentication reuses the loader's service account key: the Airflow Variable
"bq_loader_sacc_key" is passed to dbt as the environment variable BQ_SA_KEY_JSON,
which profiles.yml reads. The Variable is masked in the UI and logs thanks to
AIRFLOW__CORE__SENSITIVE_VAR_CONN_NAMES (set in the Dockerfile).
"""

import os
from pathlib import Path

import pendulum
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from include.exchange_rates import assets, config

AIRFLOW_HOME = Path(os.getenv("AIRFLOW_HOME", "/usr/local/airflow"))
DBT_PROJECT_DIR = AIRFLOW_HOME / "dbt_projects" / "exchange_rates"
DBT_EXECUTABLE = AIRFLOW_HOME / "dbt_venv" / "bin" / "dbt"

exchange_rates_dbt = DbtDag(
    dag_id="exchange_rates_dbt",
    project_config=ProjectConfig(
        DBT_PROJECT_DIR,
        env_vars={
            # Airflow template: rendered when a task runs, so the key is only read
            # then. (When the DAG is parsed, dbt ls sees the raw template text, which
            # profiles.yml treats as "no key": parsing doesn't need it.)
            "BQ_SA_KEY_JSON": f"{{{{ var.value.{config.SA_KEY_VARIABLE} }}}}",
        },
        # no dbt packages: skip `dbt deps`
        install_dbt_deps=False,
    ),
    profile_config=ProfileConfig(
        profile_name="exchange_rates",
        target_name="prod",
        profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.yml",
    ),
    execution_config=ExecutionConfig(dbt_executable_path=str(DBT_EXECUTABLE)),
    render_config=RenderConfig(
        # list the models with `dbt ls` (Cosmos caches the result between parses)
        load_method=LoadMode.DBT_LS,
        # test each model right after building it
        test_behavior=TestBehavior.AFTER_EACH,
        # A test reading several models (e.g. a mart and its staging model) runs in
        # its own task, after all of them are built. Otherwise it would run with the
        # tests of each of its models (`dbt test --select <model>` includes every test
        # touching the model), i.e. also right after the first one, before the others
        # are built or rebuilt.
        should_detach_multiple_parents_tests=True,
    ),
    operator_args={
        # keep the worker's environment too (PATH, BQ_PROJECT_ID, ...)
        "append_env": True,
    },
    schedule=[assets.RAW_TABLE],
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=config.DAG_RUN_TIMEOUT,
    default_args={
        "retries": config.TASK_RETRIES,
        "retry_delay": config.TASK_RETRY_DELAY,
        "retry_exponential_backoff": config.TASK_RETRY_BACKOFF,
        "max_retry_delay": config.TASK_MAX_RETRY_DELAY,
        "execution_timeout": config.LOAD_TASK_TIMEOUT,
    },
    tags=["exchange_rates", "bigquery", "dbt"],
    doc_md=__doc__,
)
