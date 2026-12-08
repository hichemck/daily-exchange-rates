"""
Tests for the exchange_rates_freshness DAG (daily dbt source freshness check).

Parsing only: the check itself needs BigQuery. The freshness rule is checked in the
dbt project's manifest, which `dbt ls` (run by Cosmos when parsing exchange_rates_dbt)
also validates.

Run them with:  astro dev pytest tests/dags/test_exchange_rates_freshness.py
"""

import os

import pytest
from airflow.dag_processing.dagbag import DagBag

from include.exchange_rates import config

DAG_ID = "exchange_rates_freshness"
DAG_FILE = os.path.join(
    os.path.dirname(__file__), "..", "..", "dags", "exchange_rates_freshness.py"
)


@pytest.fixture(scope="module")
def dag():
    dag_bag = DagBag(dag_folder=DAG_FILE, include_examples=False)
    assert not dag_bag.import_errors, dag_bag.import_errors
    return dag_bag.dags[DAG_ID]


def test_runs_on_its_own_daily_schedule(dag):
    """Time-based, not triggered by loads: it must run when the loader doesn't."""
    assert dag.schedule == "0 6 * * *"


def test_runs_dbt_source_freshness_on_prod(dag):
    task = dag.get_task("dbt_source_freshness")
    command = task.bash_command
    assert command.startswith(f"{config.DBT_EXECUTABLE} source freshness")
    assert "--target prod" in command
    assert f"--project-dir {config.DBT_PROJECT_DIR}" in command


def test_service_account_key_passed_at_run_time_only(dag):
    """The key is an Airflow template, read when the task runs, never at parse time."""
    task = dag.get_task("dbt_source_freshness")
    assert task.env == {"BQ_SA_KEY_JSON": "{{ var.value.bq_loader_sacc_key }}"}
    assert task.append_env
