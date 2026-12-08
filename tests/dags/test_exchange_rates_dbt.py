"""
Tests for the exchange_rates_dbt DAG (dbt models run with Cosmos).

Parsing the DAG runs `dbt ls` on dbt_projects/exchange_rates, so these tests also
check that the dbt project and profiles.yml are valid. No BigQuery access needed.

Run them with:  astro dev pytest tests/dags/test_exchange_rates_dbt.py
"""

import os

import pytest
from airflow.dag_processing.dagbag import DagBag

from include.exchange_rates import assets

DAG_ID = "exchange_rates_dbt"
DAG_FILE = os.path.join(os.path.dirname(__file__), "..", "..", "dags", "exchange_rates_dbt.py")


@pytest.fixture(scope="module")
def dag():
    dag_bag = DagBag(dag_folder=DAG_FILE, include_examples=False)
    assert not dag_bag.import_errors, dag_bag.import_errors
    return dag_bag.dags[DAG_ID]


def test_triggered_by_raw_table_updates(dag):
    """The models are rebuilt whenever the loader updates the raw table."""
    assert list(dag.timetable.asset_condition.objects) == [assets.RAW_TABLE]


def test_staging_model_is_built_then_tested(dag):
    """Cosmos creates a run and a test task for stg_exchange_rates, run before test."""
    task_ids = set(dag.task_ids)
    run_id = "stg_exchange_rates.run"
    test_id = "stg_exchange_rates.test"
    assert {run_id, test_id} <= task_ids, sorted(task_ids)
    assert run_id in dag.get_task(test_id).upstream_task_ids


def test_service_account_key_passed_at_run_time_only(dag):
    """The key reaches dbt through a templated env var, never at parse time."""
    env = dag.get_task("stg_exchange_rates.run").env
    assert env["BQ_SA_KEY_JSON"] == "{{ var.value.bq_loader_sacc_key }}"


def test_multi_model_tests_run_after_all_their_models(dag):
    """Tests reading the mart and the staging model run in their own task, after both
    models are built, and not with the staging model's tests (before the mart is)."""
    multi_model_tests = [
        "assert_fct_daily_exchange_rates_all_currencies",
        "assert_fct_daily_exchange_rates_fill_consistent",
    ]
    for test_name in multi_model_tests:
        upstream = dag.get_task(f"{test_name}_test").upstream_task_ids
        assert {"stg_exchange_rates.test", "fct_daily_exchange_rates.test"} <= upstream
    for model_test in ("stg_exchange_rates.test", "fct_daily_exchange_rates.test"):
        excluded = dag.get_task(model_test).exclude  # space-separated selectors
        assert set(multi_model_tests) <= set(excluded.split()), excluded
