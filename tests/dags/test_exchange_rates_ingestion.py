"""
Ingestion tests for the exchange_rates_to_bq DAG.

They run the DAG's real task functions (extract -> flatten -> load) for a fixed,
historical interval:
  - the Frankfurter API is called for real (needs internet access);
  - BigQuery is replaced by a fake client that records what would be sent to it,
    so no Google Cloud credentials are needed and no table is touched.

Run them with:  astro dev pytest tests/dags/test_exchange_rates_ingestion.py
"""

import json
import os
from collections import Counter
from types import SimpleNamespace

import pytest
from airflow.dag_processing.dagbag import DagBag

from include.exchange_rates import config

DAG_ID = "exchange_rates_to_bq"
DAG_FILE = os.path.join(
    os.path.dirname(__file__), "..", "..", "dags", "exchange_rates_to_bq.py"
)

# Two weeks of historical rates: stable data, several dates, a weekend in between
INTERVAL = {"from_date": "1999-01-04", "to_date": "1999-01-15"}

KEY_FIELDS = ("date", "base", "quote")
RECORD_FIELDS = ("date", "base", "quote", "rate")


@pytest.fixture(scope="module")
def dag():
    dag_bag = DagBag(dag_folder=DAG_FILE, include_examples=False)
    assert not dag_bag.import_errors, dag_bag.import_errors
    return dag_bag.dags[DAG_ID]


def task_function(dag, task_id):
    """The plain Python function behind a @task, callable without Airflow running."""
    return dag.get_task(task_id).python_callable


@pytest.fixture(scope="module")
def extracted(dag, tmp_path_factory):
    """Run the extract task once against the real API, writing into a temp folder."""
    extract = task_function(dag, "extract")
    with pytest.MonkeyPatch.context() as mp:
        # extract writes its file into config.DATA_DIR
        mp.setattr(config, "DATA_DIR", str(tmp_path_factory.mktemp("data")))
        result = extract(INTERVAL)

    with open(result["raw_path"]) as f:
        records = json.load(f)
    assert records, f"The API returned no records for {INTERVAL}"
    return {**result, "records": records}


class FakeJob:
    def __init__(self, **attributes):
        self.__dict__.update(attributes)

    def result(self, **kwargs):
        return self


class FakeBigQueryClient:
    """Records the calls the load task makes instead of sending them to BigQuery."""

    instances = []

    def __init__(self, project=None, credentials=None):
        self.loads = []  # (destination, job_config, uploaded file content)
        self.queries = []
        self.deleted = []
        FakeBigQueryClient.instances.append(self)

    def create_table(self, table, exists_ok=False, **kwargs):
        return table  # same schema as requested: no columns to add

    def update_table(self, table, fields, **kwargs):
        return table

    def load_table_from_file(self, file_obj, destination, job_config=None, **kwargs):
        content = file_obj.read().decode()
        self.loads.append((destination, job_config, content))
        return FakeJob(output_rows=len(content.splitlines()))

    def query(self, sql, job_config=None, **kwargs):
        self.queries.append((sql, job_config))
        stats = SimpleNamespace(inserted_row_count=0, updated_row_count=0, deleted_row_count=0)
        return FakeJob(dml_stats=stats)

    def delete_table(self, table, not_found_ok=False, **kwargs):
        self.deleted.append(table)


@pytest.fixture
def fake_bigquery(dag, monkeypatch):
    """Replace BigQuery, the credentials and the Airflow context used by the load task.

    The load task reads the Variable and the context (patched in the DAG module) and
    calls include/exchange_rates/bq.py, which uses google-cloud-bigquery (patched).
    """
    from google.cloud import bigquery
    from google.oauth2 import service_account

    load = task_function(dag, "load")
    FakeBigQueryClient.instances.clear()
    monkeypatch.setattr(bigquery, "Client", FakeBigQueryClient)
    monkeypatch.setattr(
        service_account.Credentials,
        "from_service_account_info",
        lambda info, scopes=None: object(),
    )
    monkeypatch.setitem(
        load.__globals__,
        "Variable",
        SimpleNamespace(get=lambda key, deserialize_json=False: {"type": "service_account"}),
    )
    monkeypatch.setitem(
        load.__globals__,
        "get_current_context",
        lambda: {"run_id": "test_run", "dag_run": SimpleNamespace(run_type="manual")},
    )
    return FakeBigQueryClient


def test_one_record_per_date_base_and_quote_from_api(extracted):
    """The API must not return two records for the same (date, base, quote).

    The load relies on it: the MERGE identifies a rate by that key.
    """
    records = extracted["records"]

    missing_fields = [r for r in records if not all(field in r for field in KEY_FIELDS)]
    assert not missing_fields, f"Records without {KEY_FIELDS}: {missing_fields[:5]}"

    keys = Counter(tuple(r[field] for field in KEY_FIELDS) for r in records)
    duplicates = {key: count for key, count in keys.items() if count > 1}
    assert not duplicates, f"Several records for the same {KEY_FIELDS}: {duplicates}"


def test_staging_table_gets_all_records_from_api_response(dag, extracted, fake_bigquery):
    """Every record of the API response, and nothing else, is loaded into staging."""
    flatten = task_function(dag, "flatten")
    load = task_function(dag, "load")

    flattened_path = flatten(extracted["raw_path"])
    load(flattened_path, INTERVAL, extracted)

    [client] = fake_bigquery.instances
    assert len(client.loads) == 1, "Expected exactly one load job (into staging)"
    destination, job_config, content = client.loads[0]

    # Loaded into this interval's staging table, replacing what was there
    table_ref = f"{config.PROJECT_ID}.{config.DATASET_ID}.{config.TABLE_ID}"
    assert destination == f"{table_ref}_staging_19990104_19990115"
    assert job_config.write_disposition == "WRITE_TRUNCATE"

    # Same records as the API response: same count, same values, no duplicates
    # added or lost (compared as multisets, order doesn't matter)
    staged = [json.loads(line) for line in content.splitlines()]
    assert len(staged) == len(extracted["records"])
    assert Counter(tuple(r[f] for f in RECORD_FIELDS) for r in staged) == Counter(
        tuple(r[f] for f in RECORD_FIELDS) for r in extracted["records"]
    )

    # The MERGE then reads from that staging table, which is cleaned up afterwards
    [(sql, _)] = client.queries
    assert f"`{destination}`" in sql
    assert client.deleted == [destination]
