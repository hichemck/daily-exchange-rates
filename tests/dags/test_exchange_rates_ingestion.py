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
from datetime import date, timedelta
from types import SimpleNamespace

import pytest
from airflow.dag_processing.dagbag import DagBag

from include.exchange_rates import config, transform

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


def test_merge_only_deletes_requested_currencies(dag, extracted, fake_bigquery):
    """The MERGE may only delete rows of the interval and of the requested currencies.

    Otherwise reloading an interval after removing a currency from
    config.QUOTE_CURRENCIES would delete that currency's history.
    """
    flatten = task_function(dag, "flatten")
    load = task_function(dag, "load")
    load(flatten(extracted["raw_path"]), INTERVAL, extracted)

    [client] = fake_bigquery.instances
    [(sql, job_config)] = client.queries
    params = {p.name: p for p in job_config.query_parameters}

    assert str(params["from_date"].value) == INTERVAL["from_date"]
    assert str(params["to_date"].value) == INTERVAL["to_date"]
    assert params["base"].value == "EUR"
    assert params["quotes"].array_type == "STRING"

    # Same spelling as the API's records, or the filter would never match
    returned = {(r["base"], r["quote"]) for r in extracted["records"]}
    assert {base for base, _ in returned} == {params["base"].value}
    assert {quote for _, quote in returned} == set(params["quotes"].values)

    delete_clause = sql.split("WHEN NOT MATCHED BY SOURCE", 1)[1].split("DELETE", 1)[0]
    for condition in (
        "t.date BETWEEN @from_date AND @to_date",
        "t.base = @base",
        "t.quote IN UNNEST(@quotes)",
    ):
        assert condition in delete_clause, f"DELETE not limited by {condition!r}"


@pytest.mark.parametrize(
    ("from_date", "to_date", "expected"),
    [
        # scheduled run: the last LOOKBACK_DAYS days, up to the previous day
        (None, None, ("2026-12-01", "2026-12-07")),
        # manual runs: exactly what was asked
        ("2026-11-03", None, ("2026-11-03", "2026-11-03")),
        ("1999-01-01", "2026-12-07", ("1999-01-01", "2026-12-07")),
    ],
)
def test_resolve_interval(from_date, to_date, expected):
    interval = transform.resolve_interval(
        from_date, to_date, run_after=date(2026, 12, 8), lookback_days=7
    )
    assert (interval["from_date"], interval["to_date"]) == expected


def test_scheduled_interval_uses_configured_lookback():
    interval = transform.resolve_interval(None, None, run_after=date(2026, 12, 8))
    days = date.fromisoformat(interval["to_date"]) - date.fromisoformat(interval["from_date"])
    assert days.days + 1 == config.LOOKBACK_DAYS
    assert interval["to_date"] == "2026-12-07"  # never the current, provisional day


@pytest.mark.parametrize(
    ("from_date", "to_date", "lookback_days"),
    [
        ("2026-12-07", "2026-12-01", 7),  # to_date before from_date
        (None, "2026-12-07", 7),  # to_date alone is ambiguous
        (None, None, 0),  # empty lookback
    ],
)
def test_resolve_interval_rejects_invalid_input(from_date, to_date, lookback_days):
    with pytest.raises(ValueError):
        transform.resolve_interval(
            from_date, to_date, run_after=date(2026, 12, 8), lookback_days=lookback_days
        )


def records_for(interval, quotes, skip=()):
    """One record per day of the interval and quote, except the (date, quote) in skip."""
    start = date.fromisoformat(interval["from_date"])
    days = (date.fromisoformat(interval["to_date"]) - start).days + 1
    return [
        {"date": day, "base": "EUR", "quote": quote, "rate": 1.0}
        for day in ((start + timedelta(days=i)).isoformat() for i in range(days))
        for quote in quotes
        if (day, quote) not in skip
    ]


WEEK = {"from_date": "2026-12-01", "to_date": "2026-12-07"}
QUOTES = config.QUOTE_CURRENCY_CODES


def test_complete_response_passes_the_check():
    assert "56 records" in transform.check_completeness(records_for(WEEK, QUOTES), WEEK)


def test_a_few_missing_quotes_pass_the_check():
    # one currency missing one day: filled by dbt, not worth failing the load
    records = records_for(WEEK, QUOTES, skip={("2026-12-03", "PLN")})
    transform.check_completeness(records, WEEK)


@pytest.mark.parametrize(
    "records",
    [
        pytest.param([], id="empty response"),
        pytest.param(records_for(WEEK, QUOTES[1:]), id="one currency missing"),
        pytest.param(
            records_for({"from_date": "2026-12-01", "to_date": "2026-12-05"}, QUOTES),
            id="last two days missing",
        ),
    ],
)
def test_empty_or_incomplete_response_fails_the_check(records):
    with pytest.raises(ValueError):
        transform.check_completeness(records, WEEK)


def test_extract_fails_on_incomplete_response_unless_allowed(dag, tmp_path, monkeypatch):
    """The extract task stops an incomplete response before it is loaded (and deleted)."""
    extract = task_function(dag, "extract")
    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path))
    incomplete = records_for(WEEK, QUOTES[1:])
    monkeypatch.setattr(extract.__globals__["api"], "fetch_json", lambda url: incomplete)

    with pytest.raises(ValueError, match="Incomplete API response"):
        extract(WEEK)

    # explicit override (DAG param allow_incomplete): extracted as is
    result = extract({**WEEK, "allow_incomplete": True})
    with open(result["raw_path"]) as f:
        assert len(json.load(f)) == len(incomplete)


def test_allow_incomplete_param_defaults_to_false(dag):
    assert dag.params["allow_incomplete"] is False
