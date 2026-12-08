"""Shared test setup, loaded by pytest before the test modules (and the DAGs they parse)."""

import os

# Cosmos caches the result of `dbt ls` in an Airflow Variable, i.e. in Airflow's
# metadata database, which `astro dev pytest` doesn't set up. Without the cache,
# parsing exchange_rates_dbt simply runs `dbt ls` each time, without the database.
os.environ.setdefault("AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS", "False")
