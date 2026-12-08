"""Helpers for the exchange_rates_to_bq DAG: API, transformations and BigQuery.

Kept free of Airflow (except assets.py) so they can be reused (e.g. by scripts) and
tested on their own.
The DAG file only defines the tasks, which read the Airflow context and call these.
"""
