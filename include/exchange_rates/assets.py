"""Airflow Assets shared by the DAGs (the only module here that imports Airflow).

RAW_TABLE is updated by exchange_rates_to_bq (load task) and schedules
exchange_rates_dbt: the dbt models are rebuilt whenever new raw data is loaded.
"""

from airflow.sdk import Asset

from include.exchange_rates import config

RAW_TABLE = Asset(
    name="exchange_rates_raw",
    uri=f"bigquery://{config.PROJECT_ID}/{config.DATASET_ID}/{config.TABLE_ID}",
)
