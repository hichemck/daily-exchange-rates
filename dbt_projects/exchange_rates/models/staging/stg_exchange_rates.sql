-- Clean, typed rates: one row per date, base and quote.
--
-- Incremental: each run reads only the raw rows inserted or updated since the last
-- run (raw _updated_at, set by the loader's MERGE whenever a key is inserted or its
-- rate changes) and merges them on rate_key: new keys are inserted, changed rates
-- overwrite the existing row.
--
-- The filter looks back a few hours before the latest updated_at already loaded
-- (var stg_exchange_rates_lookback_hours), in case a load committed after the last
-- dbt run with an earlier _updated_at (the MERGE's start time). Re-reading rows is
-- harmless: the merge on rate_key is idempotent.
--
-- Not picked up incrementally (run with --full-refresh to resync):
--  - keys deleted from the raw table (the loader deletes keys of an interval that
--    the API no longer returns)
--  - raw rows loaded before the metadata columns existed (_updated_at is null) and
--    not rewritten since: they are only read by the first / full-refresh build

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='rate_key',
        on_schema_change='append_new_columns',
        partition_by={
            'field': 'rate_date',
            'data_type': 'date',
            'granularity': 'month'
        },
        cluster_by=['quote_currency']
    )
}}

with source as (

    select * from {{ source('exchange_rates_raw', 'daily_exchange_rates_raw') }}

    {% if is_incremental() %}
    where _updated_at > (
        select timestamp_sub(
            coalesce(max(updated_at), timestamp('1970-01-01')),
            interval {{ var('stg_exchange_rates_lookback_hours', 3) }} hour
        )
        from {{ this }}
    )
    {% endif %}

)

select
    -- natural key as a single column, to test and join on it easily
    concat(cast(date as string), '_', upper(base), '_', upper(quote)) as rate_key,
    date as rate_date,
    upper(base) as base_currency,
    upper(quote) as quote_currency,
    rate,

    -- load metadata, to trace a rate back to the Airflow run that wrote it
    _inserted_at as inserted_at,
    _updated_at as updated_at,
    _dag_run_id as dag_run_id

from source
