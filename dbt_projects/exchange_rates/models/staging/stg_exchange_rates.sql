-- Clean, typed rates: one row per date, base and quote.
--
-- Materialized as a table rebuilt in full on each run: it always matches the raw
-- table, including rates the loader corrected or deleted in past intervals. The
-- data is small (dates x currencies), so a full rebuild costs about as much as an
-- incremental one would.

{{
    config(
        materialized='table',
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
