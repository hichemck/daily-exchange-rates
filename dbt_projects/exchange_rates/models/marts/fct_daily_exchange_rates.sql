-- Analytics ready daily rates: every quote currency on every calendar day.
--
-- A date can have no published rate for a currency: on weekends and holidays nothing
-- is published, and the raw data can miss a quote on a date where the others were
-- published. Such a gap is filled with the currency's last available rate (from the
-- latest earlier date that has one), and flagged with is_filled / rate_source_date,
-- so the published rates stay distinguishable from the carried-forward ones.
--
-- Grid: the dates are every calendar day from the base's first rate date to today
-- (or its last rate date, if later), the currencies are every quote currency seen
-- for the base. A currency has no row before its first published rate (nothing to
-- carry forward yet). Today's rate is filled until it is published and loaded.
--
-- Materialized as a table rebuilt in full on each run: a late or corrected rate in
-- the staging model can change the filled values of every later date, which an
-- incremental model would have to track. The table is small (dates x currencies).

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

with rates as (

    select rate_date, base_currency, quote_currency, rate
    from {{ ref('stg_exchange_rates') }}

),

-- every calendar day, weekends and holidays included, from the base's first rate
-- date to today (current_date() is UTC). greatest() keeps a rate dated after today.
rate_dates as (

    select base_currency, rate_date
    from (
        select base_currency, min(rate_date) as first_date, max(rate_date) as last_date
        from rates
        group by base_currency
    ),
    unnest(generate_date_array(first_date, greatest(last_date, current_date()))) as rate_date

),

quote_currencies as (

    select distinct base_currency, quote_currency
    from rates

),

-- every (date, currency) pair, with the published rate when there is one
grid as (

    select
        d.rate_date,
        d.base_currency,
        c.quote_currency,
        r.rate as published_rate,
        if(r.rate is null, null, d.rate_date) as published_date
    from rate_dates as d
    inner join quote_currencies as c
        on c.base_currency = d.base_currency
    left join rates as r
        on r.base_currency = d.base_currency
        and r.quote_currency = c.quote_currency
        and r.rate_date = d.rate_date

),

-- carry the last published rate (and its date) forward over the gaps
filled as (

    select
        rate_date,
        base_currency,
        quote_currency,
        last_value(published_rate ignore nulls) over currency_history as rate,
        last_value(published_date ignore nulls) over currency_history as rate_source_date,
        published_rate is null as is_filled
    from grid
    window currency_history as (
        partition by base_currency, quote_currency
        order by rate_date
        rows between unbounded preceding and current row
    )

)

select
    concat(cast(rate_date as string), '_', base_currency, '_', quote_currency) as rate_key,
    rate_date,
    base_currency,
    quote_currency,
    rate,
    is_filled,
    -- date the rate was published (= rate_date unless filled)
    rate_source_date,
    -- age of the rate in days (0 unless filled), e.g. to ignore stale fills
    date_diff(rate_date, rate_source_date, day) as rate_age_days

from filled
-- before a currency's first published rate there is nothing to carry forward
where rate is not null
