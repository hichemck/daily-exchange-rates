-- Every calendar day has a rate for every expected quote currency (var
-- quote_currencies), whether published that day or carried forward: returns the
-- (date, currency) pairs missing from fct_daily_exchange_rates.
--
-- The expected currencies come from the project, not from the data: the test also
-- fails if a currency is missing from the raw data altogether, or if a date comes
-- before a currency's first rate. The dates checked are every day from the first
-- rate date of stg_exchange_rates to today, built independently of the mart, so a
-- date missing from the mart entirely (e.g. a weekend) is caught too.

with rate_dates as (

    select rate_date
    from unnest(generate_date_array(
        (select min(rate_date) from {{ ref('stg_exchange_rates') }}),
        current_date()
    )) as rate_date

),

expected_currencies as (

    select quote_currency
    from unnest([
        {%- for currency in var('quote_currencies') %}
        '{{ currency }}'{{ ',' if not loop.last }}
        {%- endfor %}
    ]) as quote_currency

),

fct as (

    select rate_date, quote_currency
    from {{ ref('fct_daily_exchange_rates') }}

)

select d.rate_date, c.quote_currency
from rate_dates as d
cross join expected_currencies as c
left join fct
    on fct.rate_date = d.rate_date
    and fct.quote_currency = c.quote_currency
where fct.rate_date is null
