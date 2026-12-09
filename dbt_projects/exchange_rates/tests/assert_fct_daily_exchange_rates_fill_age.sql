-- No rate is carried forward for more than var('max_fill_age_days') days on a
-- publication day: returns the filled rows older than that.
--
-- The forward fill keeps the mart complete when a currency misses a few days, but it
-- would also hide a currency that stopped being published: its last rate would be
-- repeated on every new date, and every other test would still pass. Since 1999 the
-- longest gap of any currency is 2 days, so a longer one means the data is wrong.
--
-- Only publication days (dates with at least one rate in stg_exchange_rates) are
-- checked: weekends and holidays are filled for every currency by design (a Thursday
-- rate is 4 days old on Easter Monday), and a feed that stopped altogether is caught
-- by the freshness check of the raw table instead.

with publication_days as (

    select distinct base_currency, rate_date
    from {{ ref('stg_exchange_rates') }}

)

select
    fct.rate_key,
    fct.rate_date,
    fct.quote_currency,
    fct.rate_source_date,
    fct.rate_age_days
from {{ ref('fct_daily_exchange_rates') }} as fct
inner join publication_days as p
    on p.base_currency = fct.base_currency
    and p.rate_date = fct.rate_date
where fct.rate_age_days > {{ var('max_fill_age_days') }}
