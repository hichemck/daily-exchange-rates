-- No rate is carried forward for more than var('max_fill_age_days') days: returns the
-- filled rows older than that.
--
-- The forward fill keeps the mart complete when a currency misses a few days, but it
-- would also hide a currency that stopped being published: its last rate would be
-- repeated on every new date, and every other test would still pass. Since 1999 the
-- longest gap of any currency is 2 days, so a longer one means the data is wrong.

select
    rate_key,
    rate_date,
    quote_currency,
    rate_source_date,
    rate_age_days
from {{ ref('fct_daily_exchange_rates') }}
where rate_age_days > {{ var('max_fill_age_days') }}
