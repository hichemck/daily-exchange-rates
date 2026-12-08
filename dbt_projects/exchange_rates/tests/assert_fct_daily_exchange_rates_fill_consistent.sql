-- Published rows are passed through unchanged and filled rows point to an earlier
-- published rate: returns the rows of fct_daily_exchange_rates breaking either rule.

select fct.*
from {{ ref('fct_daily_exchange_rates') }} as fct
left join {{ ref('stg_exchange_rates') }} as src
    on src.rate_date = fct.rate_source_date
    and src.base_currency = fct.base_currency
    and src.quote_currency = fct.quote_currency
where
    -- the rate must be the one published on rate_source_date
    src.rate is null
    or src.rate != fct.rate
    -- published: same date, age 0; filled: an earlier date
    or (not fct.is_filled and (fct.rate_source_date != fct.rate_date or fct.rate_age_days != 0))
    or (fct.is_filled and fct.rate_source_date >= fct.rate_date)
