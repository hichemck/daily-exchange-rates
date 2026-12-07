-- An exchange rate is always strictly positive: any row returned fails the test.
select *
from {{ ref('stg_exchange_rates') }}
where rate <= 0
