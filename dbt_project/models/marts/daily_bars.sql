-- Finished trading days, plus the latest day for symbols whose official figures are
-- not out yet. That last row moves with every trade.
select
    symbol,
    day,
    open,
    high,
    low,
    close,
    volume,
    true as is_complete
from {{ ref('stg_daily_bars') }}

union all

select
    quotes.symbol,
    quotes.trading_date as day,
    quotes.day_open as open,
    quotes.day_high as high,
    quotes.day_low as low,
    quotes.latest_price as close,
    quotes.day_volume as volume,
    false as is_complete
from {{ ref('latest_quotes') }} as quotes
where not exists (
    select 1
    from {{ ref('stg_daily_bars') }} as official
    where official.symbol = quotes.symbol
      and official.day >= quotes.trading_date
)
