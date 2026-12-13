select
    symbol,
    day,
    open,
    high,
    low,
    close,
    volume
from {{ source('stocks', 'raw_daily_bars') }}
