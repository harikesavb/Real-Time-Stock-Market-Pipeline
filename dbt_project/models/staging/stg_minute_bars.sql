select
    symbol,
    bar_start,
    open,
    high,
    low,
    close,
    volume,
    previous_close,
    is_official,
    last_event_at
from {{ source('stocks', 'raw_minute_bars') }}
