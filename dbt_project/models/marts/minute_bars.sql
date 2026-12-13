select
    symbol,
    bar_start,
    open,
    high,
    low,
    close,
    volume,
    previous_close,
    last_event_at
from {{ ref('stg_minute_bars') }}
where bar_start >= now() - interval '{{ var("lookback_days") }} days'
