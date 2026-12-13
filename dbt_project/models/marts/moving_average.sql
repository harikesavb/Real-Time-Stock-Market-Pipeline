select
    symbol,
    bar_start as event_timestamp,
    close as actual_price,
    round(
        avg(close) over (
            partition by symbol
            order by bar_start
            range between interval '4 minutes' preceding and current row
        ),
        2
    ) as moving_average_5m,
    round(
        avg(close) over (
            partition by symbol
            order by bar_start
            range between interval '14 minutes' preceding and current row
        ),
        2
    ) as moving_average_15m,
    volume
from {{ ref('minute_bars') }}
