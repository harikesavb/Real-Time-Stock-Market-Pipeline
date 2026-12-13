-- Compares each minute of a symbol's latest trading day with the hour before it. The
-- current minute is left out of its own average, because including it hides the spike
-- being looked for.
with latest_day as (
    select
        symbol,
        (trading_date::timestamp at time zone 'America/New_York') as starts_at
    from {{ ref('latest_quotes') }}
    where symbol not like '^%' -- indexes have no volume of their own
),

rolling_volume as (
    select
        bars.symbol,
        bars.bar_start as event_timestamp,
        bars.close as price,
        bars.volume,
        avg(bars.volume) over previous_hour as average_volume_last_hour,
        count(*) over previous_hour as bars_in_average
    from latest_day
    inner join {{ ref('stg_minute_bars') }} as bars
        on bars.symbol = latest_day.symbol
        and bars.bar_start >= latest_day.starts_at
    where bars.volume > 0
    window previous_hour as (
        partition by bars.symbol
        order by bars.bar_start
        range between interval '1 hour' preceding and interval '1 minute' preceding
    )
)

select
    symbol,
    event_timestamp,
    price,
    volume,
    round(average_volume_last_hour, 2) as average_volume_last_hour,
    round(volume / average_volume_last_hour, 2) as spike_ratio,
    volume > average_volume_last_hour * 2 as is_volume_spike
from rolling_volume
-- A handful of minutes is too little history to call anything unusual.
where bars_in_average >= 10
