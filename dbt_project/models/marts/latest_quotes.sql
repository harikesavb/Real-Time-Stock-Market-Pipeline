-- Current state of each symbol. Comparisons are anchored to the symbol's own latest
-- event rather than the wall clock, so they stay meaningful after the close.
--
-- With hundreds of symbols a plain "distinct on" would read every bar in the table.
-- Stepping through the index instead costs a handful of lookups per symbol.
with recursive symbols as (
    (select symbol from {{ ref('stg_minute_bars') }} order by symbol limit 1)
    union all
    select (
        select bars.symbol
        from {{ ref('stg_minute_bars') }} as bars
        where bars.symbol > symbols.symbol
        order by bars.symbol
        limit 1
    )
    from symbols
    where symbols.symbol is not null
)

select
    symbols.symbol,
    latest.close as latest_price,
    latest.last_event_at as latest_timestamp,
    (latest.bar_start at time zone 'America/New_York')::date as trading_date,
    session_totals.previous_close,
    round(latest.close - session_totals.previous_close, 2) as day_change,
    round((latest.close / nullif(session_totals.previous_close, 0) - 1) * 100, 2) as day_percent_change,
    session_totals.day_open,
    session_totals.day_high,
    session_totals.day_low,
    session_totals.day_volume,
    baseline.bar_start as baseline_timestamp,
    baseline.close as baseline_price
from symbols

cross join lateral (
    select bars.bar_start, bars.close, bars.last_event_at
    from {{ ref('stg_minute_bars') }} as bars
    where bars.symbol = symbols.symbol
    order by bars.bar_start desc
    limit 1
) as latest

cross join lateral (
    select
        (array_agg(bars.open order by bars.bar_start))[1] as day_open,
        max(bars.high) as day_high,
        min(bars.low) as day_low,
        sum(bars.volume)::bigint as day_volume,
        (array_agg(bars.previous_close order by bars.bar_start desc)
            filter (where bars.previous_close is not null))[1] as previous_close
    from {{ ref('stg_minute_bars') }} as bars
    where bars.symbol = symbols.symbol
      -- Midnight in New York on the day of the latest bar.
      and bars.bar_start
          >= date_trunc('day', latest.bar_start at time zone 'America/New_York') at time zone 'America/New_York'
) as session_totals

-- The last bar at least an hour old. Symbols with less history have no baseline.
left join lateral (
    select bars.bar_start, bars.close
    from {{ ref('stg_minute_bars') }} as bars
    where bars.symbol = symbols.symbol
      and bars.bar_start <= latest.bar_start - interval '1 hour'
    order by bars.bar_start desc
    limit 1
) as baseline on true
