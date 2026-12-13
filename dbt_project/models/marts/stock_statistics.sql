-- Long-term figures per symbol. Reference closes are stored instead of percentages, so
-- a live price can be compared with them at any moment. A close is null when the
-- symbol was not listed yet.
with latest as (
    select symbol, max(day) as last_day
    from {{ ref('stg_daily_bars') }}
    group by symbol
)

select
    bars.symbol,
    latest.last_day,
    max(bars.high) filter (where bars.day > latest.last_day - interval '1 year') as year_high,
    min(bars.low) filter (where bars.day > latest.last_day - interval '1 year') as year_low,
    (avg(bars.volume) filter (where bars.day > latest.last_day - interval '3 months'))::bigint as average_volume,
    (array_agg(bars.close order by bars.day desc)
        filter (where bars.day <= latest.last_day - interval '1 month'))[1] as month_ago_close,
    (array_agg(bars.close order by bars.day desc)
        filter (where bars.day < date_trunc('year', latest.last_day)))[1] as year_start_close,
    (array_agg(bars.close order by bars.day desc)
        filter (where bars.day <= latest.last_day - interval '1 year'))[1] as year_ago_close
from {{ ref('stg_daily_bars') }} as bars
inner join latest on latest.symbol = bars.symbol
where bars.day > latest.last_day - interval '13 months'
group by bars.symbol, latest.last_day
