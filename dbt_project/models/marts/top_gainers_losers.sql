with changes as (
    select
        symbol,
        latest_timestamp,
        previous_close,
        latest_price,
        day_change as price_change,
        day_percent_change as percent_change
    from {{ ref('latest_quotes') }}
    where day_percent_change <> 0
      and symbol not like '^%' -- indexes are not stocks
),

ranked as (
    select
        *,
        case when percent_change > 0 then 'gainer' else 'loser' end as direction,
        row_number() over (
            partition by percent_change > 0
            order by abs(percent_change) desc, symbol asc
        ) as rank
    from changes
)

select
    symbol,
    latest_timestamp,
    previous_close,
    latest_price,
    price_change,
    percent_change,
    direction,
    rank
from ranked
where rank <= 10
