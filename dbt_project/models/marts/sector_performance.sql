select
    stocks.sector,
    count(*) as stocks,
    count(*) filter (where quotes.day_percent_change > 0) as advancing,
    count(*) filter (where quotes.day_percent_change < 0) as declining,
    round(avg(quotes.day_percent_change), 2) as average_percent_change
from {{ ref('latest_quotes') }} as quotes
inner join {{ ref('stock_universe') }} as stocks on stocks.symbol = quotes.symbol
group by stocks.sector
