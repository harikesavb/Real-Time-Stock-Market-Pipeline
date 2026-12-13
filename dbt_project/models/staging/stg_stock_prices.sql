-- The consumer already validates and normalizes every trade, so columns pass through
-- untouched and filters on this view can use the indexes of the raw table.
select
    id,
    symbol,
    price,
    volume,
    event_timestamp,
    ingested_at,
    previous_close
from {{ source('stocks', 'raw_stock_prices') }}
