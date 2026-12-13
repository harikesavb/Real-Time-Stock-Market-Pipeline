-- The high and low of a bar must enclose its open and close.
select *
from {{ ref('minute_bars') }}
where low > least(open, close)
   or high < greatest(open, close)
