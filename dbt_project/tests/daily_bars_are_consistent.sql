-- The high and low of a day must enclose its open and close.
select *
from {{ ref('daily_bars') }}
where low > least(open, close)
   or high < greatest(open, close)
