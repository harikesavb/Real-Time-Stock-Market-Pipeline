{% test positive_value(model, column_name) %}
select *
from {{ model }}
where {{ column_name }} is null
   or {{ column_name }} <= 0
{% endtest %}

{% test non_negative_value(model, column_name) %}
select *
from {{ model }}
where {{ column_name }} is null
   or {{ column_name }} < 0
{% endtest %}

{% test valid_ticker(model, column_name) %}
select *
from {{ model }}
where {{ column_name }} !~ '^[A-Z0-9^][A-Z0-9.=^-]{0,9}$'
{% endtest %}
