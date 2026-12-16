{% macro yes_to_int(column) %}
    case when {{ column }} = 'Yes' then 1 else 0 end
{% endmacro %}
