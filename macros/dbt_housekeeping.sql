{% macro dbt_housekeeping() -%}
    '{{ invocation_id }}' as dbt_batch_id,
    timestamp'{{ run_started_at }}' as dbt_batch_ts
{%- endmacro %}
