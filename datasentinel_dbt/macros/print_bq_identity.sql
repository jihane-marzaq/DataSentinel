{% macro print_bq_identity() %}
    {% set result = run_query("SELECT SESSION_USER() AS email") %}
    {% if execute %}
        {% do log("DBT_BIGQUERY_SESSION_USER=" ~ result.columns[0].values()[0], info=True) %}
    {% endif %}
{% endmacro %}
