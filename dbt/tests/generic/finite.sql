{% test finite(model, column_name) %}
{# NaN and infinity pass not_null and accepted_range: every comparison with
   NaN is false (ODP-166). Every BioGuardia Gold double column carries this
   test; tests/unit/lakehouse/test_bioguardia_finite_doubles.py checks that,
   and dbt/tests/controls/finite_catches_nan_and_infinity.sql is its positive
   control. NULL passes. #}
select {{ column_name }} as value
from {{ model }}
where is_nan({{ column_name }}) or is_infinite({{ column_name }})
{% endtest %}
