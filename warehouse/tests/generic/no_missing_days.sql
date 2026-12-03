{#
    Fails for every day between start_date and the newest date that has no row.
    With group_by, every group (e.g. every city) must have every day.

    Usage in a .yml file:
        data_tests:
          - no_missing_days:
              arguments:
                start_date: "2024-01-01"
                group_by: city_id      # optional

    Why: one missing partition (a failed load nobody reran) does not break any
    other test, but it silently leaves a hole in every chart and average.
#}
{% test no_missing_days(model, column_name, start_date, group_by=none) %}

with expected_days as (

    select day::date as expected_day
    from generate_series(
        '{{ start_date }}'::date,
        (select max({{ column_name }}) from {{ model }}),
        interval '1 day'
    ) as day

),

{% if group_by %}
expected as (

    select expected_days.expected_day, groups.{{ group_by }}
    from expected_days
    cross join (select distinct {{ group_by }} from {{ model }}) as groups

),
{% else %}
expected as (

    select expected_day from expected_days

),
{% endif %}

actual as (

    select distinct
        {{ column_name }} as actual_day
        {% if group_by %}, {{ group_by }}{% endif %}
    from {{ model }}

)

select expected.*
from expected
left join actual
    on actual.actual_day = expected.expected_day
    {% if group_by %}and actual.{{ group_by }} = expected.{{ group_by }}{% endif %}
where actual.actual_day is null

{% endtest %}
