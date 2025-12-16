{% macro create_age_groups() %}
    {#
    This macro creates age group classifications for reporting.
    Replaces the legacy create_age_groups stored procedure.
    
    Returns a CTE that can be used in models to classify patients by age.
    #}
    
    age_groups as (
        select 1 as sort_order, '<1' as age_group, 0 as min_age, 0 as max_age
        union all select 2, '1-4', 1, 4
        union all select 3, '5-9', 5, 9
        union all select 4, '10-14', 10, 14
        union all select 5, '15-19', 15, 19
        union all select 6, '20-24', 20, 24
        union all select 7, '25-29', 25, 29
        union all select 8, '30-34', 30, 34
        union all select 9, '35-39', 35, 39
        union all select 10, '40-44', 40, 44
        union all select 11, '45-49', 45, 49
        union all select 12, '50-54', 50, 54
        union all select 13, '55-59', 55, 59
        union all select 14, '60-64', 60, 64
        union all select 15, '65-69', 65, 69
        union all select 16, '70-74', 70, 74
        union all select 17, '75-79', 75, 79
        union all select 18, '80-84', 80, 84
        union all select 19, '85-89', 85, 89
        union all select 20, '90+', 90, 999
    )
{% endmacro %}

{% macro get_age_group(age_column) %}
    {#
    Returns the age group for a given age.
    Usage: {{ get_age_group('patient_age') }}
    #}
    case
        when {{ age_column }} < 1 then '<1'
        when {{ age_column }} between 1 and 4 then '1-4'
        when {{ age_column }} between 5 and 9 then '5-9'
        when {{ age_column }} between 10 and 14 then '10-14'
        when {{ age_column }} between 15 and 19 then '15-19'
        when {{ age_column }} between 20 and 24 then '20-24'
        when {{ age_column }} between 25 and 29 then '25-29'
        when {{ age_column }} between 30 and 34 then '30-34'
        when {{ age_column }} between 35 and 39 then '35-39'
        when {{ age_column }} between 40 and 44 then '40-44'
        when {{ age_column }} between 45 and 49 then '45-49'
        when {{ age_column }} between 50 and 54 then '50-54'
        when {{ age_column }} between 55 and 59 then '55-59'
        when {{ age_column }} between 60 and 64 then '60-64'
        when {{ age_column }} between 65 and 69 then '65-69'
        when {{ age_column }} between 70 and 74 then '70-74'
        when {{ age_column }} between 75 and 79 then '75-79'
        when {{ age_column }} between 80 and 84 then '80-84'
        when {{ age_column }} between 85 and 89 then '85-89'
        else '90+'
    end
{% endmacro %}
