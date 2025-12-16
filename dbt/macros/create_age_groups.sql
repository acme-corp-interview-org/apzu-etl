-- Macro to create age groups for cohort analysis
-- Replaces: jobs/pentaho/malawi/schema/procedure/create_age_groups.sql

{% macro create_age_groups() %}

WITH age_groups AS (
    SELECT '<1' as age_group, 0 as min_age, 0 as max_age, 1 as sort_order UNION ALL
    SELECT '1-4', 1, 4, 2 UNION ALL
    SELECT '5-9', 5, 9, 3 UNION ALL
    SELECT '10-14', 10, 14, 4 UNION ALL
    SELECT '15-19', 15, 19, 5 UNION ALL
    SELECT '20-24', 20, 24, 6 UNION ALL
    SELECT '25-29', 25, 29, 7 UNION ALL
    SELECT '30-34', 30, 34, 8 UNION ALL
    SELECT '35-39', 35, 39, 9 UNION ALL
    SELECT '40-44', 40, 44, 10 UNION ALL
    SELECT '45-49', 45, 49, 11 UNION ALL
    SELECT '50-54', 50, 54, 12 UNION ALL
    SELECT '55-59', 55, 59, 13 UNION ALL
    SELECT '60-64', 60, 64, 14 UNION ALL
    SELECT '65-69', 65, 69, 15 UNION ALL
    SELECT '70-74', 70, 74, 16 UNION ALL
    SELECT '75-79', 75, 79, 17 UNION ALL
    SELECT '80-84', 80, 84, 18 UNION ALL
    SELECT '85+', 85, 999, 19
)
SELECT * FROM age_groups

{% endmacro %}

-- Helper macro to get age group for a given age
{% macro get_age_group(age_column) %}
    CASE
        WHEN {{ age_column }} < 1 THEN '<1'
        WHEN {{ age_column }} BETWEEN 1 AND 4 THEN '1-4'
        WHEN {{ age_column }} BETWEEN 5 AND 9 THEN '5-9'
        WHEN {{ age_column }} BETWEEN 10 AND 14 THEN '10-14'
        WHEN {{ age_column }} BETWEEN 15 AND 19 THEN '15-19'
        WHEN {{ age_column }} BETWEEN 20 AND 24 THEN '20-24'
        WHEN {{ age_column }} BETWEEN 25 AND 29 THEN '25-29'
        WHEN {{ age_column }} BETWEEN 30 AND 34 THEN '30-34'
        WHEN {{ age_column }} BETWEEN 35 AND 39 THEN '35-39'
        WHEN {{ age_column }} BETWEEN 40 AND 44 THEN '40-44'
        WHEN {{ age_column }} BETWEEN 45 AND 49 THEN '45-49'
        WHEN {{ age_column }} BETWEEN 50 AND 54 THEN '50-54'
        WHEN {{ age_column }} BETWEEN 55 AND 59 THEN '55-59'
        WHEN {{ age_column }} BETWEEN 60 AND 64 THEN '60-64'
        WHEN {{ age_column }} BETWEEN 65 AND 69 THEN '65-69'
        WHEN {{ age_column }} BETWEEN 70 AND 74 THEN '70-74'
        WHEN {{ age_column }} BETWEEN 75 AND 79 THEN '75-79'
        WHEN {{ age_column }} BETWEEN 80 AND 84 THEN '80-84'
        WHEN {{ age_column }} >= 85 THEN '85+'
        ELSE 'Unknown'
    END
{% endmacro %}

-- Helper macro to calculate age from birthdate
{% macro calculate_age(birthdate_column, reference_date) %}
    FLOOR(DATEDIFF({{ reference_date }}, {{ birthdate_column }}) / 365.25)
{% endmacro %}
