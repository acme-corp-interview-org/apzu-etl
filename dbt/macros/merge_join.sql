{% macro merge_join(base_table, join_tables, join_keys, join_type='LEFT OUTER') %}
{#
    Macro to implement the Merge Join Pattern from Pentaho transformations.
    
    This pattern is used extensively in the legacy ETL to denormalize the
    OpenMRS EAV (Entity-Attribute-Value) model into wide warehouse tables.
    
    Parameters:
    - base_table: The base table/CTE to join from
    - join_tables: List of tables/CTEs to join
    - join_keys: List of column names to join on
    - join_type: Type of join (default: LEFT OUTER)
    
    Example usage:
    {{ merge_join('encounters', ['obs_height', 'obs_weight'], ['patient_id', 'visit_date']) }}
#}

{% for table in join_tables %}
{{ join_type }} JOIN {{ table }}
    ON {% for key in join_keys %}
        {{ base_table }}.{{ key }} = {{ table }}.{{ key }}
        {% if not loop.last %} AND {% endif %}
    {% endfor %}
{% endfor %}

{% endmacro %}


{% macro pivot_observations(encounter_cte, obs_cte, concepts, join_keys=['patient_id', 'visit_date', 'location']) %}
{#
    Macro to pivot observations from EAV format to wide format.
    
    This replaces the multiple TableInput + MergeJoin pattern in Pentaho
    transformations where each observation concept is extracted separately
    and then merged together.
    
    Parameters:
    - encounter_cte: Name of the CTE containing base encounters
    - obs_cte: Name of the CTE containing observations
    - concepts: Dictionary mapping concept names to output column names
    - join_keys: List of column names to group by
    
    Example usage:
    {{ pivot_observations('encounters', 'observations', 
        {'Height (cm)': 'height', 'Weight (kg)': 'weight'}) }}
#}

select
    {% for key in join_keys %}
    e.{{ key }},
    {% endfor %}
    {% for concept, column in concepts.items() %}
    max(case when o.concept = '{{ concept }}' then 
        coalesce(o.value_numeric, o.value_coded, o.value_text, cast(o.value_datetime as char))
    end) as {{ column }}{% if not loop.last %},{% endif %}
    {% endfor %}
from {{ encounter_cte }} e
left join {{ obs_cte }} o on 
    {% for key in join_keys %}
    e.{{ key }} = o.{{ key }}{% if not loop.last %} and {% endif %}
    {% endfor %}
group by 
    {% for key in join_keys %}
    e.{{ key }}{% if not loop.last %},{% endif %}
    {% endfor %}

{% endmacro %}


{% macro apply_key_prefix(column, prefix=var('key_prefix')) %}
{#
    Macro to apply geographic key prefix to primary keys.
    
    This preserves the legacy pattern where:
    - Upper Neno: key_prefix = 10
    - Lower Neno: key_prefix = 20
    
    The prefix is multiplied by 1,000,000 and added to the original key
    to prevent primary key collisions when consolidating data.
    
    Parameters:
    - column: The column to apply the prefix to
    - prefix: The key prefix (default: from var('key_prefix'))
    
    Example usage:
    {{ apply_key_prefix('patient_id') }}
#}

{{ prefix }} * 1000000 + {{ column }}

{% endmacro %}


{% macro get_age_group(birthdate, reference_date, divider=365) %}
{#
    Macro to calculate age group for reporting.
    
    This replaces the age calculation logic in stored procedures
    like create_age_groups and create_hiv_cohort.
    
    Parameters:
    - birthdate: The patient's birthdate column
    - reference_date: The reference date for age calculation
    - divider: Days per year (default: 365)
    
    Example usage:
    {{ get_age_group('birthdate', '_endDate') }}
#}

case
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) < 1 then '<1 year'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 1 and 4 then '1-4 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 5 and 9 then '5-9 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 10 and 14 then '10-14 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 15 and 19 then '15-19 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 20 and 24 then '20-24 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 25 and 29 then '25-29 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 30 and 34 then '30-34 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 35 and 39 then '35-39 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 40 and 44 then '40-44 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 45 and 49 then '45-49 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 50 and 54 then '50-54 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 55 and 59 then '55-59 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 60 and 64 then '60-64 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 65 and 69 then '65-69 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 70 and 74 then '70-74 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 75 and 79 then '75-79 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 80 and 84 then '80-84 years'
    when floor(datediff({{ reference_date }}, {{ birthdate }}) / {{ divider }}) between 85 and 89 then '85-89 years'
    else '90 plus years'
end

{% endmacro %}
