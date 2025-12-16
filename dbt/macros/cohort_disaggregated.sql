{% macro create_pepfar_cohort_disaggregated(start_date, end_date, location=none) %}
    {#
    This macro creates the PEPFAR cohort disaggregated report.
    Replaces the legacy create_pepfar_cohort_disaggregated stored procedure.
    
    Parameters:
        start_date: Start date of the reporting period
        end_date: End date of the reporting period
        location: Optional location filter
    
    Returns a CTE that can be used in reporting models.
    #}
    
    pepfar_cohort_disaggregated as (
        select
            {{ get_age_group('hc.age') }} as age_group,
            hc.gender,
            hc.current_regimen as regimen,
            count(*) as tx_curr
        from (
            {{ create_hiv_cohort(start_date, end_date, location) }}
        ) hc
        where hc.state = 'On antiretrovirals'
        group by 
            {{ get_age_group('hc.age') }},
            hc.gender,
            hc.current_regimen
    )
{% endmacro %}

{% macro create_moh_cohort_disaggregated(start_date, end_date, location=none) %}
    {#
    This macro creates the MOH cohort disaggregated report.
    Replaces the legacy create_moh_cohort_disaggregated stored procedure.
    
    Parameters:
        start_date: Start date of the reporting period
        end_date: End date of the reporting period
        location: Optional location filter
    
    Returns a CTE that can be used in reporting models.
    #}
    
    moh_cohort_disaggregated as (
        select
            {{ get_age_group('hc.age') }} as age_group,
            hc.gender,
            {{ get_regimen_category('hc.current_regimen') }} as regimen_category,
            count(*) as tx_curr
        from (
            {{ create_hiv_cohort(start_date, end_date, location) }}
        ) hc
        where hc.state = 'On antiretrovirals'
        group by 
            {{ get_age_group('hc.age') }},
            hc.gender,
            {{ get_regimen_category('hc.current_regimen') }}
    )
{% endmacro %}

{% macro get_regimen_category(regimen_column) %}
    {#
    Returns the regimen category for MOH reporting.
    #}
    case
        when {{ regimen_column }} in ('0A', '0P') then 'First Line'
        when {{ regimen_column }} in ('1A', '1P') then 'First Line'
        when {{ regimen_column }} in ('2A', '2P') then 'First Line'
        when {{ regimen_column }} in ('3A', '3P') then 'First Line'
        when {{ regimen_column }} in ('4A', '4P') then 'First Line'
        when {{ regimen_column }} in ('5A', '5P') then 'First Line'
        when {{ regimen_column }} in ('6A', '6P') then 'First Line'
        when {{ regimen_column }} in ('7A', '7P') then 'Second Line'
        when {{ regimen_column }} in ('8A', '8P') then 'Second Line'
        when {{ regimen_column }} in ('9A', '9P') then 'Second Line'
        when {{ regimen_column }} in ('10A', '10P') then 'Second Line'
        when {{ regimen_column }} in ('11A', '11P') then 'Second Line'
        when {{ regimen_column }} in ('12A', '12P') then 'Third Line'
        when {{ regimen_column }} in ('13A', '13P') then 'First Line'
        when {{ regimen_column }} in ('14A', '14P') then 'First Line'
        when {{ regimen_column }} in ('15A', '15P') then 'Second Line'
        when {{ regimen_column }} in ('16A', '16P') then 'Second Line'
        when {{ regimen_column }} in ('17A', '17P') then 'Third Line'
        else 'Other'
    end
{% endmacro %}
