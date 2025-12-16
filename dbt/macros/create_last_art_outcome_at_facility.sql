{% macro create_last_art_outcome_at_facility(end_date, location=none) %}
    {#
    This macro creates the last ART outcome at facility for patients.
    Replaces the legacy create_last_art_outcome_at_facility stored procedure.
    
    Parameters:
        end_date: End date for filtering program states
        location: Optional location filter
    
    Returns a CTE that can be used in reporting models.
    #}
    
    last_facility_outcome as (
        select
            ps.patient_id as pat,
            ps.state,
            ps.start_date,
            ps.location
        from {{ source('openmrs', 'omrs_program_state') }} ps
        inner join (
            select 
                patient_id,
                location,
                max(start_date) as max_start_date
            from {{ source('openmrs', 'omrs_program_state') }}
            where program = 'HIV Program'
            and start_date <= '{{ end_date }}'
            {% if location %}
            and location = '{{ location }}'
            {% endif %}
            group by patient_id, location
        ) latest on ps.patient_id = latest.patient_id 
            and ps.location = latest.location 
            and ps.start_date = latest.max_start_date
        where ps.program = 'HIV Program'
    )
{% endmacro %}

{% macro get_patient_art_status(patient_id, end_date) %}
    {#
    Returns the current ART status for a patient.
    Usage: {{ get_patient_art_status('patient_id', '2024-01-01') }}
    #}
    (
        select state
        from {{ source('openmrs', 'omrs_program_state') }}
        where patient_id = {{ patient_id }}
        and program = 'HIV Program'
        and start_date <= '{{ end_date }}'
        order by start_date desc
        limit 1
    )
{% endmacro %}
