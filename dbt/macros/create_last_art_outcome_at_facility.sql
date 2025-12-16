-- Macro to create last ART outcome at facility
-- Replaces: jobs/pentaho/malawi/schema/procedure/create_last_art_outcome_at_facility.sql

{% macro create_last_art_outcome_at_facility(end_date, location) %}

WITH program_states AS (
    SELECT
        ps.patient_id,
        ps.state,
        ps.start_date,
        ps.end_date,
        pe.location,
        pe.program
    FROM {{ ref('stg_omrs_program_state') }} ps
    INNER JOIN {{ ref('stg_omrs_program_enrollment') }} pe 
        ON ps.patient_program_id = pe.patient_program_id
    WHERE pe.program = 'HIV Program'
      AND ps.start_date <= '{{ end_date }}'
      {% if location %}
      AND pe.location = '{{ location }}'
      {% endif %}
),

ranked_states AS (
    SELECT
        patient_id,
        state,
        start_date,
        end_date,
        location,
        ROW_NUMBER() OVER (
            PARTITION BY patient_id, location 
            ORDER BY start_date DESC, end_date DESC NULLS FIRST
        ) as rn
    FROM program_states
)

SELECT
    patient_id as pat,
    state,
    start_date,
    location
FROM ranked_states
WHERE rn = 1

{% endmacro %}
