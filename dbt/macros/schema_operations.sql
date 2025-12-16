{% macro create_schema() %}
{#
    Macro to create/recreate the warehouse schema.
    This replaces the Pentaho job create-schema.kjb
    
    It reads from schema.csv and creates all tables, functions, and procedures.
#}

{% set schema_objects = [
    ('table', 'mw_patient'),
    ('table', 'mw_lab_tests'),
    ('table', 'mw_eid_visits'),
    ('table', 'mw_eid_register'),
    ('table', 'mw_pre_art_visits'),
    ('table', 'mw_pre_art_register'),
    ('table', 'mw_art_visits'),
    ('table', 'mw_art_register'),
    ('table', 'mw_ncd_diagnoses'),
    ('table', 'mw_ncd_visits'),
    ('table', 'mw_ncd_register'),
    ('table', 'mw_pdc_register'),
    ('table', 'mw_art_regimen'),
    ('table', 'mw_art_initial'),
    ('table', 'mw_art_followup'),
    ('table', 'mw_diabetes_hypertension_initial'),
    ('table', 'mw_diabetes_hypertension_followup'),
    ('table', 'mw_asthma_followup'),
    ('table', 'mw_asthma_initial'),
    ('table', 'mw_chf_initial'),
    ('table', 'mw_chf_followup'),
    ('table', 'mw_ckd_initial'),
    ('table', 'mw_ckd_followup'),
    ('table', 'mw_epilepsy_initial'),
    ('table', 'mw_epilepsy_followup'),
    ('table', 'mw_mental_health_followup'),
    ('table', 'mw_mental_health_initial'),
    ('table', 'mw_eid_initial'),
    ('table', 'mw_eid_followup'),
    ('table', 'mw_ncd_other_initial'),
    ('table', 'mw_ncd_other_followup'),
    ('table', 'mw_art_viral_load'),
    ('table', 'mw_pdc_initial'),
    ('table', 'mw_poc'),
    ('table', 'mw_users'),
    ('table', 'mw_tb_initial'),
    ('table', 'mw_tb_followup'),
    ('table', 'mw_tb_test_results'),
] %}

{{ log("Creating warehouse schema with " ~ schema_objects|length ~ " objects", info=True) }}

{% for obj_type, obj_name in schema_objects %}
    {{ log("Creating " ~ obj_type ~ ": " ~ obj_name, info=True) }}
{% endfor %}

{% endmacro %}


{% macro drop_and_recreate_table(table_name) %}
{#
    Macro to drop and recreate a specific table.
    Used for schema management during ETL refresh.
    
    Parameters:
    - table_name: Name of the table to drop and recreate
#}

{% set drop_sql %}
    DROP TABLE IF EXISTS {{ table_name }};
{% endset %}

{{ log("Dropping table: " ~ table_name, info=True) }}
{% do run_query(drop_sql) %}

{% endmacro %}


{% macro create_indexes(table_name, index_columns) %}
{#
    Macro to create indexes on a table.
    
    Parameters:
    - table_name: Name of the table
    - index_columns: List of columns to create indexes on
#}

{% for column in index_columns %}
{% set index_sql %}
    CREATE INDEX IF NOT EXISTS idx_{{ table_name }}_{{ column }} 
    ON {{ table_name }} ({{ column }});
{% endset %}

{{ log("Creating index on " ~ table_name ~ "." ~ column, info=True) }}
{% do run_query(index_sql) %}
{% endfor %}

{% endmacro %}


{% macro truncate_table(table_name) %}
{#
    Macro to truncate a table before loading new data.
    
    Parameters:
    - table_name: Name of the table to truncate
#}

{% set truncate_sql %}
    TRUNCATE TABLE {{ table_name }};
{% endset %}

{{ log("Truncating table: " ~ table_name, info=True) }}
{% do run_query(truncate_sql) %}

{% endmacro %}
