{% macro create_hiv_cohort(start_date, end_date, location, birth_date_divider=365) %}
    {#
    This macro creates the HIV cohort for reporting.
    Replaces the legacy create_hiv_cohort stored procedure.
    
    Parameters:
        start_date: Start date of the reporting period
        end_date: End date of the reporting period
        location: Location filter
        birth_date_divider: Divider for age calculation (365 for years, 30 for months)
    
    Returns a CTE that can be used in reporting models.
    #}
    
    hiv_cohort as (
        select distinct
            mwp.patient_id,
            opi.identifier,
            ops.state,
            ops.start_date,
            mwp.gender,
            case 
                when ops.state = 'On antiretrovirals' 
                then floor(datediff('{{ end_date }}', mwp.birthdate) / {{ birth_date_divider }})
                else floor(datediff(ops.start_date, mwp.birthdate) / {{ birth_date_divider }})
            end as age,
            ops.location,
            patient_visit.last_appt_date,
            patient_visit.art_regimen as current_regimen,
            patient_visit.pregnant_or_lactating,
            patient_initial_visit.initial_pregnant_or_lactating,
            patient_initial_visit.initial_visit_date,
            patient_initial_visit.transfer_in_date,
            min_patient_visit.first_ipt_date,
            min_patient_visit.first_inh_300,
            min_patient_visit.first_inh_300_pills,
            min_patient_visit.first_rfp_150,
            min_patient_visit.first_rfp_150_pills,
            min_patient_visit.first_rfp_inh,
            min_patient_visit.first_rfp_inh_pills,
            last_ipt_visit.last_inh_300,
            last_ipt_visit.last_inh_300_pills,
            last_ipt_visit.last_rfp_150,
            last_ipt_visit.last_rfp_150_pills,
            last_ipt_visit.last_rfp_inh,
            last_ipt_visit.last_rfp_inh_pills,
            last_ipt_visit.last_ipt_date,
            before_start_date_ipt_visit.previous_inh_300,
            before_start_date_ipt_visit.previous_inh_300_pills,
            before_start_date_ipt_visit.previous_rfp_150,
            before_start_date_ipt_visit.previous_rfp_150_pills,
            before_start_date_ipt_visit.previous_rfp_inh,
            before_start_date_ipt_visit.previous_rfp_inh_pills,
            before_start_date_ipt_visit.previous_ipt_date,
            patient_visit.systolic_bp,
            patient_visit.diastolic_bp,
            patient_visit.followup_visit_date
        from {{ ref('mw_patient') }} mwp
        left join (
            select 
                map.patient_id, 
                map.visit_date as followup_visit_date, 
                map.next_appointment_date as last_appt_date, 
                map.art_regimen,
                map.pregnant_or_lactating,
                map.systolic_bp, 
                map.diastolic_bp
            from {{ ref('mw_art_followup') }} map
            inner join (
                select patient_id, max(visit_date) as visit_date
                from {{ ref('mw_art_followup') }} 
                where visit_date <= '{{ end_date }}'
                group by patient_id
            ) map1 on map.patient_id = map1.patient_id and map.visit_date = map1.visit_date
        ) patient_visit on patient_visit.patient_id = mwp.patient_id
        left join (
            select 
                map.patient_id, 
                map.visit_date as last_ipt_date, 
                map.inh_300 as last_inh_300,
                map.inh_300_pills as last_inh_300_pills,
                map.rfp_150 as last_rfp_150,
                map.rfp_150_pills as last_rfp_150_pills,
                map.rfp_inh as last_rfp_inh,
                map.rfp_inh_pills as last_rfp_inh_pills
            from {{ ref('mw_art_followup') }} map
            inner join (
                select patient_id, max(visit_date) as visit_date 
                from {{ ref('mw_art_followup') }} 
                where visit_date between '{{ start_date }}' and '{{ end_date }}'
                and ((inh_300 is not null or inh_300_pills is not null) 
                    or (rfp_150 is not null or rfp_150_pills is not null) 
                    or (rfp_inh is not null or rfp_inh_pills is not null))
                group by patient_id
            ) map1 on map.patient_id = map1.patient_id and map.visit_date = map1.visit_date
        ) last_ipt_visit on last_ipt_visit.patient_id = mwp.patient_id
        left join (
            select 
                map.patient_id, 
                map.visit_date as previous_ipt_date, 
                map.inh_300 as previous_inh_300,
                map.inh_300_pills as previous_inh_300_pills,
                map.rfp_150 as previous_rfp_150,
                map.rfp_150_pills as previous_rfp_150_pills,
                map.rfp_inh as previous_rfp_inh,
                map.rfp_inh_pills as previous_rfp_inh_pills
            from {{ ref('mw_art_followup') }} map
            inner join (
                select patient_id, max(visit_date) as visit_date 
                from {{ ref('mw_art_followup') }} 
                where visit_date < '{{ start_date }}'
                and ((inh_300 is not null or inh_300_pills is not null) 
                    or (rfp_150 is not null or rfp_150_pills is not null) 
                    or (rfp_inh is not null or rfp_inh_pills is not null))
                group by patient_id
            ) map1 on map.patient_id = map1.patient_id and map.visit_date = map1.visit_date
        ) before_start_date_ipt_visit on before_start_date_ipt_visit.patient_id = mwp.patient_id
        left join (
            select 
                map.patient_id, 
                map.visit_date as first_ipt_date, 
                map.inh_300 as first_inh_300,
                map.inh_300_pills as first_inh_300_pills,
                map.rfp_150 as first_rfp_150,
                map.rfp_150_pills as first_rfp_150_pills,
                map.rfp_inh as first_rfp_inh,
                map.rfp_inh_pills as first_rfp_inh_pills
            from {{ ref('mw_art_followup') }} map
            inner join (
                select patient_id, min(visit_date) as visit_date 
                from {{ ref('mw_art_followup') }} 
                where visit_date between '{{ start_date }}' and '{{ end_date }}'
                and ((inh_300 is not null or inh_300_pills is not null) 
                    or (rfp_150 is not null or rfp_150_pills is not null) 
                    or (rfp_inh is not null or rfp_inh_pills is not null))
                group by patient_id
            ) map1 on map.patient_id = map1.patient_id and map.visit_date = map1.visit_date
        ) min_patient_visit on min_patient_visit.patient_id = mwp.patient_id
        left join (
            select 
                mar.patient_id, 
                mar.visit_date as initial_visit_date,
                mar.pregnant_or_lactating as initial_pregnant_or_lactating, 
                mar.transfer_in_date
            from {{ ref('mw_art_initial') }} mar
            inner join (
                select patient_id, max(visit_date) as visit_date 
                from {{ ref('mw_art_initial') }} 
                where visit_date <= '{{ end_date }}'
                group by patient_id
            ) mar1 on mar.patient_id = mar1.patient_id and mar.visit_date = mar1.visit_date
        ) patient_initial_visit on patient_initial_visit.patient_id = mwp.patient_id
        inner join {{ source('openmrs', 'omrs_patient_identifier') }} opi 
            on mwp.patient_id = opi.patient_id
        inner join {{ ref('last_facility_outcome') }} ops 
            on opi.patient_id = ops.patient_id and opi.location = ops.location
        where opi.type = 'ARV Number'
        {% if location %}
        and ops.location = '{{ location }}'
        {% endif %}
    )
{% endmacro %}
