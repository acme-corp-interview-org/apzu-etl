-- models/mw_tb_post_lung_disease.sql
SELECT
    e.patient_id,
    e.encounter_date AS visit_date,
    e.location,
    week.number_of_weeks,
    sv.second_visit_date
FROM omrs_encounter e
LEFT JOIN (
    SELECT e2.patient_id, e2.encounter_date AS visit_date, e2.location,
           o.value_numeric AS number_of_weeks
    FROM omrs_encounter e2
    INNER JOIN omrs_obs o ON e2.encounter_id = o.encounter_id
    WHERE o.concept = 'Number of weeks on treatment'
    GROUP BY e2.patient_id, e2.encounter_date, e2.location
) week
    ON  e.patient_id     = week.patient_id
    AND e.encounter_date = week.visit_date
    AND e.location       = week.location
LEFT JOIN (
    SELECT e3.patient_id, e3.encounter_date AS visit_date, e3.location,
           o.value_date AS second_visit_date
    FROM omrs_encounter e3
    INNER JOIN omrs_obs o ON e3.encounter_id = o.encounter_id
    WHERE o.concept = 'Date registered in Post TB Lung Disease (PTLD)'
      AND e3.encounter_type IN ('TB_POST_LUNG_DISEASE')
    GROUP BY e3.patient_id, e3.encounter_date, e3.location
) sv
    ON  e.patient_id     = sv.patient_id
    AND e.encounter_date = sv.visit_date
    AND e.location       = sv.location
WHERE e.encounter_type IN ('TB_POST_LUNG_DISEASE')
GROUP BY e.patient_id, e.encounter_date, e.location
