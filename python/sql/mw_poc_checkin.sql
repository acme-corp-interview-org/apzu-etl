INSERT INTO mw_poc_checkin (patient_id, visit_date, location, creator)
SELECT
    patient_id,
    encounter_date AS visit_date,
    location,
    created_by AS creator
FROM omrs_encounter
WHERE encounter_type = 'Check-in';
