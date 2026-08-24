SELECT
    encounter_id,
    one_lung_ventilation_exposed,
    one_lung_ventilation_duration_minutes,
    one_lung_ventilation_airway_device,
    one_lung_ventilation_calculation_method,
    one_lung_ventilation_review_required,
    pacu_length_of_stay_minutes,
    post_extubation_pacu_stay_minutes,
    pacu_admission_temperature_c,
    steward_score,
    vas_score
FROM encounter_features
ORDER BY encounter_id;
