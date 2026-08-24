SELECT
    generic_name,
    medication_class,
    canonical_dose_unit,
    count(*) AS administration_records,
    count(DISTINCT encounter_id) AS exposed_encounters,
    median(canonical_dose_value) FILTER (WHERE canonical_dose_value IS NOT NULL) AS median_recorded_dose,
    count(*) FILTER (WHERE dose_method = 'reconstructed') AS reconstructed_dose_records
FROM medication_administrations_canonical
WHERE administration_status = 'administered'
GROUP BY generic_name, medication_class, canonical_dose_unit
ORDER BY exposed_encounters DESC, generic_name;
