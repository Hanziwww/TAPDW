SELECT
    concept_clean,
    unit_clean,
    count(*) AS measurement_rows,
    count(DISTINCT encounter_id) AS encounters_with_measurement,
    count(*) FILTER (WHERE value_clean IS NOT NULL) AS clean_value_rows,
    count(*) FILTER (WHERE range_flag IS NOT NULL) AS range_flagged_rows
FROM vitals_long
GROUP BY concept_clean, unit_clean
ORDER BY encounters_with_measurement DESC, measurement_rows DESC;
