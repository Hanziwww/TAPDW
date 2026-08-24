SELECT
    domain,
    feature_name,
    wide_column,
    value_type,
    unit,
    window_name,
    feature_version,
    eligibility_rule,
    missingness_rule
FROM feature_definitions
ORDER BY domain, feature_name, window_name;
