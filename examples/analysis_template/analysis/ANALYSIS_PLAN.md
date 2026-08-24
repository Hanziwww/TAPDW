# TAPDW analysis plan

Complete this file before fitting the primary model. Keep all changes under version control, but never commit the patient-level database or row-level output files.

## 1. Research question

- Clinical question:
- Primary estimand:
- Unit of analysis: patient / surgical encounter / time point
- Target population:
- Inclusion criteria:
- Exclusion criteria:

## 2. Variables

- Primary exposure:
- Primary outcome:
- Secondary outcomes:
- Prespecified covariates:
- Effect modifiers:
- Time windows:
- Source tables and exact columns:

For every derived variable, record the matching `feature_definition_id`, version, unit, eligibility rule and missingness rule.

## 3. Missing data and eligibility

- Distinguish unknown, not observed, not applicable and true negative.
- Do not recode `NULL` as zero or false without a documented rule.
- State coverage requirements for monitor-derived negative threshold indicators.
- Define the complete-case or imputation strategy before examining outcome associations.

## 4. Statistical analysis

- Descriptive analysis:
- Primary model:
- Clustering/repeated-patient handling:
- Nonlinearity:
- Multiplicity:
- Confidence intervals:
- Model diagnostics:

## 5. Sensitivity analyses

- Documented versus estimated one-lung ventilation intervals.
- Anesthesia window versus complete monitor window.
- Alternative physiological thresholds.
- Exclusion of low-coverage measurements.
- Alternative missing-data assumptions.

## 6. Disclosure and reproducibility

- Minimum cell-size rule:
- Output disclosure review:
- Software and package versions:
- Database SHA-256:
- Code commit/release identifier:
