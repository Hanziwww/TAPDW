# TAPDW analysis template

This scaffold provides a read-only, reproducible starting point for analyses of
the controlled TAPDW 1.0 database. Patient-level data are not included in the
GitHub repository.

## Obtain and place the data

Apply for access at <https://tapdw.periopdata.org>. After approval, download
`TAPDW_v1.0.duckdb` and place it in `data/`. The expected location is:

```text
data/TAPDW_v1.0.duckdb
```

The file is ignored by Git. Do not redistribute it, sync it to an unauthorized
cloud service, or submit it to an external language model.

## Start the project

```powershell
powershell -ExecutionPolicy Bypass -File .\bootstrap.ps1
powershell -ExecutionPolicy Bypass -File .\run_all.ps1
```

To launch JupyterLab:

```powershell
powershell -ExecutionPolicy Bypass -File .\start_jupyter.ps1
```

`bootstrap.ps1` creates a local virtual environment, installs the template,
and validates the controlled database against `metadata/dataset_manifest.json`.
`run_all.ps1` builds an encounter-level cohort, produces descriptive outputs,
and runs the data-contract tests.

## Analysis rules

1. `NULL` means unknown, insufficient evidence, ineligible, or not applicable;
   it must not be converted automatically to “not observed”.
2. A medication exposure requires `administration_status='administered'`;
   standby records are not administrations.
3. Negative vital-sign threshold indicators are valid only when their
   eligibility and coverage requirements are met.
4. One-lung ventilation duration may be documented or rule-estimated; retain
   `calculation_method` in analyses and perform sensitivity analyses when
   appropriate.
5. Consult `feature_definitions` and the long-form canonical tables before
   interpreting convenience columns in `encounter_features`.

See `ANALYSIS_PLAN.md`, the SQL examples, and `notebooks/01_quickstart.ipynb`
for a practical starting point.
