# Contributing

Small, focused fixes to documentation, tests, portability, and analysis code
are welcome. Before opening a pull request:

1. Run `python scripts/check_public_boundary.py`.
2. Run `python -m compileall -q scripts examples/analysis_template/src`.
3. Run `python -m pytest -q --basetemp=.pytest_tmp`.
4. Confirm that no patient-level or restricted material is present in the
   commit, issue, logs, screenshots, or test fixtures.

Do not submit changes that alter a clinical definition silently. Update the
corresponding definition, version, tests, and documentation together.
