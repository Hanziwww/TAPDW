# Data governance boundary

This GitHub repository is a code-only public resource. It is deliberately
separate from the controlled TAPDW data service.

## Public GitHub layer

The repository may contain source code, tests, empty configuration examples,
data dictionaries, database schemas, aggregate methodological documentation,
and code-only analysis templates.

## Controlled institutional layer

De-identified patient-level DuckDB, Parquet, and approved CSV exports are
available only after application at <https://tapdw.periopdata.org>. Access is
reviewed under hospital policy and may require a research protocol, data
security plan, institutional approvals, and a signed data-use agreement.

## Local restricted layer

Source-document images, raw OCR text, patient and staff identity mappings,
unshifted dates, date-shift keys, original paths, API request/response audits,
and clinical review material are not distributed through GitHub or the
controlled analytical release.

## Prohibited contributions

Do not commit or attach patient-level rows, clinical screenshots, identifiers,
exact source paths, access tokens, API keys, review workbooks, or any material
obtained under a TAPDW data-use agreement. Report suspected exposure privately
as described in `SECURITY.md`.
