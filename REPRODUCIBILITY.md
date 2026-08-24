# Reproducibility map

TAPDW separates code reproducibility from governed access to human data.

| Manuscript workflow | Primary code | Input boundary |
|---|---|---|
| Source inventory and hashing | `inventory.py`, `common.py` | Local restricted source files |
| Monitor spreadsheet extraction | `xls_extract.py`, `pdf_audit.py` | Local source exports |
| Source-document OCR | `ocr.py`, `position_ocr.py` | Local source-document images |
| Evidence and encounter assembly | `evidence.py`, `release.py` | Restricted and de-identified intermediate data |
| Registry supplementation | `supplement.py` | Local registry workbooks |
| Medication, OLV, and review corrections | `clinical_corrections.py` | Controlled database and restricted review decisions |
| Derived feature layer | `features.py` | Controlled TAPDW DuckDB |
| Publication statistics and figures | `publication.py`, `publication_figures.py` | Controlled TAPDW DuckDB and aggregate outputs |
| Manuscript build and validation | `publication_manuscript.py` | LaTeX source and generated aggregate figures |
| Example downstream analyses | `examples/analysis_template/` | Approved local TAPDW DuckDB |

The complete raw-source build cannot be executed without hospital-controlled
inputs. Researchers who obtain TAPDW through the portal can run the downstream
analysis template locally and use the schema and data contract supplied here.

No workflow should infer a negative clinical event from missing evidence.
Medication standby status is distinct from administration, and derived
features retain eligibility and missingness rules. See the institutional data
dictionary for the definitive released-table semantics.
