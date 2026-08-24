# TAPDW local data-use notice

The bundled database is de-identified patient-level human data distributed under controlled access. Keep this project on an approved local device and follow the First Affiliated Hospital of Jinan University data-use policy.

Do not:

- attempt re-identification or linkage to external identity data;
- redistribute the database or row-level derivatives;
- commit `data/` or row-level `outputs/` to Git;
- upload patient-level data to public cloud storage or external language-model services without authorization;
- publish small cells or detailed combinations that create disclosure risk.

Clinical dates are shifted consistently within patient. They preserve within-patient ordering and intervals, but do not represent the real calendar date. Source-document images, raw OCR, identity mappings and unshifted dates are not included.

For formal access and reuse requirements, consult `https://tapdw.periopdata.org` and the institutional data-use agreement.
