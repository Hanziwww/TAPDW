# Controlled data directory

Request the de-identified controlled-access database at
<https://tapdw.periopdata.org>, then place `TAPDW_v1.0.duckdb` in this
directory. The analysis code opens it in read-only mode.

Do not commit, redistribute, synchronize to an unauthorized cloud service, or submit this file to an external language model. Verify it with:

```powershell
.\.venv\Scripts\python.exe scripts\00_validate_data.py
```
