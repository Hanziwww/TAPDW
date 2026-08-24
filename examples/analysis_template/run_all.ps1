param(
    [string]$PythonPath = "",
    [string]$DatabasePath = ""
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$Python = if ($PythonPath) { $PythonPath } else { Join-Path $Root ".venv\Scripts\python.exe" }

if (-not (Test-Path -LiteralPath $Python)) {
    throw "Project environment is missing. Run bootstrap.ps1 first."
}

$env:TAPDW_PROJECT_ROOT = $Root
if ($DatabasePath) {
    $env:TAPDW_DB_PATH = (Resolve-Path -LiteralPath $DatabasePath).Path
}

Set-Location -LiteralPath $Root

& $Python (Join-Path $Root "scripts\00_validate_data.py")
if ($LASTEXITCODE -ne 0) { throw "Data validation failed with exit code $LASTEXITCODE" }
& $Python (Join-Path $Root "scripts\01_build_analysis_cohort.py")
if ($LASTEXITCODE -ne 0) { throw "Cohort build failed with exit code $LASTEXITCODE" }
& $Python (Join-Path $Root "scripts\02_describe_cohort.py")
if ($LASTEXITCODE -ne 0) { throw "Descriptive analysis failed with exit code $LASTEXITCODE" }
& $Python -m pytest -q
if ($LASTEXITCODE -ne 0) { throw "Project tests failed with exit code $LASTEXITCODE" }

Write-Host "All TAPDW starter analyses completed successfully." -ForegroundColor Green
