param(
    [string]$PythonCommand = "python"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$Database = Join-Path $Root "data\TAPDW_v1.0.duckdb"

if (-not (Test-Path -LiteralPath $Database)) {
    throw "TAPDW database is missing: $Database"
}

if (-not (Test-Path -LiteralPath (Join-Path $Root ".venv\Scripts\python.exe"))) {
    & $PythonCommand -m venv (Join-Path $Root ".venv")
}

$ProjectPython = Join-Path $Root ".venv\Scripts\python.exe"
& $ProjectPython -m pip install --upgrade pip
& $ProjectPython -m pip install -e "${Root}[notebook,dev]"
& $ProjectPython (Join-Path $Root "scripts\00_validate_data.py")

Write-Host "TAPDW analysis environment is ready." -ForegroundColor Green
Write-Host "Run: powershell -ExecutionPolicy Bypass -File .\run_all.ps1"
