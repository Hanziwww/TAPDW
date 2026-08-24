$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$Python = Join-Path $Root ".venv\Scripts\python.exe"

if (-not (Test-Path -LiteralPath $Python)) {
    throw "Project environment is missing. Run bootstrap.ps1 first."
}

Set-Location -LiteralPath $Root
& $Python -m jupyter lab "notebooks\01_quickstart.ipynb"
