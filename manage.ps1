param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("init-env", "models", "up", "up-core", "up-data", "up-obs", "verify", "verify-core", "verify-data", "verify-obs", "data-test", "test", "stop", "status")]
    [string]$Target
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

function Find-RealPython {
    $candidates = @(
        "$env:USERPROFILE\Programs\Python\Python313\python.exe",
        "$env:USERPROFILE\Programs\Python\Python312\python.exe",
        "$env:USERPROFILE\Programs\Python\Python311\python.exe",
        "$env:LOCALAPPDATA\Programs\Python\Python313\python.exe",
        "$env:LOCALAPPDATA\Programs\Python\Python312\python.exe",
        "$env:LOCALAPPDATA\Programs\Python\Python311\python.exe"
    )
    foreach ($c in $candidates) {
        if (Test-Path $c) { return $c }
    }
    $cmd = Get-Command python -ErrorAction SilentlyContinue
    if ($cmd -and $cmd.Source -notlike "*WindowsApps*") {
        return $cmd.Source
    }
    throw "Không tìm thấy Python 3.11+ (ngoài Windows Store stub). Hãy cài đặt Python 3.11+."
}

$py = Find-RealPython

switch ($Target) {
    "init-env" {
        & $py scripts/init_env.py
    }
    "models" {
        & $py scripts/init_env.py
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        & $py scripts/download_models.py
    }
    "up" {
        & $py scripts/up.py
    }
    "up-core" {
        & $py scripts/up.py --profile core
    }
    "up-data" {
        & $py scripts/up.py --profile core --profile data
    }
    "up-obs" {
        & $py scripts/up.py --profile core --profile observability
    }
    "verify-core" {
        & $py scripts/verify_core.py
    }
    "verify-data" {
        & $py -X utf8 scripts/data/verify.py
    }
    "verify-obs" {
        & $py scripts/verify_observability.py
    }
    "data-test" {
        & $py -m pytest tests/data -q
    }
    "verify" {
        & $py scripts/verify_core.py
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $runningObs = docker compose --env-file .env --env-file .llm.env --profile core --profile observability ps --status running --services 2>$null
        if ($runningObs -contains "prometheus") {
            & $py scripts/verify_observability.py
        }
    }
    "test" {
        & $py tests/run_acceptance.py
    }
    "stop" {
        if ((Test-Path ".env") -and (Test-Path ".llm.env")) {
            docker compose --env-file .env --env-file .llm.env --profile core --profile data --profile agents --profile observability stop
        } else {
            docker compose stop
        }
    }
    "status" {
        if ((Test-Path ".env") -and (Test-Path ".llm.env")) {
            docker compose --env-file .env --env-file .llm.env --profile core --profile data --profile agents --profile observability ps
        } else {
            docker compose ps
        }
    }
}
exit $LASTEXITCODE
