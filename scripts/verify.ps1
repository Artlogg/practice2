$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
docker compose stop worker
if ($LASTEXITCODE -ne 0) { throw 'Cannot stop worker' }
try {
    $output = docker compose run --rm -T worker python app.py verify
    if ($LASTEXITCODE -ne 0) { throw 'Verification failed' }
    $record = ($output -join "`n") | ConvertFrom-Json
    if ($record.result -ne 'PASS') { throw 'Expected PASS' }
    New-Item -ItemType Directory -Path results -Force | Out-Null
    $output | Set-Content -LiteralPath results/verification.json -Encoding utf8
    $output
}
finally {
    docker compose up -d worker
}
