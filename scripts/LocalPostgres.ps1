param(
    [ValidateSet('Start', 'Stop', 'Status')]
    [string]$Action = 'Status'
)

$ErrorActionPreference = 'Stop'
$ledgerTools = Join-Path (Split-Path -Parent $PSScriptRoot) '.dev'
$data = Join-Path $ledgerTools 'pgdata'
$control = Join-Path $ledgerTools 'pgsql\bin\pg_ctl.exe'
if (-not (Test-Path -LiteralPath $control) -or -not (Test-Path -LiteralPath (Join-Path $data 'PG_VERSION'))) {
    throw 'The portable project-local PostgreSQL cluster has not been provisioned.'
}

switch ($Action) {
    'Start' {
        & $control -D $data status
        if ($LASTEXITCODE -eq 0) { return }
        $log = Join-Path $ledgerTools 'postgres.log'
        & $control -D $data -l $log -o '-h 127.0.0.1 -p 55432' -w start
    }
    'Stop' { & $control -D $data -m fast -w stop }
    'Status' { & $control -D $data status }
}
if ($LASTEXITCODE -ne 0) { throw "pg_ctl $Action returned $LASTEXITCODE." }
