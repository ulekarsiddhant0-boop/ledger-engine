# Dot-source this script from a PowerShell terminal.
$ledgerRoot = Split-Path -Parent $PSScriptRoot
$ledgerTools = Join-Path $ledgerRoot '.dev'
$ledgerPaths = @('go\bin', 'git\cmd', 'venv\Scripts') |
    ForEach-Object { Join-Path $ledgerTools $_ } |
    Where-Object { Test-Path -LiteralPath $_ }
$ledgerDocker = Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin'
if (Test-Path -LiteralPath $ledgerDocker) { $ledgerPaths += $ledgerDocker }
$ledgerCompiler = Get-ChildItem -LiteralPath $ledgerTools -Directory -Filter 'llvm-mingw-*' -ErrorAction SilentlyContinue |
    Sort-Object Name -Descending | Select-Object -First 1
if ($ledgerCompiler) {
    $ledgerPaths += Join-Path $ledgerCompiler.FullName 'bin'
    $env:CC = 'x86_64-w64-mingw32-clang'
    $env:CGO_ENABLED = '1'
}
$env:PATH = (($ledgerPaths + ($env:PATH -split ';')) | Select-Object -Unique) -join ';'
$env:GOCACHE = Join-Path $ledgerTools 'go-cache'
$env:GOMODCACHE = Join-Path $ledgerTools 'go-modules'
$env:GOPATH = Join-Path $ledgerTools 'go-path'

$ledgerPasswordFile = Join-Path $ledgerTools 'postgres-password'
if (Test-Path -LiteralPath $ledgerPasswordFile) {
    $ledgerPassword = [Uri]::EscapeDataString([IO.File]::ReadAllText($ledgerPasswordFile).Trim())
    if (-not $env:DATABASE_URL) {
        $env:DATABASE_URL = "postgres://ledger:${ledgerPassword}@127.0.0.1:55432/ledger_dev?sslmode=disable"
    }
    if (-not $env:TEST_DATABASE_URL) {
        $env:TEST_DATABASE_URL = "postgres://ledger:${ledgerPassword}@127.0.0.1:55432/ledger_test?sslmode=disable"
    }
    Remove-Variable ledgerPassword
}
