# Ledger Engine and Hot-Account Contention Study

This Go and PostgreSQL research prototype studies the cost of concurrency control in a double-entry ledger. It is for local development, correctness experiments, and benchmark workloads with synthetic money.

## Windows development

In the VS Code PowerShell terminal, load the project toolchain when a `.dev` directory has been provisioned.

```powershell
. .\scripts\Enter-DevEnvironment.ps1
go version
git --version
docker compose version
python -c "import matplotlib; print(matplotlib.__version__)"
```

Docker Compose provides distinct development and test databases on localhost. Start Docker Desktop before bringing them up. On a fresh Windows installation, enable WSL 2 and restart if Windows requests it.

```powershell
Copy-Item .env.example .env
docker compose --profile test up -d --wait
docker compose --profile test ps
```

Use the connection values in `.env` for the current PowerShell session when working with Compose.

```powershell
Get-Content .env | ForEach-Object {
    if ($_ -match '^(DATABASE_URL|TEST_DATABASE_URL)=(.+)$') {
        Set-Item -Path "Env:$($Matches[1])" -Value $Matches[2]
    }
}
```

If the workspace already contains the portable Windows PostgreSQL fallback, start it with the command below. The development environment script supplies separate database URLs for the local cluster when those variables are unset.

```powershell
.\scripts\LocalPostgres.ps1 -Action Start
. .\scripts\Enter-DevEnvironment.ps1
```

## Verification status

See [PROGRESS.md](PROGRESS.md) for commands and verified results, and [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) for remaining acceptance criteria.

## Start the core service

Load either the Compose database settings or the portable cluster settings above. In a PowerShell terminal, apply migrations, set distinct credentials, and start the server.

```powershell
go run ./cmd/migrate
$env:LEDGER_API_TOKEN = [guid]::NewGuid().ToString('N')
$env:LEDGER_ADMIN_TOKEN = [guid]::NewGuid().ToString('N')
go run ./cmd/server
```

To run the PowerShell demo, open a shell with the same two token values and run the commands below. The demo creates accounts for synthetic funds, deposits 100 minor units, transfers 30, and checks the result of replaying that transfer.

```powershell
.\scripts\Invoke-LedgerDemo.ps1
```
