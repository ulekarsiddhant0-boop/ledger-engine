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

See [PROGRESS.md](PROGRESS.md) for verification commands and outcomes and [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) for the project phases.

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

### Storage strategies

Set `LEDGER_STRATEGY` before starting the server.

| Value | Concurrency control |
| --- | --- |
| `rowlock` | Acquires balance rows in stable account order. This is the default. |
| `serializable` | Uses PostgreSQL SERIALIZABLE with bounded retries for serialization failures and deadlocks. |
| `groupcommit` | Batches requests on bounded worker queues and acknowledges each outcome after its batch commits. |
| `splitting` | Routes credits across physical shards and locks all affected shards when a debit must authorize against their aggregate. |

Use a fresh schema or database when comparing strategies. Merchant, fee, and settlement accounts can request up to 32 shards in splitting mode. The API accepts two distinct bearer tokens and publishes its routes in [OpenAPI](docs/openapi.yaml). Amounts use signed 64-bit minor units. The service uses `Idempotency-Key` for writes and replays the original response when the key and payload match. See [Idempotency](docs/IDEMPOTENCY.md).

### Inspect a ledger

Run these commands with `DATABASE_URL` pointing to the migrated ledger.

```powershell
go run ./cmd/audit verify
go run ./cmd/audit export audit.ndjson
go run ./cmd/audit verify-file audit.ndjson
go run ./cmd/reconcile -limit 100
go run ./cmd/outbox -once
```

The audit export contains one snapshot header with the chain heads followed by ordered events. Offline verification checks event hashes, sequence numbers, predecessors, and the reported heads. Retain a trusted copy of the heads to detect a rewritten chain and replacement heads. Event recording starts with financial operations accepted by the service after applying migration 004. The outbox sample consumer commits a receipt and a projection update together, so delivery retries can safely repeat the request. Run it without `-once` to poll.

For HTTP use the administrator token on `GET /audit`, `POST /audit/verify`, `GET /reconcile`, and `GET /metrics`. Metrics use Prometheus text exposition with route templates and status codes. Set `LEDGER_CPU_PROFILE` or `LEDGER_HEAP_PROFILE` to a new local file path before starting the server. Stop the service with Ctrl+C to flush its profiles and inspect them with `go tool pprof -top cpu.prof` or `go tool pprof -top heap.prof`.

### Database roles

The local Compose account can run migrations and the demo. To separate runtime access, create distinct PostgreSQL login roles for the API and consumer. Connect as the schema owner after migrating and grant privileges for the chosen schema.

```powershell
psql -X -d $env:DATABASE_URL -v ledger_schema=public -v app_role=ledger_app -v consumer_role=ledger_consumer -f scripts/Grant-LedgerRoles.sql
```

Use the API role's connection URL for the server and administrative read commands. Use the consumer role's connection URL for `cmd/outbox` and keep migration credentials with the schema owner.

## Benchmarks

Create a separate database named `ledger_bench` or `ledger_bench_*` and set `LEDGER_BENCH_DATABASE_URL` to its connection URL. The benchmark creates, migrates, seeds, and drops a fresh schema for each case. The experimental READ COMMITTED strategy requires `-allow-broken` and uses its own tables in that disposable database.

```powershell
go run ./cmd/bench -config benchmarks/smoke.json -out bench-results/smoke
go run ./cmd/bench -config benchmarks/local-study.json -allow-broken -out bench-results/local
python -m pip install matplotlib
python scripts/plot_benchmarks.py bench-results/local/summary.json --output bench-results/local/plots
```

[benchmarks/matrix.json](benchmarks/matrix.json) defines the larger run. Each output directory includes raw request CSV and a summary JSON with the configuration, throughput, latency, errors, resource counters, and correctness checks.

The [research report](docs/RESEARCH_REPORT.md) documents the completed 96-case Windows run and links to the raw data and plots.

## Verification commands

Set `TEST_DATABASE_URL` to a dedicated database ending in `_test`. Database-backed tests use fresh schemas in that database.

```powershell
gofmt -l (git ls-files '*.go')
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
go build ./...
```
