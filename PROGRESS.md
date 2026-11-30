# Progress

## Phase 1 verified with local PostgreSQL

- The Windows x64 workspace was empty. VS Code was available. Initialized an empty local Git repository on branch `main`.
- Installed and verified project-local Go 1.27.4, Git for Windows 2.56.1, LLVM MinGW 23.1.6, Python 3.14.10, and Matplotlib 3.11.2. Toolchains and Python packages are in the ignored `.dev` directory.
- Installed Docker Desktop in per-user mode. Verified Docker CLI 29.9.3 and Compose v5.7.1.
- Installed WSL 3.0.5 and enabled Virtual Machine Platform. Windows returned code 3010, which requires a restart before Docker's WSL 2 backend can be tested. Docker's first launch may also require reviewing its terms.
- Verified PostgreSQL 17.12 portable binaries from the Windows distribution linked by PostgreSQL.org after installing the official Microsoft Visual C++ runtime. Started a SCRAM-authenticated PostgreSQL cluster bound to 127.0.0.1:55432, created separate `ledger_dev` and `ledger_test` databases and verified `fsync=on` and `synchronous_commit=on`.
- Dot-source `. .\scripts\Enter-DevEnvironment.ps1` to use the project-local tools and database settings in PowerShell.
- `.\scripts\LocalPostgres.ps1 -Action Status` confirmed the native server in the Windows user session. Use `-Action Start` after a restart if continuing with the local database.
- The dev and test Compose services passed configuration validation with `docker compose --env-file .env.example --profile test config --quiet`. Starting those services still requires a working Docker engine.

## Phase 2 verified

- Added a PostgreSQL-independent model for double-entry postings, account policies, checked arithmetic, fiscal transfer states and canonical idempotency hashes.
- `go test ./internal/domain`, `go test -race ./internal/domain`, and `go vet ./internal/domain` passed. The race test used the verified Windows compiler in the Windows user session after the sandbox blocked one compiler subprocess. The tests cover currency balancing with wide totals, integer limits, reservation checks, expiration boundaries, and request hashing.

## Phase 3 verified

- Added embedded SQL migrations, a checksum journal, PostgreSQL connection plumbing, and an isolated test-schema fixture. The schema includes journal posting, materialized balances, reservations, idempotency and operational tables.
- `go test -count=1 -v ./migrations` passed 13 subtests against PostgreSQL 17.12. Tests cover wide sums, capacity and funds constraints, atomic projection, immutable rows, and the deferred requirement to post a draft before commit.
- Applied the migrations to `ledger_dev` with `go run ./cmd/migrate`.

## Phase 4 verified

- Implemented core SQL posting, account and balance reads, history, deposits, withdrawals, transfers and compensating reversals.
- `go test -v ./internal/storage/postgres -run '^TestOrdered' -count=1` passed both cases. In a synchronized 24-request spend against 100 minor units, 14 transfers of 7 units succeeded. The source retained 2 and the destination received 98. The second case verified history and failed posting rollback.

## Phase 5 verified

- Persisted scoped idempotency hashes and outcomes in the same transaction as ledger effects. Added savepoint rollback and durable replay of business rejections.
- `go test -count=1 -v ./internal/storage/postgres ./migrations` passed all enabled tests. Confirmed one posting across 20 concurrent duplicates, conflict on changed payload, replay of the original business rejection after funding, and exactly one posting outcome when subprocess termination occurred during execution, immediately before commit, or immediately after commit.

## Phase 6 verified for core operations

- Added the core REST service with strict JSON validation, server-issued request IDs, request deadlines, structured logs and bearer-token roles. Pending, audit, and reconciliation routes are scheduled with their storage phases.
- `go test ./...`, `go vet ./...`, and `go build ./...` passed. PostgreSQL-backed tests cover account provisioning, balances, history, deposit, withdrawal, transfer, conflict and reversal.
- The PowerShell demo sent real requests to the built server on loopback. After replaying a 30-unit transfer the payer held 70 and the payee held 30.
- `go test -race -count=1 ./internal/domain ./internal/storage/postgres ./migrations` passed, including subprocess crash recovery.

## Phase 7 verified

- Added an explicitly enabled READ COMMITTED baseline using separate experimental tables in a verified disposable schema.
- The deterministic two-reader test confirmed that both 30-unit requests committed, but the materialized payer/payee amounts were 70/30 compared with 40/60 from the authoritative journal. Five repetitions passed. Also verified rejection of the development database and public schema.

## Phase 8 verified

- Added optimistic PostgreSQL SERIALIZABLE transactions using snapshot balance reads, bounded retry, jitter and context cancellation. The service selects it with `LEDGER_STRATEGY=serializable`.
- `go test -v ./internal/storage/postgres -run '^TestSerializable' -count=1` passed both integration cases. Verified PostgreSQL's active isolation level, single financial posting after forced SQLSTATE 40001, bounded exhaustion without persisting the key, and successful reuse after removing the injected failure.

## Phase 9 verified

- Added bounded group queues, transaction-scoped advisory protection for cross-partition account sets, per-request savepoints, retry-safe results, and receipts after a synchronous commit. The service selects this mode with `LEDGER_STRATEGY=groupcommit`.
- `go test -v -count=1 -run '^TestGroup' ./internal/storage/postgres` passed three tests. Verified that another database connection could see the marker only after commit, the worker overrode asynchronous commit, the queue returned backpressure and drained on close, and 32 opposing transfers across distinct worker partitions kept balanced accounts.

## Phase 10 verified

- Added deterministic credit routing, sorted all-shard debit authorization, and capacity-aware retry for credits that do not fit their selected shard. The service selects it with `LEDGER_STRATEGY=splitting`.
- `go test -v ./internal/storage/postgres -run '^TestSplit' -count=1` passed both integration tests. Verified distribution over physical shards, aggregate overspending protection, independent ledger sum for each shard, one valid posting at the `int64` limit, rejection of an additional unit, and full compensation.

## Phase 11 in progress

- Implementing pending transfer reservations, irreversible terminal states, and the expiration service.
- No benchmark measurements yet.
