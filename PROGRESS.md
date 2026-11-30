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

## Phase 11 verified

- Added pending reservations, posting, voiding, an expiration worker, posted/reserved/available balance reads, and REST lifecycle routes.
- `go test -count=1 ./...` passed against PostgreSQL, including a post/void race and a worker/post race after the database deadline. The tests verified the split account hold was released and only one terminal action could win.

## Phase 12 verified

- Added transaction-scoped SHA-256 audit appends for successful financial operations, a snapshot export, and live and offline verification. Group commit uses a chain per worker so one batch acquires only one audit-chain head.
- `go test -count=1 -v ./internal/storage/postgres -run '^(TestAudit|TestGroup|TestSerializable)'` passed six PostgreSQL-backed tests. The audit case verified 24 concurrent appends, replay without duplicate records, append-only enforcement, and detection of both a truncated export and a modified payload.
- `go test -v -count=1 -run '^(TestCanonicalDigest|TestAuditAdminAccess|TestAuditCursorValidation)$' ./internal/audit ./internal/api` passed against an independently computed SHA-256 vector and covered audit authorization and cursor validation.
- The portable PostgreSQL restart inside the sandbox failed because `pg_ctl` could not create a restricted token (Windows error 87). `scripts/LocalPostgres.ps1 -Action Start` succeeded in the Windows user session, and PostgreSQL 17.12 completed recovery. Created a separate `ledger_bench` database for benchmark data.

## Phase 13 verified

- Added durable outbox events, bounded lease-based delivery, retry and failure states, and a sample consumer that commits its inbox receipt alongside its projection update.
- `go test -count=1 -v ./internal/outbox ./cmd/outbox` passed against PostgreSQL. Tests forced event insertion failure under all four strategies, checked that 24 concurrent claims were distinct, verified lease fencing and retry exhaustion, and confirmed that redelivery after a lost acknowledgement did not repeat the sample effect.

## Phase 14 verified

- Added snapshot reconciliation for physical balances, reservations, journal counts and per-currency sums. Findings report expected and observed values, and the detail limit preserves the total count.
- `go test -v -count=1 -run '^TestReconciliation' ./internal/reconcile ./internal/api` passed four tests. The injected discrepancies yielded seven findings, and a commit between snapshot creation and scanning appeared only in the next report. Route coverage verified administrator access and limit validation.

## Phase 15 verified

- Added administrator-only Prometheus metrics for HTTP requests and storage activity. Request counters use route templates and status codes. Added opt-in, file-based CPU and heap profiling.
- `go test -count=1 -v -run '^(TestMetrics|TestProfiles)' ./cmd/server ./internal/api` passed. The tests verified authorization, bounded labels, readable gzip profile contents, and preservation of an existing profile path.

## Phases 16 and 17 verified with focused tests

- Added finite Zipf sampling, seeded transfer, payout and mixed workloads, isolated benchmark cases, and raw CSV and JSON result capture.
- `go test -v -count=1 ./internal/workload ./internal/bench ./cmd/bench` passed, including finite distributions at 0.0, 0.9 and 1.1 and PostgreSQL-backed smoke coverage of all five strategies.
- `go run ./cmd/bench -config benchmarks/smoke.json -out .dev/bench-smoke-20261130` completed 16 cases with 1,703 measured requests. The raw CSV contained 1,693 successes and 10 SERIALIZABLE retry-budget errors. Recomputed counts and latency percentiles matched every JSON case. All 16 cases passed both correctness checks.

## Phase 18 verified

- `go test -v -count=1 -run '^TestStrategiesMatchReferenceLedger$' ./internal/storage/postgres` passed under row locking, SERIALIZABLE, group commit, and splitting. A two-currency reference model checked the financial operations and pending lifecycle. Each strategy accepted eight distinct 3-unit postings against 25 units across 40 concurrent submissions, retained one unit, reconciled cleanly, and recorded the expected journal, audit, and outbox events.

## Phase 19 measured and verified

- `go run ./cmd/bench -config benchmarks/local-study.json -allow-broken -out benchmarks/results/2026-11-30-windows` exited 0. It completed 96 cases with 50 measured jobs and 12 warmup jobs, one or eight workers, and two repeats. The command used the dedicated `ledger_bench` database on PostgreSQL 17.12.
- Offline verification recalculated case, request, outcome and operation counts, both throughput rates, and nearest-rank latency percentiles. All matched the JSON summary. Of 4,988 measured requests, 4,927 succeeded and 61 returned `busy` under SERIALIZABLE. All 80 correct-strategy cases reconciled and matched the reference. Eight concurrent broken-baseline cases produced 84 discrepancies despite every request reporting success.
- `python scripts/plot_benchmarks.py benchmarks/results/2026-11-30-windows/summary.json --output benchmarks/results/2026-11-30-windows/plots` rendered 12 PNGs for throughput, latency, errors and retries, and resource usage. Reviewed charts using the measured output.
- [Research report](docs/RESEARCH_REPORT.md) links the measurements and records the limits, including the unexecuted 216-case matrix.

## Phase 20 delivery checks

- Completed the OpenAPI description, developer instructions, SQL grants for separate API and consumer database roles, GitHub Actions workflow, and research report.
- `docker compose --env-file .env.example --profile test config --quiet` passed. Local runtime checks used portable PostgreSQL. Parsed both OpenAPI and workflow YAML and resolved 54 local OpenAPI references.
- Ran `psql -X -v ledger_schema=public -v app_role=ledger_app_role_test -v consumer_role=ledger_consumer_role_test -f scripts/Grant-LedgerRoles.sql` against a dedicated role-test database. Ran the group-commit HTTP demo and pending posting under the API role, verified a four-event audit export offline, and processed four deliveries with `go run ./cmd/outbox -once` under the consumer role. PostgreSQL denied direct projection updates by the API role and account reads by the consumer.
- `go run ./cmd/migrate` applied the remaining migrations to `ledger_dev`, bringing its recorded migration count to five. `go run ./cmd/audit verify` reported a valid audit snapshot and `go run ./cmd/reconcile -limit 10` reported zero findings.
- `gofmt -l` returned no paths across 64 repository Go files. `go test -p 4 -count=1 ./...` passed all packages with the isolated PostgreSQL fixture enabled, including crash recovery and the strengthened event-write rollback case. `go vet ./...`, `go build ./...`, and `git diff --check` passed.
- `go test -race -p 2 -count=1 ./...` passed all packages using the project-local Windows compiler. The focused `go test -v -count=1 ./cmd/server -run '^TestServerGracefulShutdown$'` and its `-race` run verified live readiness, graceful server shutdown, and CPU and heap profile flush. `go vet ./cmd/server` passed after adding the shutdown test. The sandbox denied the compiler subprocess, so the race checks ran in the Windows user session.
