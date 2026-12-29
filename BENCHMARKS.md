# Benchmarks — Ledger Engine

## Verified Local Durable Benchmark (`benchmarks/results/2026-11-30-windows/summary.json`)

- **Environment:** Windows `amd64`, 8 CPUs, `go1.27.4`, PostgreSQL `17.12`, `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`.
- **Workload:** 96 cases, 4,988 requests, closed-loop 50 measured jobs per run, 2 repeats, direct store invocation (no HTTP).
- **Correctness summary:** 4,927 successes, 61 `busy` (all `serializable` retry exhaustion), **0 failures** across all 80 correct-strategy cases, **84 reconciliation findings** and **84 reference mismatches** across the 8 intentionally `broken` baseline cases.

### Median Throughput (`workers=8`, Zipfian `theta=1.1`, successful ops/s)

| Workload | `rowlock` | `serializable` | `groupcommit` | `splitting` |
|---|---:|---:|---:|---:|
| Transfers | 122.16 | 97.35 | 97.88 | **160.97** |
| Payouts | 70.02 | **97.03** *(6 busy/rep)* | 74.22 | 71.69 |
| Mixed | 90.57 | 40.98 *(22 & 5 busy)* | 59.79 | **103.73** |

## Scope Limitations & Next Runs

- The 2026-11-30 run used short closed-loop batches (50 jobs, no HTTP). Larger Linux PostgreSQL 17 runs are automated in [`.github/workflows/benchmark.yml`](.github/workflows/benchmark.yml) (`benchmarks/local-study.json`, artifact `ledger-benchmark-linux-pg17`).
- Full 216-case `benchmarks/matrix.json` and HTTP-layer open-loop p50/p95/p99 benchmarks remain planned.

## Architectural Comparison: PostgreSQL vs Specialized Ledgers (TigerBeetle)

| Dimension | `ledger-engine` (PostgreSQL 17) | TigerBeetle |
|---|---|---|
| Storage & durability | Row-oriented MVCC + WAL `fsync` per tx (or group batch) | Fixed-schema append-only log + Direct I/O (`io_uring` / `O_DSYNC`) |
| Concurrency control | `rowlock` / SSI (`40001` retries) / advisory-lock `groupcommit` / sharding | Single-threaded deterministic state machine per shard + client batching |
| Query flexibility | Rich SQL joins, reconciliation, metadata, ad-hoc audit | Purpose-built `Accounts` and `Transfers` only (typically paired with PG control plane) |
| Consistency | Single-node ACID + DB triggers | Replicated strong serializability via Viewstamped Replication (VSR) |

## Reproducible Commands

```sh
go run ./cmd/bench -config benchmarks/smoke.json -out bench-results/smoke
go run ./cmd/bench -config benchmarks/local-study.json -allow-broken -out bench-results/local
```
