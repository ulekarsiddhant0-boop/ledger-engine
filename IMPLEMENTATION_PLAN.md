# Ledger Engine implementation plan

| Phase | Work | Verification required |
| --- | --- | --- |
| 1 | Inspect workspace and verify Windows tooling. Initialize Git and add the development rules, plan and progress log. | Verify Go, Git, Docker, Compose, Python, a Windows race compiler, and a usable PostgreSQL server. |
| 2 | Define accounts, normal balances, amounts, entries, and lifecycle contracts. | Test minor-unit arithmetic, overflow, currency balancing, and legal transitions. |
| 3 | Implement SQL migrations, integrity rules, database roles, and isolated test setup. | Apply migrations against PostgreSQL and verify constraints, immutability, and concurrent posting safeguards. |
| 4 | Implement ordered row locking and core financial operations. | Verify accounts, histories, deposits, withdrawals, transfers, multi-entry transactions, reversals, and concurrent balance protection. |
| 5 | Persist idempotency and add crash boundaries. | Verify replay, conflicting keys, concurrent duplicates, rollback, and post-commit retry. |
| 6 | Expose the REST service and administrative boundaries. | Verify strict validation, authorization, readiness, errors, request IDs, timeouts and graceful shutdown. |
| 7 | Add the isolated READ COMMITTED baseline. | Reproduce lost updates with a deterministic concurrency barrier and verify isolation from the service. |
| 8 | Add SERIALIZABLE execution with bounded retry. | Verify isolation, rollback, retry classification, cancellation, and equivalent financial effects. |
| 9 | Add batched group commit. | Verify bounded queues, backpressure, durable acknowledgement, cross-shard atomicity, and shutdown. |
| 10 | Add physical shards for hot accounts. | Verify deterministic routing, aggregation, overflow protection and safe credit and debit concurrency. |
| 11 | Add pending transfers, fund reservations, and expiration. | Race posting, voiding, and expiration and verify one terminal outcome and reservation release. |
| 12 | Add audit chains and verification tooling. | Verify canonical hashing, concurrent append, export, and tampering detection. |
| 13 | Add the transactional outbox and sample consumer. | Verify atomic event creation, concurrent claims, retry, and consumer deduplication. |
| 14 | Add snapshot-based reconciliation. | Verify clean results and classified reports for injected discrepancies. |
| 15 | Add observability and profiling. | Verify metrics output, low-cardinality labels, and controlled CPU and memory profile capture. |
| 16 | Add reproducible workloads. | Verify finite Zipf probabilities at 0.0, 0.9 and 1.1 and exercise the specified operation mixes. |
| 17 | Add benchmark commands, matrix configs and raw result formats. | Compare strategies using isolated, consistently seeded runs and capture timing, error, resource and correctness data. |
| 18 | Extend correctness verification. | Run integration, concurrency, reference-model, crash, stress, and race tests and record limits. |
| 19 | Run the benchmark matrix within available resources and generate plots. | Check raw CSV and JSON, generate all supported chart views, and record variation and unexecuted conditions. |
| 20 | Complete developer tooling, OpenAPI, CI, documentation, and research report. | Verify setup and examples, cross-check measured claims, and run formatting, tests, race detection, vet, and build. |

Track verification in [PROGRESS.md](PROGRESS.md). Commit after verified milestones. Report any remaining acceptance criteria with their observed blockers.

