# Interview Preparation & Personal Mastery Guide — Ledger Engine

## 30-Second Pitch
> "I built a double-entry financial ledger in Go and PostgreSQL 17 with DB-enforced zero-sum and append-only invariants, savepoint-composed idempotency, 64+64 hash-chained audit shards, and a leased `SKIP LOCKED` outbox. I benchmarked four concurrency strategies—ordered row locks, SERIALIZABLE retries, bounded group commit, and hot-account sharding—against an intentionally broken baseline under Zipfian contention with `fsync=on`."

## Core Mechanics You Must Explain Cold
1. **Why double-entry + `numeric` zero-sum triggers** (`migrations/001_core.sql`): Single balance columns silently drift under bugs; deferred constraint triggers make unbalanced commits impossible even across multi-leg journals.
2. **Ordered row locks (`40P01`) vs SSI (`40001`)**: Sorting `account_id` before `SELECT ... FOR UPDATE` prevents circular wait deadlocks. Under Zipfian skew, `SERIALIZABLE` triggers rw-antidependency aborts requiring jittered retry backoff (and `busy` responses after 6 attempts).
3. **Hot-account sharding (`split.go`)**: Splits a single hot merchant credit balance across up to 32 physical shards using SHA-256 routing, reducing row-lock contention on credits while escalating via savepoint rollback when a single shard lacks capacity on debits.
4. **Savepoint-composed idempotency (`idempotency.go`)**: Why business rejections *must* be rolled back to a savepoint (undoing partial writes) while keeping the outer idempotency row committed.
5. **Group commit trade-offs (`group.go`)**: Batching up to 32 requests or 2 ms amortizes `fsync` cost under parallel load, **but** operations without known `account_id`s take an exclusive global advisory lock `(ns, 0)`.

## Likely Tough Interview Questions
- **Q:** Why did `splitting` beat `groupcommit` on `workers=8, theta=1.1` transfers (160.97 vs 97.88 ops/s) while `serializable` dropped to 40.98 ops/s on mixed workloads?  
  **A:** Under high skew (`theta=1.1`), `serializable` suffered heavy SSI aborts and retry exhaustion (`22` and `5` busy). `splitting` eliminated single-row lock queuing on hot credits, whereas `groupcommit` paid extra advisory-lock, queue-wait, and savepoint overhead on small 8-worker closed-loop batches.
- **Q:** Why aren't pending transfers (`Reserve`/`Post`/`Void`/`Expire`) distributed 2PC?  
  **A:** They are single-database reservation holds modeled on payment auth/capture lifecycles, not `PREPARE TRANSACTION` across independent resource managers.
- **Q:** How does PostgreSQL compare to TigerBeetle?  
  **A:** See the table in `BENCHMARKS.md` — TigerBeetle trades SQL flexibility for single-threaded sharded determinism, client batching, Direct I/O (`io_uring`), and VSR consensus. Often teams run a split-plane architecture: Postgres for metadata/control plane, TigerBeetle for hot balances.
- **Q:** Why is `LIMIT/OFFSET` wrong for financial transaction history?  
  **A:** Concurrent inserts shift offsets causing skipped or duplicated rows; `HistoryBefore` uses keyset cursor pagination on `(posted_at, transaction_id, entry_no)`.

## Hands-On Exercises
1. Reproduce the 84 lost-update mismatches in the `broken` baseline and explain the exact read-modify-write interleaving.
2. Add an index covering `(account_id, posted_at DESC, id DESC, entry_no DESC)` and run `EXPLAIN ANALYZE` against `HistoryBefore` at 100k rows.
3. Design a lock-safe non-global protocol for `Reverse` inside `groupcommit` using a `transfer:{id}` pre-lock or dedicated resolution lane.
