# Architecture — Ledger Engine

A double-entry financial ledger in Go (`pgx/v5`) and PostgreSQL 17 designed to compare four concurrency control strategies against an independent reference model and an intentionally unsafe baseline.

```mermaid
flowchart TB
    API["HTTP API (internal/api)\nBearer Auth · Idempotency-Key · Cursor Pagination"]
    DOM["Domain Rules (internal/domain)\nExact int64 · Double-Entry Validation · Cursor Codec"]
    STORE["PostgreSQL Store (internal/storage/postgres)"]

    subgraph Strategies["Selectable Concurrency Strategies"]
        S1["rowlock\nOrdered SELECT FOR UPDATE"]
        S2["serializable\nSSI + Bounded Retry (40001/40P01)"]
        S3["groupcommit\n4 Shards · Batch 32 · 2ms · Savepoints"]
        S4["splitting\nUp to 32 SHA-256 Account Shards"]
    end

    PG[("PostgreSQL 17\nAppend-Only Triggers · Deferred Zero-Sum\n64+64 Hash-Chained Audit Shards · SKIP LOCKED Outbox")]

    API --> DOM --> STORE --> Strategies --> PG
```

## Core Guarantees

- **Database-enforced invariants (`migrations/001_core.sql`):** Triggers block direct mutation of `accounts`, `account_shards`, `account_balances`, `ledger_transactions`, and `ledger_entries`. `DEFERRABLE INITIALLY DEFERRED` constraint triggers forbid committing unposted `DRAFT` journals and verify reservation sums.
- **Durable idempotency (`idempotency.go`):** Atomic `INSERT ... ON CONFLICT DO NOTHING` claim with canonical SHA-256 request hashing. Even business rejections (`insufficient_funds`, `overflow`, `conflict`, `expired`) are persisted via savepoint rollback so retries observe the exact original outcome.
- **Group commit locking trade-off (`idempotency.go:147-159`):** Operations whose target `account_id`s are not known prior to reading `op.Reference` (`Reverse`, `PostPending`, `VoidPending`, `Expire`) acquire the global exclusive advisory lock `(ns, 0)` to prevent lock-order inversion across concurrent group-commit batches. Narrowing this requires a safe two-step `transfer:{id}` lock protocol.
- **Keyset cursor pagination (`GET /accounts/{id}/transactions`):** Supports `?limit=1..500&before=<cursor>` ordered by `(posted_at DESC, transaction_id DESC, entry_no DESC)` and emits `X-Next-Cursor` when more entries exist (preserving 100% backward compatibility for existing `?limit=N` clients).
- **Durability assertion (`store.go:CheckDurability`):** Explicitly verifies `fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`.
- **Two-phase holds vs distributed 2PC:** Implements single-database pending-transfer holds (`Reserve` → `Post` / `Void` / `Expire`). Distributed two-phase commit (`PREPARE TRANSACTION`) is intentionally *not* implemented.
