# Security — Ledger Engine

## Implemented Controls

- **Authentication & authorization (`internal/api/http.go`):** Separate `client` and `administrator` bearer tokens (minimum 16 printable chars, distinct), hashed via SHA-256 and verified in constant time (`subtle.ConstantTimeCompare`). System/fee/settlement account creation, deposits, withdrawals, reversals, audit verify, reconcile, and metrics require `administrator`.
- **Database role separation (`scripts/Grant-LedgerRoles.sql`):** Restricts application roles to least-privilege SQL grants.
- **Audit integrity (`internal/storage/postgres/audit.go`, `migrations/004_audit.sql`):** 64 hash-chained audit shards (+64 worker shards for `groupcommit`). Statement-level triggers block `UPDATE`, `DELETE`, and `TRUNCATE` on `audit_events`.
- **Input safety:** Parameterized `pgx` queries throughout; strict request timeout, body limits, `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, `X-Request-ID`, and cursor validation (`domain.DecodeHistoryCursor`).
- **Broken baseline isolation:** Intentionally unsafe `broken` strategy is strictly gated behind `allowBroken=true`, generated schema regex `^[tb]_[a-z2-7]{26,48}$`, and `_test`/`ledger_bench` DB name checks.

## Known Operational Gaps (Must Address Before Production)

1. **TLS termination:** Built-in Go HTTP server serves plaintext; deploy behind a TLS-terminating reverse proxy.
2. **Static bearer tokens:** Tokens come from env vars with no automated rotation, JWT/mTLS, or per-client revocation.
3. **Audit head anchoring:** `audit_chain_heads` is not blocked from `UPDATE/DELETE` by triggers because writers advance heads; anchor exported head hashes externally (e.g., S3 Object Lock / immutable log) and verify with `cmd/audit verify-file`.
4. **Synthetic funds only:** Not audited or certified for real money movement or PCI/regulatory compliance.
