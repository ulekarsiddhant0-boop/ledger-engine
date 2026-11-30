# Ledger Engine development

- Keep the accounting domain independent of pgx, PostgreSQL, and HTTP. Share one financial contract across the four correct strategies.
- Use signed 64-bit minor units, explicit normal balances, checked operations, and balanced postings per currency. Preserve posted transactions and entries.
- Write financial effects, idempotency results, and their durable event records in one PostgreSQL transaction. Acknowledge success after the database commits.
- Lock physical balance rows in stable order. Keep experimental broken behavior behind an explicit disposable-database boundary.
- Run focused tests after each milestone. Use isolated PostgreSQL databases for integration, concurrency, crash, and benchmark workloads. Run formatting, tests, race detection, vet, and build before delivery.
- Record commands and observed outputs in PROGRESS.md. Benchmark claims must trace to raw measurements. Never push without explicit permission.

