# Hot-account contention in a PostgreSQL ledger

This study measures how contention affects the latency, throughput, and correctness of a double-entry ledger. It compares four implementations of the same financial contract and includes an intentionally incorrect READ COMMITTED baseline to show how committed requests can diverge from materialized balances. The workloads use synthetic USD in integer minor units.

## Strategies

| Strategy | Concurrency control | Expected source of contention |
| --- | --- | --- |
| `rowlock` | READ COMMITTED with physical balance rows locked in stable account order. | Requests that share a hot account queue for the same balance row. |
| `serializable` | PostgreSQL SERIALIZABLE with bounded retries for serialization failures and deadlocks. | Conflicting updates can roll back and consume retry capacity. |
| `groupcommit` | Bounded worker queues, advisory locks for account sets, and per-request savepoints within a synchronously committed batch. | Batching can amortize commits. Queue and batch wait contribute to request latency. |
| `splitting` | Deterministic credit routing to physical merchant shards and ordered authorization across shards for debits. | Concentrated credits can spread across rows. Payouts lock the shards of their source merchant. |
| `broken` | READ COMMITTED with unlocked reads followed by writes of the computed balances. | Concurrent requests can overwrite an earlier balance update while both movements remain in the journal. |

Each correct strategy writes the financial effect, idempotency response, audit event, and outbox record within the same database transaction for a fresh successful operation. The experimental baseline uses its own movement journal and balance tables. The command requires explicit opt-in and validates the disposable database and schema before it creates those tables. Its throughput reflects that reduced write path. [PostgreSQL stores](../internal/storage/postgres) · [Experimental baseline](../internal/storage/strategies/broken/store.go)

## Workloads

The generator uses a fixed PCG seed. Wallets are selected uniformly. Merchant rank $r$ has a probability proportional to $r^{-\theta}$, normalized over the finite set of merchants with ranks starting at one. A value of zero is uniform and larger values concentrate traffic on the highest-ranked merchants. Amounts are sampled uniformly from 1 to 100 minor units. The three workload families use the same seeded account balances for each comparable case. [Workload generator](../internal/workload/workload.go) · [Finite Zipf sampler](../internal/workload/zipf.go)

| Workload | Sequence | Purpose |
| --- | --- | --- |
| Transfers | Wallet sends to a ranked merchant. | Vary the concentration of merchant credits. |
| Payouts | Ranked merchant sends to a wallet. | Put the concentrated access on merchant debit authorization. |
| Mixed | Transfer, deposit, withdrawal, three-entry journal, pending post or void, reversal, or replay. | Exercise financial paths with different locking and lifecycle work. |

The mixed job probabilities are 40% plain transfer, 15% deposit, 10% withdrawal, 10% journal, 10% reserve then post, 5% reserve then void, 5% transfer then reversal, and 5% transfer then replay. A dependent request runs on the same worker immediately after the first request succeeds. A job can therefore produce more than one measured request.

## Experimental design

The local configuration defines 96 cases over one and eight concurrent workers, with two repeats per condition. Each case uses 12 wallets, eight merchants, 12 warmup jobs, and 50 measured jobs. Transfers use skews of 0, 0.9, and 1.1. Payouts and mixed cases use 1.1. The pool limit is 12 connections and the splitting strategy uses eight physical shards per merchant. The experimental baseline runs on the transfer and payout workloads. [Local study configuration](../benchmarks/local-study.json)

The runner creates and later drops a fresh schema in a dedicated benchmark database for each case. It verifies `fsync=on` and uses `synchronous_commit=on` for every connection. Opening balances can cover the full generated debit load on any one account, so a change in skew keeps funds availability comparable. Shared workload parameters and the fixed seed preserve the same job sequence across strategies and repeats. Worker scheduling determines the order in which concurrent requests reach PostgreSQL. Warmup requests change the ledger state before measurement begins. [Benchmark runner](../internal/bench/run.go) · [Database isolation](../internal/bench/database.go)

## Measurement and verification

The benchmark calls the storage entry point directly. Measured request latency covers the call through its return, including any commit, retry, or internal queue time. Throughput uses the measured phase wall time and reports both all requests per second and successful responses per second. Success includes idempotent replays. Per-case p50, p95, p99, and maximum summarize all measured request latencies using nearest-rank percentiles. [Measurement code](../internal/bench/run.go)

`requests.csv` records a row for each measured request. `summary.json` records case parameters, throughput, latency, outcomes, correctness, Go allocation and garbage collection statistics, database pool pressure, and relation sizes. The correct stores expose transaction and lock timing counters. SERIALIZABLE adds retry counters and group commit adds queue and commit counters. These timings reflect instrumented application activity and each metric's scope depends on the strategy. [Raw result format](../internal/bench/results.go)

Each correct case is reconciled against its journal and reservations in a read-only PostgreSQL snapshot. The runner also reconstructs posted and reserved balances from the seed and acknowledged operations without using the posting planner, then compares balances and committed transaction IDs. The experimental baseline compares its balance projection with its movement journal and uses the same acknowledgement-based reference check. Independent integration tests exercise insufficient funds, concurrent duplicate requests, pending lifecycle races, and process termination around commit. [Benchmark reference model](../internal/bench/reference.go) · [Verification log](../PROGRESS.md)

## Results

The run completed 96 cases in 16 minutes and 47 seconds on Windows amd64 with eight logical CPUs, Go 1.27.4, and PostgreSQL 17.12. PostgreSQL reported `fsync`, `synchronous_commit`, and `full_page_writes` enabled. [Case summary and run environment](../benchmarks/results/2026-11-30-windows/summary.json)

All 80 cases using the four ledger strategies passed both reconciliation and the reference-model comparison. The raw records contain 4,927 successes and 61 `busy` outcomes across 4,988 measured requests. All 61 busy responses came from SERIALIZABLE with eight workers. The highest error count in one case was 22 of 58 requests in an eight-worker mixed run. [Raw request CSV](../benchmarks/results/2026-11-30-windows/requests.csv)

The table shows the median successful requests per second across the two repeats for skew 1.1 and eight workers. Success in the mixed workload includes replay responses.

| Workload | Row lock | SERIALIZABLE | Group commit | Splitting |
| --- | ---: | ---: | ---: | ---: |
| Transfers | 122.16 | 97.35 | 97.88 | 160.97 |
| Payouts | 70.02 | 97.03 | 74.22 | 71.69 |
| Mixed | 90.57 | 40.98 | 59.79 | 103.73 |

With concentrated credits, splitting recorded 136.5–185.4 successful transfers per second across the two repeats. Row locking recorded 117.6–126.7. When the hot merchant funded payouts, the splitting and row-lock medians were close. The two SERIALIZABLE payout repeats each acknowledged 44 of 50 attempts, with busy responses accounting for the other six in each repeat. The short runs support a comparison under these conditions, and the variation across repeats limits broader rankings. [Transfer throughput](../benchmarks/results/2026-11-30-windows/plots/throughput-transfers.png) · [Payout throughput](../benchmarks/results/2026-11-30-windows/plots/throughput-payouts.png) · [Mixed throughput](../benchmarks/results/2026-11-30-windows/plots/throughput-mixed.png)

The broken baseline returned success on all 800 of its measured requests. Every eight-worker repeat reported projection mismatches, yielding 84 reconciliation findings and 84 corresponding reference-model mismatches across eight cases. All eight single-worker baseline cases reconciled cleanly. For example, the first uniform eight-worker transfer repeat showed merchant `merchant.0` with 6,565 minor units in the projection against 6,696 in the reference. [Case summary](../benchmarks/results/2026-11-30-windows/summary.json)

The charts also show observed latency ranges, error and retry counts, and resource measurements. [Plot directory](../benchmarks/results/2026-11-30-windows/plots)

## Limits

- The local run measures short, closed-loop workloads on one host. Its repeat ranges describe the runs observed under those conditions. Small samples make p99 sensitive to individual requests, especially in cells with 50 measured requests.
- Job sequences are repeatable, while database scheduling, caches, operating system activity, and storage timing can vary. HTTP handling, network hops to a remote database, outbox delivery, and long-lived ledger growth are outside the measured interval.
- The local study uses enough funding to focus on contention. Separate integration tests exercise insufficient funds, overdraft boundaries, and competing terminal transfer operations.
- The broader 216-case matrix remains unexecuted. It defines 1,000 measured jobs and 100 warmup jobs per case, 64 wallets and 32 merchants, three repeats, and a 32-worker condition. [Full matrix configuration](../benchmarks/matrix.json)
