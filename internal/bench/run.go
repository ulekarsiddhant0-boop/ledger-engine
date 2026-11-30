package bench

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/storage/strategies/broken"
	"ledger-engine/internal/workload"
	"ledger-engine/migrations"
)

// Run creates an output directory and writes one raw row per measured request.
// It retains completed case results if a later case fails or is canceled.
func Run(ctx context.Context, dsn, out string, config Config, allowBroken bool, progress func(Result)) (err error) {
	cases, err := config.cases(allowBroken)
	if err != nil {
		return err
	}
	database, err := databaseConfig(dsn, config.Connections)
	if err != nil {
		return err
	}
	admin, err := pgxpool.NewWithConfig(ctx, database)
	if err != nil {
		return err
	}
	defer admin.Close()
	summary := Summary{Version: 1, Config: config, Environment: environment(), StartedAt: time.Now().UTC(), Cases: make([]Result, 0, len(cases))}
	if err := inspectDatabase(ctx, admin, &summary.Environment); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(out), 0755); err != nil {
		return fmt.Errorf("create parent benchmark output directory: %w", err)
	}
	if err := os.Mkdir(out, 0755); err != nil {
		return fmt.Errorf("create benchmark output directory: %w", err)
	}
	defer func() {
		summary.FinishedAt = time.Now().UTC()
		if err != nil {
			summary.Failure = err.Error()
		}
		err = errors.Join(err, writeSummary(out, summary))
	}()
	file, err := os.Create(filepath.Join(out, "requests.csv"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	data, err := openRaw(file)
	if err != nil {
		return err
	}
	data.Flush()
	if err := data.Error(); err != nil {
		return err
	}
	var invalid []string
	for _, c := range cases {
		var result Result
		var raw []execution
		err := withIsolatedPool(ctx, admin, func(pool *pgxpool.Pool) error {
			var err error
			result, raw, err = runCase(ctx, pool, config, c, allowBroken)
			return err
		})
		if raw != nil {
			if writeErr := writeRaw(data, c, raw); writeErr != nil {
				return errors.Join(err, writeErr)
			}
			summary.Cases = append(summary.Cases, result)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", c.ID, err)
		}
		if !result.Correctness.OK && c.Strategy != Broken || result.Outcomes["other_error"] > 0 {
			invalid = append(invalid, c.ID)
		}
		if progress != nil {
			progress(result)
		}
	}
	summary.Complete = true
	if len(invalid) > 0 {
		return fmt.Errorf("unexpected correctness findings or request errors in %v", invalid)
	}
	return nil
}

type applyOperation func(context.Context, string, domain.Operation) (domain.Result, error)

func runCase(ctx context.Context, pool *pgxpool.Pool, config Config, c Case, allowBroken bool) (result Result, raw []execution, err error) {
	jobs, err := workload.Generate(workload.Config{Mix: c.Workload, Theta: c.Theta, Seed: config.Seed,
		Wallets: config.Wallets, Merchants: config.Merchants, Jobs: config.Jobs + config.WarmupJobs})
	if err != nil {
		return Result{}, nil, err
	}
	accounts, opening := seedAccounts(config)
	model := newReference(opening)
	var apply applyOperation
	var store *postgres.Store
	var baseline *broken.Store
	if c.Strategy == Broken {
		baseline, err = broken.Open(ctx, pool, allowBroken)
		if err != nil {
			return Result{}, nil, err
		}
		var seed []broken.SeedAccount
		for _, id := range accounts[1:] {
			seed = append(seed, broken.SeedAccount{ID: id, Opening: opening[id]})
		}
		if err := baseline.Seed(ctx, seed); err != nil {
			return Result{}, nil, err
		}
		delete(model.balances, workload.Clearing)
		apply = func(ctx context.Context, key string, operation domain.Operation) (domain.Result, error) {
			return baseline.Move(ctx, key, operation.Source, operation.Destination, operation.Amount)
		}
	} else {
		if err := migrations.Apply(ctx, pool); err != nil {
			return Result{}, nil, err
		}
		seedStrategy := postgres.Ordered
		if c.Strategy == string(postgres.Splitting) {
			seedStrategy = postgres.Splitting
		}
		seed, err := postgres.NewWithStrategy(pool, seedStrategy)
		if err != nil {
			return Result{}, nil, err
		}
		if err := seedLedger(ctx, seed, config, seedStrategy, accounts, opening, model); err != nil {
			return Result{}, nil, err
		}
		store, err = postgres.NewWithStrategy(pool, postgres.Strategy(c.Strategy))
		if err != nil {
			return Result{}, nil, err
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			err = errors.Join(err, store.Close(cleanup))
		}()
		apply = store.Apply
	}

	timeout := time.Duration(config.RequestTimeoutMS) * time.Millisecond
	warmup := make([]execution, config.WarmupJobs)
	execute(ctx, apply, jobs[:config.WarmupJobs], warmup, 0, c.Workers, timeout)
	if err := ctx.Err(); err != nil {
		return Result{}, nil, err
	}
	for _, job := range warmup {
		for _, request := range job.samples[:job.count] {
			if request.outcome == "other_error" {
				return Result{}, nil, fmt.Errorf("warmup request %s: %s", request.key, request.detail)
			}
		}
		model.record(job)
	}
	raw = make([]execution, config.Jobs)
	relationBefore, err := relationSize(ctx, pool)
	if err != nil {
		return Result{}, nil, err
	}
	statBefore := pool.Stat()
	var storeBefore postgres.Stats
	if store != nil {
		storeBefore = store.Stats()
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	elapsed := execute(ctx, apply, jobs[config.WarmupJobs:], raw, config.WarmupJobs, c.Workers, timeout)
	runtime.ReadMemStats(&after)
	result = summarize(c, raw, elapsed)
	result.Process = ProcessStats{HeapBytesBefore: before.HeapAlloc, HeapBytesAfter: after.HeapAlloc,
		AllocatedBytes: after.TotalAlloc - before.TotalAlloc, GCCycles: after.NumGC - before.NumGC,
		GCPauseNS: after.PauseTotalNs - before.PauseTotalNs}
	statAfter := pool.Stat()
	relationAfter, err := relationSize(ctx, pool)
	if err != nil {
		return result, raw, err
	}
	result.DB = DatabaseStats{Acquisitions: statAfter.AcquireCount() - statBefore.AcquireCount(),
		AcquisitionNS:        (statAfter.AcquireDuration() - statBefore.AcquireDuration()).Nanoseconds(),
		EmptyAcquisitions:    statAfter.EmptyAcquireCount() - statBefore.EmptyAcquireCount(),
		CanceledAcquisitions: statAfter.CanceledAcquireCount() - statBefore.CanceledAcquireCount(),
		RelationBytesBefore:  relationBefore, RelationBytesAfter: relationAfter}
	if store != nil {
		addStoreStats(&result.DB, c.Strategy, storeBefore, store.Stats())
	}
	for _, job := range raw {
		model.record(job)
	}
	result.Correctness, err = model.verify(ctx, pool, baseline)
	for _, job := range raw {
		for _, request := range job.samples[:job.count] {
			if request.outcome == "other_error" && len(result.Correctness.Issues) < 50 {
				result.Correctness.Issues = append(result.Correctness.Issues, fmt.Sprintf("request %s: %s", request.key, request.detail))
			}
		}
	}
	return result, raw, err
}

func seedAccounts(config Config) ([]string, map[string]int64) {
	// A single account could receive every debit. Fund even that worst case
	// so skew and scheduling do not change the available-funds workload.
	balance := int64(config.Jobs+config.WarmupJobs+1) * (workload.MaxAmount + 1)
	accounts := []string{workload.Clearing}
	for rank := range config.Wallets {
		accounts = append(accounts, workload.Wallet(rank))
	}
	for rank := range config.Merchants {
		accounts = append(accounts, workload.Merchant(rank))
	}
	opening := make(map[string]int64, len(accounts))
	opening[workload.Clearing] = int64(len(accounts)-1) * balance
	for _, id := range accounts[1:] {
		opening[id] = balance
	}
	return accounts, opening
}

func seedLedger(ctx context.Context, store *postgres.Store, config Config, strategy postgres.Strategy,
	accounts []string, opening map[string]int64, model *reference) error {
	for index, id := range accounts {
		kind, shards := domain.Wallet, 1
		switch {
		case index == 0:
			kind = domain.System
		case index > config.Wallets:
			kind = domain.Merchant
			if strategy == postgres.Splitting {
				shards = config.Shards
			}
		}
		if _, err := store.CreateAccount(ctx, "seed.account."+id, domain.AccountSpec{ID: id, Kind: kind, Currency: workload.Currency, Shards: shards}); err != nil {
			return fmt.Errorf("seed account %s: %w", id, err)
		}
	}
	for start := 1; start < len(accounts); start += domain.MaxEntries - 1 {
		end := min(len(accounts), start+domain.MaxEntries-1)
		entries := make([]domain.Entry, 1, 1+end-start)
		entries[0] = domain.Entry{AccountID: workload.Clearing, Currency: workload.Currency, Side: domain.Debit}
		for _, id := range accounts[start:end] {
			entries[0].Amount += opening[id]
			entries = append(entries, domain.Entry{AccountID: id, Currency: workload.Currency, Side: domain.Credit, Amount: opening[id]})
		}
		result, err := store.Apply(ctx, "seed.journal."+strconv.Itoa(start), domain.Operation{Kind: domain.Journal, Entries: entries})
		if err != nil {
			return fmt.Errorf("seed journal: %w", err)
		}
		model.addTransaction(result.TransactionID)
	}
	return nil
}

func execute(ctx context.Context, apply applyOperation, jobs []workload.Job, results []execution,
	offset, workers int, timeout time.Duration) time.Duration {
	start := make(chan struct{})
	var work sync.WaitGroup
	workers = min(workers, len(jobs))
	for worker := range workers {
		work.Go(func() {
			<-start
			for index := worker; index < len(jobs) && ctx.Err() == nil; index += workers {
				results[index] = executeJob(ctx, apply, jobs[index], offset+index, timeout)
			}
		})
	}
	began := time.Now()
	close(start)
	work.Wait()
	return time.Since(began)
}

func executeJob(ctx context.Context, apply applyOperation, job workload.Job, sequence int, timeout time.Duration) execution {
	result := execution{sequence: sequence, count: 1}
	key := "job." + strconv.Itoa(sequence)
	result.samples[0] = measure(ctx, apply, key, job.First, timeout)
	first := result.samples[0]
	if first.outcome != "ok" {
		return result
	}
	if job.Replay {
		result.samples[1] = measure(ctx, apply, key, job.First, timeout)
		result.count++
	} else if job.Follow != "" {
		reference := first.result.TransactionID
		if job.Follow == domain.PostPending || job.Follow == domain.VoidPending {
			if first.result.Transfer != nil {
				reference = first.result.Transfer.ID
			}
		}
		result.samples[1] = measure(ctx, apply, key+".follow", domain.Operation{Kind: job.Follow, Reference: reference}, timeout)
		result.count++
	}
	return result
}

func measure(ctx context.Context, apply applyOperation, key string, operation domain.Operation, timeout time.Duration) sample {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	result, err := apply(ctx, key, operation)
	measured := sample{key: key, operation: operation, result: result, latency: time.Since(start), outcome: outcome(err)}
	if measured.outcome == "other_error" {
		measured.detail = err.Error()
	}
	return measured
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, domain.ErrBusy):
		return "busy"
	case errors.Is(err, domain.ErrInsufficientFunds):
		return "insufficient_funds"
	case errors.Is(err, domain.ErrConflict):
		return "conflict"
	case errors.Is(err, domain.ErrInvalid):
		return "invalid"
	case errors.Is(err, domain.ErrInvalidState):
		return "invalid_state"
	case errors.Is(err, domain.ErrOverflow):
		return "overflow"
	case errors.Is(err, domain.ErrNotFound):
		return "not_found"
	case errors.Is(err, domain.ErrExpired):
		return "expired"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "other_error"
	}
}

func summarize(c Case, jobs []execution, elapsed time.Duration) Result {
	result := Result{Case: c, ElapsedNS: elapsed.Nanoseconds(), Outcomes: make(map[string]int), Operations: make(map[string]int)}
	latencies := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		for _, request := range job.samples[:job.count] {
			result.Outcomes[request.outcome]++
			result.Operations[string(request.operation.Kind)]++
			latencies = append(latencies, request.latency.Nanoseconds())
		}
	}
	result.Requests = len(latencies)
	result.Successes = result.Outcomes["ok"]
	if elapsed > 0 {
		result.RequestsPerSecond = float64(result.Requests) / elapsed.Seconds()
		result.SuccessesPerSecond = float64(result.Successes) / elapsed.Seconds()
	}
	if len(latencies) > 0 {
		slices.Sort(latencies)
		quantile := func(percentile int) int64 { return latencies[(len(latencies)*percentile+99)/100-1] }
		result.LatencyNS = Latency{P50: quantile(50), P95: quantile(95), P99: quantile(99), Max: latencies[len(latencies)-1]}
	}
	return result
}

func relationSize(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var bytes int64
	err := pool.QueryRow(ctx, `SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relkind = 'r'`).Scan(&bytes)
	return bytes, err
}

func addStoreStats(db *DatabaseStats, strategy string, before, after postgres.Stats) {
	difference := func(a, b uint64) *uint64 { delta := b - a; return &delta }
	db.Transactions = difference(before.DBTransactions, after.DBTransactions)
	db.TransactionNS = difference(before.DBTransactionNanos, after.DBTransactionNanos)
	db.LockNS = difference(before.LockNanos, after.LockNanos)
	db.Deadlocks = difference(before.Deadlocks, after.Deadlocks)
	if strategy == string(postgres.Serializable) {
		db.SerializationRetries = difference(before.SerializationRetries, after.SerializationRetries)
		db.DeadlockRetries = difference(before.DeadlockRetries, after.DeadlockRetries)
		db.RetryExhausted = difference(before.RetryExhausted, after.RetryExhausted)
	}
	if strategy == string(postgres.GroupCommit) {
		db.GroupBatches = difference(before.GroupBatches, after.GroupBatches)
		db.GroupRequests = difference(before.GroupRequests, after.GroupRequests)
		db.GroupQueueNS = difference(before.QueueNanos, after.QueueNanos)
		db.GroupCommitNS = difference(before.GroupCommitNanos, after.GroupCommitNanos)
	}
}
