package bench

import (
	"context"
	"strings"
	"testing"
	"time"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/testdb"
	"ledger-engine/internal/workload"
)

func testConfig() Config {
	return Config{Version: 1, Seed: 20261130, Wallets: 8, Merchants: 4, Jobs: 120, WarmupJobs: 8,
		Repeats: 1, Connections: 4, Shards: 4, RequestTimeoutMS: 10000,
		Groups: []Group{{Workload: workload.Transfers, Strategies: []string{"rowlock", Broken}, Theta: []float64{0, 0.9, 1.1}, Workers: []int{1, 4}}}}
}

func TestBenchmarkIsolationBoundaries(t *testing.T) {
	for _, dsn := range []string{"", "postgres://localhost/ledger_dev", "postgres://localhost/ledger_test"} {
		if _, err := databaseConfig(dsn, 4); err == nil {
			t.Fatal("accepted a nonbenchmark connection")
		}
	}
	config, err := databaseConfig("postgres://localhost/ledger_bench_local?search_path=public&synchronous_commit=off", 4)
	if err != nil {
		t.Fatal(err)
	}
	params := config.ConnConfig.RuntimeParams
	if params["search_path"] != "pg_catalog" || params["synchronous_commit"] != "on" {
		t.Fatalf("unexpected connection parameters: %v", params)
	}
	cfg := testConfig()
	if _, err := cfg.cases(false); err == nil {
		t.Fatal("accepted broken strategy without explicit enablement")
	}
	cases, err := cfg.cases(true)
	if err != nil || len(cases) != 12 {
		t.Fatalf("benchmark expansion: %d cases, %v", len(cases), err)
	}
	if _, err := ReadConfig(strings.NewReader(`{"unknown": true}`)); err == nil {
		t.Fatal("accepted unknown configuration")
	}
}

func TestBenchmarkCorrectnessReference(t *testing.T) {
	for _, strategy := range []string{"rowlock", "serializable", "groupcommit", "splitting", Broken} {
		t.Run(strategy, func(t *testing.T) {
			pool := testdb.Open(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			config := testConfig()
			c := Case{ID: strategy, Strategy: strategy, Workload: workload.Mixed, Theta: 1.1, Workers: 4, Repeat: 1}
			if strategy == Broken {
				c.Workload, c.Workers = workload.Transfers, 1
			}
			result, raw, err := runCase(ctx, pool, config, c, strategy == Broken)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) != config.Jobs || result.Requests < config.Jobs || result.Successes == 0 ||
				!result.Correctness.OK || result.Outcomes["other_error"] != 0 {
				t.Fatalf("unexpected benchmark result: %+v", result)
			}
			if strategy != Broken {
				for _, kind := range []domain.OperationKind{domain.Deposit, domain.Withdrawal, domain.Move, domain.Journal,
					domain.Reserve, domain.PostPending, domain.VoidPending, domain.Reverse} {
					if result.Operations[string(kind)] == 0 {
						t.Fatalf("no %s operation measured: %v", kind, result.Operations)
					}
				}
			}
		})
	}
}
