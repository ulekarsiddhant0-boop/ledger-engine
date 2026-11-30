package postgres

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/testdb"
)

const crashExitCode = 86

var crashTransfer = domain.Operation{Kind: domain.Move, Source: "payer", Destination: "payee", Amount: 30}

func TestCommitCrashRecovery(t *testing.T) {
	for _, stage := range []crashStage{duringExecution, beforeCommit, afterCommit} {
		t.Run(string(stage), func(t *testing.T) {
			pool := testdb.Open(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			var schema string
			if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
				t.Fatal(err)
			}
			store := New(pool)
			for id, kind := range map[string]domain.AccountKind{
				"clearing": domain.System, "payer": domain.Wallet, "payee": domain.Wallet,
			} {
				if _, err := store.CreateAccount(ctx, "create-"+id, domain.AccountSpec{ID: id, Kind: kind, Currency: "USD"}); err != nil {
					t.Fatal(err)
				}
			}
			deposit := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "payer", Amount: 100}
			if _, err := store.Apply(ctx, "fund-payer", deposit); err != nil {
				t.Fatal(err)
			}

			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			child := exec.CommandContext(ctx, binary, "-test.run=^TestCrashProcess$")
			child.Env = append(os.Environ(), "LEDGER_TEST_CRASH_STAGE="+string(stage), "LEDGER_TEST_CRASH_SCHEMA="+schema)
			output, err := child.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != crashExitCode {
				t.Fatalf("crash child at %s: %v\n%s", stage, err, output)
			}

			beforeRetry, err := store.Balance(ctx, "payee")
			if err != nil {
				t.Fatal(err)
			}
			wasCommitted := stage == afterCommit
			var expected int64
			if wasCommitted {
				expected = 30
			}
			if beforeRetry.Posted != expected {
				t.Fatalf("pre-retry balance=%d, want %d", beforeRetry.Posted, expected)
			}
			result, err := New(pool).Apply(ctx, "crash-move", crashTransfer)
			if err != nil || result.Replayed != wasCommitted || result.Transfer == nil {
				t.Fatalf("retry after crash: %+v, %v", result, err)
			}
			afterRetry, err := store.Balance(ctx, "payee")
			if err != nil || afterRetry.Posted != 30 {
				t.Fatalf("retry balance: %+v, %v", afterRetry, err)
			}
			history, err := store.History(ctx, "payee", 20)
			if err != nil || len(history) != 1 || history[0].TransactionID != result.TransactionID {
				t.Fatalf("retry history: %+v, %v", history, err)
			}
		})
	}
}

func TestCrashProcess(t *testing.T) {
	crash := crashStage(os.Getenv("LEDGER_TEST_CRASH_STAGE"))
	if crash == "" {
		t.Skip("subprocess helper")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	config, err := pgxpool.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	if err != nil || !strings.HasSuffix(config.ConnConfig.Database, "_test") {
		t.Fatal("invalid test database")
	}
	schema := os.Getenv("LEDGER_TEST_CRASH_SCHEMA")
	if !strings.HasPrefix(schema, "t_") || !domain.ValidID(schema) {
		t.Fatal("invalid generated crash test schema")
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	store := New(pool)
	store.crashHook = func(stage crashStage) {
		if stage == crash {
			os.Exit(crashExitCode)
		}
	}
	if _, err := store.Apply(ctx, "crash-move", crashTransfer); err != nil {
		t.Fatal(err)
	}
	t.Fatalf("crash hook %q was not reached", crash)
}
