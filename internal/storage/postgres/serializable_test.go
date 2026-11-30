package postgres_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestSerializableRetriesWholeTransaction(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := newSerializableFixture(t, pool)
	installSerializableProbe(t, pool, 1)

	op := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "wallet", Amount: 41}
	first := post(t, ctx, store, "retry-once", op)
	replay := post(t, ctx, store, "retry-once", op)
	if first.TransactionID == "" || first.Replayed || !replay.Replayed || replay.TransactionID != first.TransactionID {
		t.Fatalf("initial result %+v, replay %+v", first, replay)
	}
	if attempts := serializableAttempts(t, pool); attempts != 2 {
		t.Errorf("journal attempts = %d, want 2", attempts)
	}
	stats := store.Stats()
	if stats.SerializationRetries != 1 || stats.Deadlocks != 0 || stats.RetryExhausted != 0 {
		t.Errorf("unexpected retry statistics: %+v", stats)
	}
	assertPosted(t, ctx, store, "wallet", 41)
	assertPosted(t, ctx, store, "clearing", 41)
	history, err := store.History(ctx, "wallet", 5)
	if err != nil || len(history) != 1 || history[0].TransactionID != first.TransactionID {
		t.Fatalf("history after retry = %+v, %v", history, err)
	}
}

func TestSerializableStopsAfterRetryBudget(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := newSerializableFixture(t, pool)
	const injectedFailures = 100
	installSerializableProbe(t, pool, injectedFailures)

	const key = "retry-exhaustion"
	op := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "wallet", Amount: 41}
	if result, err := store.Apply(ctx, key, op); !errors.Is(err, domain.ErrBusy) {
		t.Fatalf("expected retry exhaustion to return a busy error: %+v, %v", result, err)
	}
	stats := store.Stats()
	if stats.RetryExhausted != 1 || stats.SerializationRetries == 0 || stats.Deadlocks != 0 {
		t.Errorf("unexpected exhaustion statistics: %+v", stats)
	}
	if attempts := serializableAttempts(t, pool); attempts <= 1 || attempts >= injectedFailures || uint64(attempts) != stats.SerializationRetries+1 {
		t.Errorf("journal attempts = %d, want %d counted retries plus the first attempt within the retry budget", attempts, stats.SerializationRetries)
	}
	assertPosted(t, ctx, store, "wallet", 0)
	assertPosted(t, ctx, store, "clearing", 0)
	var journals, claims int
	err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM ledger_transactions),
		(SELECT count(*) FROM idempotency_keys WHERE key=$1)`, key).Scan(&journals, &claims)
	if err != nil || journals != 0 || claims != 0 {
		t.Fatalf("durable records after abort: %d journal and %d claims, %v", journals, claims, err)
	}
	if _, err := pool.Exec(ctx, `DROP TRIGGER test_serializable_probe ON ledger_transactions`); err != nil {
		t.Fatal(err)
	}
	committed := post(t, ctx, store, key, op)
	if committed.Replayed {
		t.Fatalf("failure exhaustion persisted a response: %+v", committed)
	}
	assertPosted(t, ctx, store, "wallet", 41)
}

func newSerializableFixture(t *testing.T, pool *pgxpool.Pool) *postgres.Store {
	t.Helper()
	store, err := postgres.NewWithStrategy(pool, postgres.Serializable)
	if err != nil {
		t.Fatal(err)
	}
	createUSDAccount(t, t.Context(), store, "clearing", domain.System)
	createUSDAccount(t, t.Context(), store, "wallet", domain.Wallet)
	return store
}

func installSerializableProbe(t *testing.T, pool *pgxpool.Pool, failures int) {
	t.Helper()
	_, err := pool.Exec(t.Context(), fmt.Sprintf(`
		CREATE SEQUENCE test_serializable_attempts;
		CREATE FUNCTION test_serializable_probe() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF current_setting('transaction_isolation') <> 'serializable' THEN
				RAISE EXCEPTION 'expected a SERIALIZABLE transaction';
			END IF;
			IF nextval('test_serializable_attempts') <= %d THEN
				RAISE EXCEPTION 'injected serialization failure' USING ERRCODE = '40001';
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER test_serializable_probe BEFORE INSERT ON ledger_transactions
		FOR EACH ROW EXECUTE FUNCTION test_serializable_probe();`, failures))
	if err != nil {
		t.Fatal(err)
	}
}

func serializableAttempts(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var attempts int
	if err := pool.QueryRow(t.Context(), `SELECT last_value FROM test_serializable_attempts`).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	return attempts
}
