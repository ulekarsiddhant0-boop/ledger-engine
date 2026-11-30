package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/outbox"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestFinancialOutboxIsAtomicAndIdempotent(t *testing.T) {
	for _, strategy := range []postgres.Strategy{postgres.Ordered, postgres.Serializable, postgres.GroupCommit, postgres.Splitting} {
		t.Run(string(strategy), func(t *testing.T) {
			ctx := t.Context()
			pool := testdb.Open(t)
			store, err := postgres.NewWithStrategy(pool, strategy)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := store.Close(closeCtx); err != nil {
					t.Error(err)
				}
			})
			for id, kind := range map[string]domain.AccountKind{
				"clearing": domain.System, "payer": domain.Wallet, "payee": domain.Wallet,
			} {
				if _, err := store.CreateAccount(ctx, "create-"+id, domain.AccountSpec{ID: id, Kind: kind, Currency: "USD"}); err != nil {
					t.Fatal(err)
				}
			}
			deposit := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "payer", Amount: 100}
			if _, err := store.Apply(ctx, "deposit", deposit); err != nil {
				t.Fatal(err)
			}
			exec(t, pool, `CREATE FUNCTION reject_transfer_event() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'injected outbox insert failure' USING ERRCODE = '23505'; END $$;
			CREATE TRIGGER reject_transfer_event BEFORE INSERT ON outbox_events FOR EACH ROW
			WHEN (NEW.event_type = 'ledger.transfer') EXECUTE FUNCTION reject_transfer_event()`)
			move := domain.Operation{Kind: domain.Move, Source: "payer", Destination: "payee", Amount: 30}
			if _, err := store.Apply(ctx, "move", move); err == nil {
				t.Fatal("transfer committed despite an outbox insert failure")
			}
			checkCount(t, pool, `SELECT count(*) FROM outbox_events`, 1)
			checkCount(t, pool, `SELECT count(*) FROM ledger_transactions`, 1)
			checkCount(t, pool, `SELECT count(*) FROM idempotency_keys WHERE scope = 'financial' AND key = 'move'`, 0)
			balance, err := store.Balance(ctx, "payee")
			if err != nil || balance.Posted != 0 {
				t.Fatalf("payee balance after rollback = %+v, %v", balance, err)
			}
			exec(t, pool, `DROP TRIGGER reject_transfer_event ON outbox_events`)
			result, err := store.Apply(ctx, "move", move)
			if err != nil || result.Replayed || result.Transfer == nil {
				t.Fatalf("transfer after rollback = %+v, %v", result, err)
			}
			replayed, err := store.Apply(ctx, "move", move)
			if err != nil || !replayed.Replayed || replayed.TransactionID != result.TransactionID {
				t.Fatalf("transfer replay = %+v, %v", replayed, err)
			}
			checkCount(t, pool, `SELECT count(*) FROM outbox_events WHERE event_type = 'ledger.transfer'
				AND aggregate_type = 'transfer' AND aggregate_id = $1 AND ledger_transaction_id = $2
				AND payload->>'version' = '1' AND payload#>>'{result,transaction_id}' = $2`,
				1, result.Transfer.ID, result.TransactionID)
			move.Amount = 100
			if _, err := store.Apply(ctx, "overdraw", move); !errors.Is(err, domain.ErrInsufficientFunds) {
				t.Fatalf("overdraw error = %v", err)
			}
			checkCount(t, pool, `SELECT count(*) FROM outbox_events`, 2)
		})
	}
}

func TestClaimsAreDisjointAndFenced(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	queue := newQueue(t, pool, outbox.Options{MaxAttempts: 2})
	const workers, batch = 8, 3
	seedEvents(t, pool, workers*batch)
	type outcome struct {
		claims []outbox.Delivery
		err    error
	}
	start := make(chan struct{})
	results := make(chan outcome, workers)
	for range workers {
		go func() {
			<-start
			claims, err := queue.Claim(ctx, batch)
			results <- outcome{claims, err}
		}()
	}
	close(start)
	claimed := make(map[string]outbox.Delivery)
	for range workers {
		result := <-results
		if result.err != nil || len(result.claims) != batch {
			t.Fatalf("concurrent claim = %v, %v", result.claims, result.err)
		}
		for _, delivery := range result.claims {
			if _, found := claimed[delivery.ID]; found || delivery.LeaseToken == "" || delivery.Attempts != 1 {
				t.Fatalf("invalid or duplicate lease: %+v", delivery)
			}
			claimed[delivery.ID] = delivery
		}
	}
	var expired outbox.Delivery
	for _, delivery := range claimed {
		if expired.ID == "" {
			expired = delivery
			continue
		}
		if err := queue.Acknowledge(ctx, delivery); err != nil {
			t.Fatal(err)
		}
	}
	assertEmpty(t, queue)
	forceLeaseExpiry(t, pool, expired.ID)
	if err := queue.Acknowledge(ctx, expired); !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("acknowledgement after expiration = %v", err)
	}
	redelivery := claimOne(t, queue)
	if redelivery.ID != expired.ID || redelivery.LeaseToken == expired.LeaseToken || redelivery.Attempts != 2 {
		t.Fatalf("unfenced redelivery = %+v, initial lease = %+v", redelivery, expired)
	}
	if err := queue.Retry(ctx, expired, errors.New("stale worker")); !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("stale retry after reclaim = %v", err)
	}
	forceLeaseExpiry(t, pool, expired.ID)
	assertEmpty(t, queue)
	checkCount(t, pool, `SELECT count(*) FROM outbox_events WHERE id = $1 AND failed_at IS NOT NULL
		AND leased_until IS NULL AND last_error = 'lease expired on final attempt'`, 1, expired.ID)
}

func TestRetryDelaysAndExhaustsDelivery(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	queue := newQueue(t, pool, outbox.Options{MaxAttempts: 2, RetryBase: time.Minute})
	seedEvents(t, pool, 1)
	first := claimOne(t, queue)
	if err := queue.Retry(ctx, first, errors.New("delivery failed")); err != nil {
		t.Fatal(err)
	}
	assertEmpty(t, queue)
	checkCount(t, pool, `SELECT count(*) FROM outbox_events WHERE id = $1 AND attempts = 1
		AND available_at > clock_timestamp() AND lease_token IS NULL AND last_error = 'delivery failed'`, 1, first.ID)
	exec(t, pool, `UPDATE outbox_events SET available_at = clock_timestamp() WHERE id = $1`, first.ID)
	last := claimOne(t, queue)
	if last.ID != first.ID || last.Attempts != 2 {
		t.Fatalf("retry result = %+v", last)
	}
	if err := queue.Retry(ctx, last, errors.New("still failed")); err != nil {
		t.Fatal(err)
	}
	assertEmpty(t, queue)
	checkCount(t, pool, `SELECT count(*) FROM outbox_events WHERE id = $1 AND failed_at IS NOT NULL
		AND lease_token IS NULL AND last_error = 'still failed'`, 1, first.ID)
}

func TestConsumerRetriesWithoutRepeatingCommittedEffect(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	queue := newQueue(t, pool, outbox.Options{})
	seedEvents(t, pool, 1)
	const consumer = "ledger-sample"
	exec(t, pool, `CREATE FUNCTION reject_outbox_update() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN RAISE EXCEPTION 'injected outbox write failure'; END $$;
	CREATE TRIGGER reject_sample_effect BEFORE INSERT ON outbox_sample_counts FOR EACH ROW
	EXECUTE FUNCTION reject_outbox_update()`)
	if count, err := queue.RunSampleBatch(ctx, 1); err == nil || count != 0 {
		t.Fatalf("batch with injected consumer error = %d, %v", count, err)
	}
	checkCount(t, pool, `SELECT count(*) FROM outbox_inbox WHERE consumer = $1`, 0, consumer)
	checkCount(t, pool, `SELECT count(*) FROM outbox_events WHERE attempts = 1 AND last_error IS NOT NULL`, 1)
	exec(t, pool, `DROP TRIGGER reject_sample_effect ON outbox_sample_counts;
	CREATE TRIGGER reject_acknowledgement BEFORE UPDATE ON outbox_events FOR EACH ROW
	WHEN (NEW.published_at IS NOT NULL) EXECUTE FUNCTION reject_outbox_update();
	UPDATE outbox_events SET available_at = clock_timestamp()`)
	if count, err := queue.RunSampleBatch(ctx, 1); err == nil || count != 0 {
		t.Fatalf("batch with injected acknowledgement error = %d, %v", count, err)
	}
	checkCount(t, pool, `SELECT count(*) FROM outbox_inbox WHERE consumer = $1`, 1, consumer)
	checkCount(t, pool, `SELECT event_count FROM outbox_sample_counts WHERE consumer = $1`, 1, consumer)
	exec(t, pool, `DROP TRIGGER reject_acknowledgement ON outbox_events;
	UPDATE outbox_events SET leased_until = clock_timestamp() - interval '1 second'`)
	if count, err := queue.RunSampleBatch(ctx, 1); err != nil || count != 1 {
		t.Fatalf("redelivery after missing acknowledgement = %d, %v", count, err)
	}
	checkCount(t, pool, `SELECT count(*) FROM outbox_inbox WHERE consumer = $1`, 1, consumer)
	checkCount(t, pool, `SELECT event_count FROM outbox_sample_counts WHERE consumer = $1`, 1, consumer)
	checkCount(t, pool, `SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL AND attempts = 3`, 1)
}

func seedEvents(t *testing.T, pool *pgxpool.Pool, count int) {
	t.Helper()
	ctx := t.Context()
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		for i := range count {
			transfer := domain.Transfer{ID: fmt.Sprintf("transfer-%d", i), State: domain.Pending}
			if err := outbox.Record(ctx, tx, string(domain.Reserve), domain.Result{Transfer: &transfer}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func newQueue(t *testing.T, pool *pgxpool.Pool, options outbox.Options) *outbox.Queue {
	t.Helper()
	queue, err := outbox.New(pool, options)
	if err != nil {
		t.Fatal(err)
	}
	return queue
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, parameters ...any) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), sql, parameters...); err != nil {
		t.Fatal(err)
	}
}

func checkCount(t *testing.T, pool *pgxpool.Pool, sql string, want int, parameters ...any) {
	t.Helper()
	var got int
	if err := pool.QueryRow(t.Context(), sql, parameters...).Scan(&got); err != nil || got != want {
		t.Fatalf("database count = %d, want %d: %v", got, want, err)
	}
}

func claimOne(t *testing.T, queue *outbox.Queue) outbox.Delivery {
	t.Helper()
	deliveries, err := queue.Claim(t.Context(), 1)
	if err != nil || len(deliveries) != 1 {
		t.Fatalf("claim one = %+v, %v", deliveries, err)
	}
	return deliveries[0]
}

func assertEmpty(t *testing.T, queue *outbox.Queue) {
	t.Helper()
	if deliveries, err := queue.Claim(t.Context(), 1); err != nil || len(deliveries) != 0 {
		t.Fatalf("claim should be empty: %+v, %v", deliveries, err)
	}
}

func forceLeaseExpiry(t *testing.T, pool *pgxpool.Pool, id string) {
	t.Helper()
	exec(t, pool, `UPDATE outbox_events SET leased_until = clock_timestamp() - interval '1 second' WHERE id = $1`, id)
}
