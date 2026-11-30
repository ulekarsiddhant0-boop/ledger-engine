package postgres_test

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestSplitCreditsAndConcurrentAggregateDebits(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := newSplitFixture(t, pool)
	createUSDAccount(t, ctx, store, "clearing", domain.System)

	const deposits, depositAmount = 32, 7
	for i := range deposits {
		post(t, ctx, store, fmt.Sprintf("split-credit-%d", i), domain.Operation{
			Kind: domain.Deposit, Source: "clearing", Destination: "fees", Amount: depositAmount,
		})
	}
	const initialBalance = deposits * depositAmount
	assertPosted(t, ctx, store, "fees", initialBalance)
	var fundedShards int
	var largestShard int64
	err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE posted>0), max(posted)
		FROM account_balances WHERE account_id='fees'`).Scan(&fundedShards, &largestShard)
	if err != nil || fundedShards < 2 || fundedShards > 4 {
		t.Fatalf("routed credits reached %d physical rows, %v", fundedShards, err)
	}
	checkFeeProjection(t, pool, initialBalance)

	// Separate recipients keep the debit account as the only shared account.
	// No individual fee shard can fund even the first successful transfer.
	amount := largestShard + 1
	const contenders = 16
	recipients := make([]string, contenders)
	for i := range recipients {
		recipients[i] = fmt.Sprintf("recipient-%d", i)
		createUSDAccount(t, ctx, store, recipients[i], domain.Wallet)
	}
	type outcome struct {
		recipient string
		err       error
	}
	start := make(chan struct{})
	results := make(chan outcome, contenders)
	for i, recipient := range recipients {
		go func() {
			<-start
			_, err := store.Apply(ctx, fmt.Sprintf("aggregate-debit-%d", i), domain.Operation{
				Kind: domain.Move, Source: "fees", Destination: recipient, Amount: amount,
			})
			results <- outcome{recipient: recipient, err: err}
		}()
	}
	close(start)
	var successes int64
	for range contenders {
		got := <-results
		switch {
		case got.err == nil:
			successes++
			assertPosted(t, ctx, store, got.recipient, amount)
		case errors.Is(got.err, domain.ErrInsufficientFunds):
			assertPosted(t, ctx, store, got.recipient, 0)
		default:
			t.Errorf("unexpected transfer outcome for %s: %v", got.recipient, got.err)
		}
	}
	if want := int64(initialBalance) / amount; successes != want {
		t.Errorf("posted %d aggregate debits of %d minor units, want %d", successes, amount, want)
	}
	remaining := int64(initialBalance) % amount
	assertPosted(t, ctx, store, "fees", remaining)
	checkFeeProjection(t, pool, remaining)
}

func TestSplitLargeCreditSpansShardsAndGuardsLogicalOverflow(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := newSplitFixture(t, pool)
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "another-clearing", domain.System)

	deposit := post(t, ctx, store, "max-credit", domain.Operation{
		Kind: domain.Deposit, Source: "clearing", Destination: "fees", Amount: math.MaxInt64,
	})
	assertPosted(t, ctx, store, "clearing", math.MaxInt64)
	assertPosted(t, ctx, store, "fees", math.MaxInt64)
	checkFeeProjection(t, pool, math.MaxInt64)
	var fullShards int
	err := pool.QueryRow(ctx, `SELECT count(*) FROM account_balances b
		JOIN account_shards s USING (account_id, shard) WHERE b.account_id='fees' AND b.posted=s.capacity`).Scan(&fullShards)
	if err != nil || fullShards != 4 {
		t.Fatalf("max logical credit filled %d physical shards, %v", fullShards, err)
	}
	_, err = store.Apply(ctx, "overflow-credit", domain.Operation{
		Kind: domain.Deposit, Source: "another-clearing", Destination: "fees", Amount: 1,
	})
	if !errors.Is(err, domain.ErrOverflow) {
		t.Fatalf("credit after reaching logical maximum returned %v", err)
	}
	assertPosted(t, ctx, store, "another-clearing", 0)
	assertPosted(t, ctx, store, "fees", math.MaxInt64)
	checkFeeProjection(t, pool, math.MaxInt64)

	post(t, ctx, store, "reverse-max-credit", domain.Operation{Kind: domain.Reverse, Reference: deposit.TransactionID})
	assertPosted(t, ctx, store, "clearing", 0)
	assertPosted(t, ctx, store, "fees", 0)
	checkFeeProjection(t, pool, 0)
}

func newSplitFixture(t *testing.T, pool *pgxpool.Pool) *postgres.Store {
	t.Helper()
	store, err := postgres.NewWithStrategy(pool, postgres.Splitting)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateAccount(t.Context(), "create-fees", domain.AccountSpec{
		ID: "fees", Kind: domain.Fee, Currency: "USD", Shards: 4,
	}); err != nil {
		t.Fatalf("create split fee account: %v", err)
	}
	return store
}

func checkFeeProjection(t *testing.T, pool *pgxpool.Pool, expected int64) {
	t.Helper()
	var mismatches int
	var journalBalance int64
	err := pool.QueryRow(t.Context(), `WITH journal AS (
		SELECT e.shard, sum(CASE e.side WHEN 'credit' THEN e.amount::numeric ELSE -e.amount::numeric END) AS posted
		FROM ledger_entries e JOIN ledger_transactions j ON j.id=e.transaction_id
		WHERE j.state='POSTED' AND e.account_id='fees' GROUP BY e.shard
	)
	SELECT count(*) FILTER (WHERE b.posted::numeric <> coalesce(j.posted,0)), coalesce(sum(j.posted),0)::bigint
	FROM account_balances b LEFT JOIN journal j USING (shard) WHERE b.account_id='fees'`).Scan(&mismatches, &journalBalance)
	if err != nil || mismatches != 0 || journalBalance != expected {
		t.Fatalf("fee journal = %d, %d inconsistent shards, %v, want %d", journalBalance, mismatches, err, expected)
	}
}
