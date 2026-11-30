package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestPendingPostAndVoidHaveOneWinner(t *testing.T) {
	ctx := t.Context()
	store := postgres.New(testdb.Open(t))
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "payer", domain.Wallet)
	createUSDAccount(t, ctx, store, "recipient", domain.Wallet)
	post(t, ctx, store, "fund", domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "payer", Amount: 100})
	pending := post(t, ctx, store, "reserve", domain.Operation{
		Kind: domain.Reserve, Source: "payer", Destination: "recipient", Amount: 60, TTLSeconds: 30,
	})
	if pending.Transfer == nil || pending.Transfer.State != domain.Pending || pending.Transfer.ExpiresAt == nil || pending.TransactionID != "" {
		t.Fatalf("reservation result = %+v", pending)
	}
	assertReservationBalance(t, ctx, store, "payer", domain.Balance{Posted: 100, Reserved: 60, Available: 40})
	assertPosted(t, ctx, store, "recipient", 0)
	_, err := store.Apply(ctx, "try-reserved-funds", domain.Operation{
		Kind: domain.Move, Source: "payer", Destination: "recipient", Amount: 41,
	})
	if !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("spent funds held in reservation: %v", err)
	}

	type outcome struct {
		kind domain.OperationKind
		err  error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	for _, action := range []domain.OperationKind{domain.PostPending, domain.VoidPending} {
		go func() {
			<-start
			_, err := store.Apply(ctx, "resolve-"+string(action), domain.Operation{Kind: action, Reference: pending.Transfer.ID})
			results <- outcome{kind: action, err: err}
		}()
	}
	close(start)
	var winners []domain.OperationKind
	for range 2 {
		result := <-results
		if result.err == nil {
			winners = append(winners, result.kind)
		} else if !errors.Is(result.err, domain.ErrInvalidState) {
			t.Errorf("unexpected %s outcome: %v", result.kind, result.err)
		}
	}
	if len(winners) != 1 {
		t.Fatalf("post/void had %d winners: %v", len(winners), winners)
	}
	transfer, err := store.Transfer(ctx, pending.Transfer.ID)
	if err != nil || transfer.ResolvedAt == nil {
		t.Fatalf("terminal transfer = %+v, %v", transfer, err)
	}
	if winners[0] == domain.PostPending {
		if transfer.State != domain.Posted || transfer.LedgerTransactionID == "" {
			t.Errorf("posted transfer = %+v", transfer)
		}
		assertPosted(t, ctx, store, "payer", 40)
		assertPosted(t, ctx, store, "recipient", 60)
	} else {
		if transfer.State != domain.Voided || transfer.LedgerTransactionID != "" {
			t.Errorf("voided transfer = %+v", transfer)
		}
		assertPosted(t, ctx, store, "payer", 100)
		assertPosted(t, ctx, store, "recipient", 0)
	}
}

func TestPendingExpirationReleasesSplitReservationAndRejectsLatePost(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := newSplitFixture(t, pool)
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "recipient", domain.Wallet)
	for i := range 32 {
		post(t, ctx, store, fmt.Sprintf("fund-%d", i), domain.Operation{
			Kind: domain.Deposit, Source: "clearing", Destination: "fees", Amount: 3,
		})
	}
	var largestShard int64
	err := pool.QueryRow(ctx, `SELECT max(posted) FROM account_balances WHERE account_id='fees'`).Scan(&largestShard)
	if err != nil || largestShard >= 96 {
		t.Fatalf("largest fee shard = %d, %v", largestShard, err)
	}
	amount := largestShard + 1
	pending := post(t, ctx, store, "reserve-split", domain.Operation{
		Kind: domain.Reserve, Source: "fees", Destination: "recipient", Amount: amount, TTLSeconds: 1,
	})
	if pending.Transfer == nil || pending.Transfer.State != domain.Pending || pending.Transfer.ExpiresAt == nil {
		t.Fatalf("split reservation result = %+v", pending)
	}
	assertReservationBalance(t, ctx, store, "fees", domain.Balance{Posted: 96, Reserved: amount, Available: 96 - amount})
	var heldShards int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM account_balances WHERE account_id='fees' AND reserved>0`).Scan(&heldShards); err != nil || heldShards < 2 {
		t.Fatalf("split hold occupied %d physical rows, %v", heldShards, err)
	}
	// Wait against PostgreSQL's own clock, including when CI uses a remote DB.
	if _, err := pool.Exec(ctx, `SELECT pg_sleep(greatest(0, extract(epoch from ($1::timestamptz-clock_timestamp())))::double precision)`, *pending.Transfer.ExpiresAt); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	posted := make(chan error, 1)
	type expiration struct {
		count int
		err   error
	}
	expired := make(chan expiration, 1)
	go func() {
		<-start
		_, err := store.Apply(ctx, "late-post", domain.Operation{Kind: domain.PostPending, Reference: pending.Transfer.ID})
		posted <- err
	}()
	go func() {
		<-start
		count, err := store.ExpirePending(ctx, 10)
		expired <- expiration{count: count, err: err}
	}()
	close(start)
	if err := <-posted; !errors.Is(err, domain.ErrExpired) && !errors.Is(err, domain.ErrInvalidState) {
		t.Errorf("post after expiration deadline returned %v", err)
	}
	if result := <-expired; result.err != nil || result.count != 1 {
		t.Fatalf("expiration pass = %d, %v", result.count, result.err)
	}
	transfer, err := store.Transfer(ctx, pending.Transfer.ID)
	if err != nil || transfer.State != domain.Expired || transfer.LedgerTransactionID != "" || transfer.ResolvedAt == nil {
		t.Fatalf("expired transfer = %+v, %v", transfer, err)
	}
	assertPosted(t, ctx, store, "fees", 96)
	assertPosted(t, ctx, store, "recipient", 0)
	checkFeeProjection(t, pool, 96)
}

func assertReservationBalance(t *testing.T, ctx context.Context, store *postgres.Store, id string, want domain.Balance) {
	t.Helper()
	got, err := store.Balance(ctx, id)
	if err != nil || got != want {
		t.Errorf("balance %s = %+v, %v, want %+v", id, got, err, want)
	}
}
