package postgres_test

import (
	"errors"
	"strings"
	"testing"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestIdempotencyAccountReplayAndOperationScope(t *testing.T) {
	ctx := t.Context()
	store := postgres.New(testdb.Open(t))
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	key := strings.Repeat("a", 128)
	spec := domain.AccountSpec{Kind: domain.Wallet, Currency: "USD"}
	account, err := store.CreateAccount(ctx, key, spec)
	if err != nil || account.ID == "" || account.CreatedAt.IsZero() {
		t.Fatalf("create account = %+v, %v", account, err)
	}
	replay, err := store.CreateAccount(ctx, key, spec)
	if err != nil || replay.AccountSpec != account.AccountSpec || replay.Normal != account.Normal || !replay.CreatedAt.Equal(account.CreatedAt) {
		t.Fatalf("replay account = %+v, %v, want %+v", replay, err, account)
	}
	changedSpec := domain.AccountSpec{Kind: domain.Merchant, Currency: "USD"}
	if _, err := store.CreateAccount(ctx, key, changedSpec); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("changed account under same key: %v", err)
	}
	deposit := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: account.ID, Amount: 19}
	first := post(t, ctx, store, key, deposit)
	second := post(t, ctx, store, key, deposit)
	if first.TransactionID == "" || first.Replayed || !second.Replayed || first.TransactionID != second.TransactionID ||
		first.Transfer == nil || second.Transfer == nil || first.Transfer.ID != second.Transfer.ID {
		t.Fatalf("replayed deposit = %+v, first result = %+v", second, first)
	}
	deposit.Amount++
	if _, err := store.Apply(ctx, key, deposit); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("changed deposit under same key: %v", err)
	}
	for _, invalid := range []string{"", "a b", "a/1", strings.Repeat("a", 129)} {
		if _, err := store.Apply(ctx, invalid, deposit); !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("operation key %q: %v", invalid, err)
		}
		if _, err := store.CreateAccount(ctx, invalid, spec); !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("account key %q: %v", invalid, err)
		}
	}
	assertPosted(t, ctx, store, account.ID, 19)
	history, err := store.History(ctx, account.ID, 5)
	if err != nil || len(history) != 1 || history[0].TransactionID != first.TransactionID {
		t.Fatalf("history after replay and conflicts = %+v, %v", history, err)
	}
}

func TestIdempotencyConcurrentRequestsPostOnce(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := postgres.New(pool)
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "wallet", domain.Wallet)
	op := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "wallet", Amount: 33}

	const requests = 20
	type outcome struct {
		result domain.Result
		err    error
	}
	start := make(chan struct{})
	outcomes := make(chan outcome, requests)
	for range requests {
		go func() {
			<-start
			result, err := store.Apply(ctx, "same-deposit", op)
			outcomes <- outcome{result, err}
		}()
	}
	close(start)
	newPostings := 0
	var transactionID, transferID string
	for range requests {
		got := <-outcomes
		if got.err != nil || got.result.TransactionID == "" || got.result.Transfer == nil {
			t.Errorf("concurrent duplicate result = %+v, %v", got.result, got.err)
			continue
		}
		if transactionID == "" {
			transactionID = got.result.TransactionID
			transferID = got.result.Transfer.ID
		}
		if got.result.TransactionID != transactionID || got.result.Transfer.ID != transferID {
			t.Errorf("duplicate returned transaction %q, transfer %q, want %q, %q", got.result.TransactionID, got.result.Transfer.ID, transactionID, transferID)
		}
		if !got.result.Replayed {
			newPostings++
		}
	}
	if newPostings != 1 {
		t.Errorf("got %d new posting responses, want 1", newPostings)
	}
	assertPosted(t, ctx, store, "wallet", 33)
	assertPosted(t, ctx, store, "clearing", 33)
	entries, err := store.History(ctx, "wallet", 5)
	if err != nil || len(entries) != 1 || entries[0].TransactionID != transactionID {
		t.Fatalf("wallet history after concurrent replay = %+v, %v", entries, err)
	}
}

func TestIdempotencyReplaysBusinessFailureAfterFunding(t *testing.T) {
	ctx := t.Context()
	store := postgres.New(testdb.Open(t))
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "payer", domain.Wallet)
	createUSDAccount(t, ctx, store, "recipient", domain.Wallet)
	move := domain.Operation{Kind: domain.Move, Source: "payer", Destination: "recipient", Amount: 8}
	if _, err := store.Apply(ctx, "first-attempt", move); !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("initial overdraft error = %v", err)
	}
	post(t, ctx, store, "fund-payer", domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "payer", Amount: 20})
	if _, err := store.Apply(ctx, "first-attempt", move); !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("replayed overdraft after funding = %v", err)
	}
	changed := move
	changed.Amount--
	if _, err := store.Apply(ctx, "first-attempt", changed); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("changed payload under rejected request's key = %v", err)
	}
	assertPosted(t, ctx, store, "payer", 20)
	assertPosted(t, ctx, store, "recipient", 0)
	post(t, ctx, store, "new-attempt", move)
	assertPosted(t, ctx, store, "payer", 12)
	assertPosted(t, ctx, store, "recipient", 8)
}
