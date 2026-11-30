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

func TestOrderedFinancialOperations(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := postgres.New(pool)
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "alice", domain.Wallet)
	createUSDAccount(t, ctx, store, "bob", domain.Wallet)
	createUSDAccount(t, ctx, store, "fees", domain.Fee)

	account, err := store.Account(ctx, "alice")
	if err != nil || account.ID != "alice" || account.Normal != domain.Credit || account.Currency != "USD" {
		t.Fatalf("wallet lookup = %+v, %v", account, err)
	}
	post(t, ctx, store, "deposit", domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "alice", Amount: 100})
	post(t, ctx, store, "withdrawal", domain.Operation{Kind: domain.Withdrawal, Source: "alice", Destination: "clearing", Amount: 20})
	move := post(t, ctx, store, "move", domain.Operation{Kind: domain.Move, Source: "alice", Destination: "bob", Amount: 25})
	if move.Transfer == nil || move.TransactionID == "" {
		t.Fatalf("transfer result is incomplete: %+v", move)
	}
	transfer, err := store.Transfer(ctx, move.Transfer.ID)
	if err != nil || transfer.State != domain.Posted || transfer.Amount != 25 || transfer.Currency != "USD" ||
		transfer.Source != "alice" || transfer.Destination != "bob" || transfer.LedgerTransactionID != move.TransactionID {
		t.Fatalf("transfer lookup = %+v, %v", transfer, err)
	}
	journal := post(t, ctx, store, "journal", domain.Operation{Kind: domain.Journal, Entries: []domain.Entry{
		{AccountID: "alice", Currency: "USD", Side: domain.Debit, Amount: 15},
		{AccountID: "bob", Currency: "USD", Side: domain.Credit, Amount: 10},
		{AccountID: "fees", Currency: "USD", Side: domain.Credit, Amount: 5},
	}})
	assertPosted(t, ctx, store, "alice", 40)
	assertPosted(t, ctx, store, "bob", 35)
	assertPosted(t, ctx, store, "fees", 5)
	assertPosted(t, ctx, store, "clearing", 80)

	entries, err := store.History(ctx, "alice", 10)
	if err != nil || len(entries) != 4 {
		t.Fatalf("wallet history = %+v, %v", entries, err)
	}
	seenJournal := false
	for _, entry := range entries {
		if entry.TransactionID == journal.TransactionID && entry.Side == domain.Debit && entry.Amount == 15 {
			seenJournal = true
		}
	}
	if !seenJournal {
		t.Fatalf("missing journal debit in history: %+v", entries)
	}

	_, err = store.Apply(ctx, "overdrawn-journal", domain.Operation{Kind: domain.Journal, Entries: []domain.Entry{
		{AccountID: "bob", Currency: "USD", Side: domain.Credit, Amount: 30},
		{AccountID: "fees", Currency: "USD", Side: domain.Credit, Amount: 20},
		{AccountID: "alice", Currency: "USD", Side: domain.Debit, Amount: 50},
	}})
	if !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("overdrawn journal error = %v", err)
	}
	assertPosted(t, ctx, store, "alice", 40)
	assertPosted(t, ctx, store, "bob", 35)
	assertPosted(t, ctx, store, "fees", 5)
	var transactionCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ledger_transactions`).Scan(&transactionCount); err != nil || transactionCount != 4 {
		t.Fatalf("journal count after rejected operation = %d, %v", transactionCount, err)
	}

	reversal := post(t, ctx, store, "reverse-move", domain.Operation{Kind: domain.Reverse, Reference: move.TransactionID})
	if reversal.TransactionID == "" || reversal.TransactionID == move.TransactionID {
		t.Fatalf("expected a separate compensating journal, got %+v", reversal)
	}
	assertPosted(t, ctx, store, "alice", 65)
	assertPosted(t, ctx, store, "bob", 10)
	if original, err := store.Transfer(ctx, transfer.ID); err != nil || original.State != domain.Posted {
		t.Fatalf("original transfer changed after reversal: %+v, %v", original, err)
	}
}

func TestOrderedTransfersPreventOverspending(t *testing.T) {
	ctx := t.Context()
	store := postgres.New(testdb.Open(t))
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "payer", domain.Wallet)
	createUSDAccount(t, ctx, store, "recipient", domain.Wallet)
	post(t, ctx, store, "fund-payer", domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "payer", Amount: 100})

	const requests = 24
	start := make(chan struct{})
	outcomes := make(chan error, requests)
	for i := range requests {
		go func() {
			<-start
			_, err := store.Apply(ctx, fmt.Sprintf("concurrent-transfer-%d", i), domain.Operation{
				Kind: domain.Move, Source: "payer", Destination: "recipient", Amount: 7,
			})
			outcomes <- err
		}()
	}
	close(start)
	posted := 0
	for range requests {
		switch err := <-outcomes; {
		case err == nil:
			posted++
		case errors.Is(err, domain.ErrInsufficientFunds):
		default:
			t.Errorf("unexpected transfer outcome: %v", err)
		}
	}
	if posted != 14 {
		t.Errorf("posted %d of %d transfers, want 14", posted, requests)
	}
	assertPosted(t, ctx, store, "payer", 2)
	assertPosted(t, ctx, store, "recipient", 98)
}

func createUSDAccount(t *testing.T, ctx context.Context, store *postgres.Store, id string, kind domain.AccountKind) {
	t.Helper()
	if _, err := store.CreateAccount(ctx, "create-"+id, domain.AccountSpec{ID: id, Currency: "USD", Kind: kind}); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

func post(t *testing.T, ctx context.Context, store *postgres.Store, key string, op domain.Operation) domain.Result {
	t.Helper()
	result, err := store.Apply(ctx, key, op)
	if err != nil {
		t.Fatalf("apply %s: %v", key, err)
	}
	return result
}

func assertPosted(t *testing.T, ctx context.Context, store *postgres.Store, id string, expected int64) {
	t.Helper()
	balance, err := store.Balance(ctx, id)
	want := domain.Balance{Posted: expected, Reserved: 0, Available: expected}
	if err != nil || balance != want {
		t.Errorf("balance %s = %+v, %v, want %+v", id, balance, err, want)
	}
}
