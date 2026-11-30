package domain

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestAdd(t *testing.T) {
	for _, test := range []struct {
		left, right int64
		want        int64
		overflow    bool
	}{
		{math.MaxInt64, 1, 0, true},
		{math.MinInt64, -1, 0, true},
		{1, math.MinInt64, math.MinInt64 + 1, false},
		{math.MinInt64, math.MaxInt64, -1, false},
		{math.MaxInt64 - 1, 1, math.MaxInt64, false},
	} {
		got, err := Add(test.left, test.right)
		if errors.Is(err, ErrOverflow) != test.overflow || got != test.want {
			t.Fatalf("Add(%d,%d) = %d, %v", test.left, test.right, got, err)
		}
	}
}

func TestBalanceAndAccountPolicy(t *testing.T) {
	account, err := (AccountSpec{ID: "wallet-1", Kind: Wallet, Currency: "USD"}).Normalize()
	if err != nil || account.Shards != 1 || account.Kind.NormalSide() != Credit {
		t.Fatalf("normalize wallet: %+v, %v", account, err)
	}
	account.Overdraft = 1
	if _, err = account.Normalize(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wallet overdraft: %v", err)
	}
	account.Overdraft, account.Shards = 0, 4
	if _, err = account.Normalize(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wallet sharding: %v", err)
	}
	if _, err = NewBalance(10, 11, 0); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("overspend reserved funds: %v", err)
	}
	if _, err = NewBalance(-math.MaxInt64, 2, math.MaxInt64); !errors.Is(err, ErrOverflow) {
		t.Fatalf("available balance underflow: %v", err)
	}
	if balance, err := NewBalance(-10, 2, 12); err != nil || balance.Available != -12 {
		t.Fatalf("system overdraft: %+v, %v", balance, err)
	}
}

func TestBalancedEntriesByCurrency(t *testing.T) {
	entries := []Entry{
		{"a", "USD", Debit, math.MaxInt64},
		{"b", "USD", Debit, math.MaxInt64},
		{"c", "USD", Credit, math.MaxInt64},
		{"d", "USD", Credit, math.MaxInt64},
		{"a", "INR", Debit, 42},
		{"b", "INR", Credit, 42},
	}
	if err := ValidateEntries(entries); err != nil {
		t.Fatal(err)
	}
	entries[5].Currency = "USD"
	if err := ValidateEntries(entries); !errors.Is(err, ErrInvalid) {
		t.Fatalf("accepted a transaction only balanced across currencies: %v", err)
	}
}

func TestDirectionalEntries(t *testing.T) {
	clearing := Account{AccountSpec: AccountSpec{ID: "clearing", Kind: System, Currency: "INR"}, Normal: Debit}
	wallet := Account{AccountSpec: AccountSpec{ID: "wallet", Kind: Wallet, Currency: "INR"}, Normal: Credit}
	deposit, err := DirectionalEntries(Deposit, clearing, wallet, 70)
	if err != nil || deposit[0].Delta(clearing.Normal) != 70 || deposit[1].Delta(wallet.Normal) != 70 {
		t.Fatalf("deposit entries: %v, %v", deposit, err)
	}
	withdrawal, err := DirectionalEntries(Withdrawal, wallet, clearing, 25)
	if err != nil || withdrawal[0].Delta(wallet.Normal) != -25 || withdrawal[1].Delta(clearing.Normal) != -25 {
		t.Fatalf("withdrawal entries: %v, %v", withdrawal, err)
	}
	if _, err := DirectionalEntries(Move, wallet, clearing, 1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("accepted a transfer between unlike normal balances: %v", err)
	}
	merchant := Account{AccountSpec: AccountSpec{ID: "merchant", Kind: Merchant, Currency: "USD"}, Normal: Credit}
	if _, err := DirectionalEntries(Move, wallet, merchant, 1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("accepted a cross-currency transfer: %v", err)
	}
}

func TestPendingStateDeadline(t *testing.T) {
	deadline := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		action OperationKind
		state  TransferState
		at     time.Time
		want   TransferState
		err    error
	}{
		{PostPending, Pending, deadline.Add(-time.Nanosecond), Posted, nil},
		{VoidPending, Pending, deadline.Add(-time.Nanosecond), Voided, nil},
		{PostPending, Pending, deadline, "", ErrExpired},
		{VoidPending, Pending, deadline, "", ErrExpired},
		{Expire, Pending, deadline, Expired, nil},
		{Expire, Pending, deadline.Add(-time.Nanosecond), "", ErrInvalidState},
		{VoidPending, Posted, deadline, "", ErrInvalidState},
	} {
		got, err := Resolve(test.state, test.action, test.at, deadline)
		if got != test.want || !errors.Is(err, test.err) {
			t.Errorf("%s on %s = %s, %v", test.action, test.state, got, err)
		}
	}
}

func TestOperationValidationAndHash(t *testing.T) {
	op := Operation{Kind: Move, Source: "a", Destination: "b", Amount: 5}
	if err := op.Validate(); err != nil {
		t.Fatal(err)
	}
	hash, err := RequestHash("apply", op)
	if err != nil {
		t.Fatal(err)
	}
	replay, _ := RequestHash("apply", Operation{Destination: "b", Source: "a", Amount: 5, Kind: Move})
	if hash != replay {
		t.Fatal("equivalent request hashes differ")
	}
	op.Amount = 6
	conflict, _ := RequestHash("apply", op)
	if hash == conflict {
		t.Fatal("different request hashes match")
	}
	op.Amount = -1
	if err := op.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("negative transfer: %v", err)
	}
}
