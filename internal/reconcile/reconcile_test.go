package reconcile_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/reconcile"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestReconciliationClassifiesDiscrepancies(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store, deposit, pending := fixture(t, pool)
	clean, err := store.Reconcile(ctx, 100)
	if err != nil || !clean.Clean || clean.SnapshotAt.IsZero() || clean.TotalFindings != 0 || len(clean.Findings) != 0 {
		t.Fatalf("clean reconciliation = %+v, %v", clean, err)
	}

	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		changes := []struct {
			query string
			args  []any
		}{
			{`ALTER TABLE account_balances DISABLE TRIGGER guard_account_balances`, nil},
			{`UPDATE account_balances SET posted=posted+3,reserved=reserved+4 WHERE account_id='payer'`, nil},
			{`DELETE FROM account_balances WHERE account_id='merchant' AND shard=3`, nil},
			{`ALTER TABLE account_balances ENABLE TRIGGER guard_account_balances`, nil},
			{`ALTER TABLE ledger_entries DISABLE TRIGGER immutable_entries`, nil},
			{`UPDATE ledger_entries SET amount=amount-1 WHERE transaction_id=$1 AND account_id='cash'`, []any{deposit.TransactionID}},
			{`ALTER TABLE ledger_entries ENABLE TRIGGER immutable_entries`, nil},
			{`ALTER TABLE ledger_transactions DISABLE TRIGGER post_transaction`, nil},
			{`UPDATE ledger_transactions SET entry_count=entry_count+1 WHERE id=$1`, []any{deposit.TransactionID}},
			{`ALTER TABLE ledger_transactions ENABLE TRIGGER post_transaction`, nil},
			{`ALTER TABLE reservations DISABLE TRIGGER immutable_reservation_update`, nil},
			{`UPDATE reservations SET amount=amount-1 WHERE transfer_id=$1`, []any{pending.Transfer.ID}},
			{`ALTER TABLE reservations ENABLE TRIGGER immutable_reservation_update`, nil},
		}
		for _, change := range changes {
			if _, err := tx.Exec(ctx, change.query, change.args...); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	report, err := reconcile.Run(ctx, pool, 100)
	if err != nil || report.Clean || report.TotalFindings != 7 || len(report.Findings) != 7 {
		t.Fatalf("reconcile inconsistent schema = %+v, %v", report, err)
	}
	assertFinding(t, report, "posted_mismatch", "payer", 0, "", "", "100", "103")
	assertFinding(t, report, "posted_mismatch", "cash", 0, "", "", "99", "100")
	assertFinding(t, report, "reserved_mismatch", "payer", 0, "", "", "29", "34")
	assertFinding(t, report, "missing_balance", "merchant", 3, "", "", "present", "missing")
	assertFinding(t, report, "unbalanced_currency", "", -1, deposit.TransactionID, "", "0", "-1")
	assertFinding(t, report, "entry_count_mismatch", "", -1, deposit.TransactionID, "", "3", "2")
	assertFinding(t, report, "reservation_total_mismatch", "", -1, "", pending.Transfer.ID, "30", "29")
	limited, err := reconcile.Run(ctx, pool, 2)
	if err != nil || limited.Clean || limited.TotalFindings != report.TotalFindings || len(limited.Findings) != 2 ||
		limited.Findings[0].Code != report.Findings[0].Code || limited.Findings[1].Code != report.Findings[1].Code {
		t.Fatalf("limited reconciliation = %+v, %v", limited, err)
	}
}

func TestReconciliationUsesRepeatableReadSnapshot(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	fixture(t, pool)
	var injected bool
	var injectErr error
	config := pool.Config()
	config.ConnConfig.Tracer = queryTracer{beforeQuery: func(data pgx.TraceQueryStartData) {
		if !strings.HasPrefix(data.SQL, "WITH posted AS (") {
			return
		}
		injected = true
		_, injectErr = pool.Exec(ctx, `ALTER TABLE account_balances DISABLE TRIGGER guard_account_balances;
			UPDATE account_balances SET posted=posted+1 WHERE account_id='payer';
			ALTER TABLE account_balances ENABLE TRIGGER guard_account_balances;`)
	}}
	traced, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer traced.Close()
	first, err := reconcile.Run(ctx, traced, 10)
	if err != nil || !injected || injectErr != nil || !first.Clean {
		t.Fatalf("first snapshot = %+v, err=%v, injected=%v, injection err=%v", first, err, injected, injectErr)
	}
	second, err := reconcile.Run(ctx, pool, 10)
	if err != nil || second.Clean || second.TotalFindings != 1 {
		t.Fatalf("next snapshot = %+v, %v", second, err)
	}
	assertFinding(t, second, "posted_mismatch", "payer", 0, "", "", "100", "101")
}

func TestReconciliationRejectsInvalidLimit(t *testing.T) {
	for _, limit := range []int{0, reconcile.MaxFindings + 1} {
		if _, err := reconcile.Run(t.Context(), nil, limit); !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("limit %d returned %v", limit, err)
		}
	}
}

type queryTracer struct {
	beforeQuery func(pgx.TraceQueryStartData)
}

func (q queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	q.beforeQuery(data)
	return ctx
}

func (queryTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func fixture(t *testing.T, pool *pgxpool.Pool) (*postgres.Store, domain.Result, domain.Result) {
	t.Helper()
	ctx := t.Context()
	store, err := postgres.NewWithStrategy(pool, postgres.Splitting)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range []domain.AccountSpec{
		{ID: "cash", Kind: domain.System, Currency: "USD"},
		{ID: "payer", Kind: domain.Wallet, Currency: "USD"},
		{ID: "merchant", Kind: domain.Merchant, Currency: "USD", Shards: 4},
	} {
		if _, err := store.CreateAccount(ctx, spec.ID, spec); err != nil {
			t.Fatal(err)
		}
	}
	deposit, err := store.Apply(ctx, "fund-payer", domain.Operation{
		Kind: domain.Deposit, Source: "cash", Destination: "payer", Amount: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := store.Apply(ctx, "hold-payer", domain.Operation{
		Kind: domain.Reserve, Source: "payer", Destination: "merchant", Amount: 30, TTLSeconds: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	return store, deposit, pending
}

func assertFinding(t *testing.T, report reconcile.Report, code, account string, shard int, txn, transfer, expected, actual string) {
	t.Helper()
	for _, item := range report.Findings {
		if item.Code != code || item.AccountID != account || item.TransactionID != txn || item.TransferID != transfer {
			continue
		}
		if (shard == -1 && item.Shard != nil) || (shard >= 0 && (item.Shard == nil || *item.Shard != shard)) ||
			item.Expected == nil || *item.Expected != expected || item.Actual == nil || *item.Actual != actual {
			t.Errorf("finding %s for account %s reports %+v, want shard %d, expected %q, actual %q", code, account, item, shard, expected, actual)
		}
		return
	}
	t.Errorf("missing finding %s for account %s transaction %s transfer %s", code, account, txn, transfer)
}
