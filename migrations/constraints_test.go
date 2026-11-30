package migrations_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"ledger-engine/internal/testdb"
)

func TestPostingConstraints(t *testing.T) {
	ctx := context.Background()
	db := testdb.Open(t)
	_, err := db.Exec(ctx, `INSERT INTO accounts (id, currency, kind, normal, overdraft, shard_count)
		VALUES ('clearing', 'USD', 'system', 'debit', 0, 1),
		       ('wallet', 'USD', 'wallet', 'credit', 0, 1),
		       ('foreign', 'EUR', 'wallet', 'credit', 0, 1)`)
	if err != nil {
		t.Fatal(err)
	}

	const draft = `INSERT INTO ledger_transactions (id, kind) VALUES ($1, 'journal')`
	const insertEntry = `INSERT INTO ledger_entries
		(transaction_id, entry_no, account_id, shard, currency, side, amount)
		VALUES ($1, $2, $3, 0, 'USD', $4, $5)`
	const post = `UPDATE ledger_transactions SET state = 'POSTED', posted_at = clock_timestamp()
		WHERE id = $1`

	apply := func(id, debit, credit string, debitAmount, creditAmount int64) error {
		return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, draft, id); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, insertEntry, id, 1, debit, "debit", debitAmount); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, insertEntry, id, 2, credit, "credit", creditAmount); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, post, id)
			return err
		})
	}

	if err := apply("deposit", "clearing", "wallet", 100, 100); err != nil {
		t.Fatalf("post balanced transaction: %v", err)
	}
	assertWallet := func(t *testing.T) {
		t.Helper()
		var posted, reserved int64
		err := db.QueryRow(ctx, `SELECT posted, reserved FROM account_balances
			WHERE account_id = 'wallet' AND shard = 0`).Scan(&posted, &reserved)
		if err != nil {
			t.Fatal(err)
		}
		if posted != 100 || reserved != 0 {
			t.Fatalf("wallet balance = (%d, %d), want (100, 0)", posted, reserved)
		}
	}
	t.Run("materialized balances", func(t *testing.T) {
		assertWallet(t)
		var clearing int64
		if err := db.QueryRow(ctx, `SELECT posted FROM account_balances
			WHERE account_id = 'clearing' AND shard = 0`).Scan(&clearing); err != nil {
			t.Fatal(err)
		}
		if clearing != 100 {
			t.Fatalf("clearing balance = %d, want 100", clearing)
		}
	})
	t.Run("draft cannot commit", func(t *testing.T) {
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, draft, "unposted"); err != nil {
			t.Fatalf("draft rejected before posting deadline: %v", err)
		}
		assertPostgresError(t, tx.Commit(ctx), "23514", "ledger_unposted_draft")
	})
	t.Run("unbalanced posting", func(t *testing.T) {
		assertPostgresError(t, apply("unbalanced", "clearing", "wallet", 10, 11), "23514", "ledger_balanced_journal")
		assertWallet(t)
	})
	t.Run("account currency mismatch", func(t *testing.T) {
		assertPostgresError(t, apply("wrongcurrency", "clearing", "foreign", 10, 10), "23503", "ledger_entries_account_id_currency_fkey")
		assertWallet(t)
	})
	t.Run("overdraft", func(t *testing.T) {
		assertPostgresError(t, apply("overdraft", "wallet", "clearing", 101, 101), "23514", "ledger_available_funds")
		assertWallet(t)
	})
	t.Run("bigint overflow", func(t *testing.T) {
		assertPostgresError(t, apply("overflow", "clearing", "wallet", math.MaxInt64, math.MaxInt64), "22003", "")
		assertWallet(t)
	})

	for _, mutation := range []struct {
		name string
		sql  string
	}{
		{"account currency", `UPDATE accounts SET currency = 'EUR' WHERE id = 'wallet'`},
		{"direct balance update", `UPDATE account_balances SET posted = 101 WHERE account_id = 'wallet'`},
		{"posted header update", `UPDATE ledger_transactions SET state = 'DRAFT' WHERE id = 'deposit'`},
		{"posted header deletion", `DELETE FROM ledger_transactions WHERE id = 'deposit'`},
		{"posted entry update", `UPDATE ledger_entries SET amount = 101 WHERE transaction_id = 'deposit'`},
		{"posted entry deletion", `DELETE FROM ledger_entries WHERE transaction_id = 'deposit'`},
		{"posted entry insertion", `INSERT INTO ledger_entries
			(transaction_id, entry_no, account_id, shard, currency, side, amount)
			VALUES ('deposit', 3, 'wallet', 0, 'USD', 'credit', 1)`},
	} {
		t.Run(mutation.name, func(t *testing.T) {
			_, err := db.Exec(ctx, mutation.sql)
			assertPostgresError(t, err, "23514", "ledger_immutable")
			assertWallet(t)
		})
	}
}

func assertPostgresError(t *testing.T, err error, code, constraint string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code || pgErr.ConstraintName != constraint {
		t.Fatalf("expected PostgreSQL error %s, constraint %q, got %v", code, constraint, err)
	}
}
