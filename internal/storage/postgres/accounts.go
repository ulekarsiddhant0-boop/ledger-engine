package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/domain"
)

const accountFields = "id, kind, currency, overdraft, shard_count, normal, created_at"

func scanAccount(row pgx.Row) (domain.Account, error) {
	var account domain.Account
	err := row.Scan(&account.ID, &account.Kind, &account.Currency, &account.Overdraft,
		&account.Shards, &account.Normal, &account.CreatedAt)
	account.CreatedAt = account.CreatedAt.UTC()
	return account, storageError(err)
}

func (s *Store) CreateAccount(ctx context.Context, key string, requested domain.AccountSpec) (domain.Account, error) {
	a, err := requested.Normalize()
	if err != nil {
		return domain.Account{}, err
	}
	if a.Shards != 1 && s.strategy != Splitting {
		return domain.Account{}, fmt.Errorf("%w: selected strategy requires unsharded accounts", domain.ErrInvalid)
	}
	newAccount, _, err := idempotent(ctx, s, "account", key, a, func(ctx context.Context, tx pgx.Tx) (domain.Account, error) {
		if a.ID == "" {
			a.ID = domain.NewID()
		}
		row := tx.QueryRow(ctx, `INSERT INTO accounts (id, kind, currency, overdraft, shard_count, normal)
			VALUES ($1,$2,$3,$4,$5,$6) RETURNING `+accountFields,
			a.ID, a.Kind, a.Currency, a.Overdraft, a.Shards, a.Kind.NormalSide())
		return scanAccount(row)
	}, nil)
	if err != nil {
		return domain.Account{}, err
	}
	return newAccount, nil
}

func getAccount(ctx context.Context, db queries, id string) (domain.Account, error) {
	if !domain.ValidID(id) {
		return domain.Account{}, domain.ErrInvalid
	}
	return scanAccount(db.QueryRow(ctx, "SELECT "+accountFields+" FROM accounts WHERE id = $1", id))
}

func (s *Store) Account(ctx context.Context, id string) (domain.Account, error) {
	return getAccount(ctx, s.pool, id)
}

func (s *Store) Balance(ctx context.Context, id string) (domain.Balance, error) {
	if !domain.ValidID(id) {
		return domain.Balance{}, domain.ErrInvalid
	}
	var posted, reserved, overdraft int64
	err := s.pool.QueryRow(ctx, `SELECT sum(b.posted)::bigint, sum(b.reserved)::bigint, a.overdraft
		FROM accounts a JOIN account_balances b ON a.id = b.account_id
		WHERE a.id = $1 GROUP BY a.id`, id).Scan(&posted, &reserved, &overdraft)
	if err != nil {
		return domain.Balance{}, storageError(err)
	}
	return domain.NewBalance(posted, reserved, overdraft)
}

func (s *Store) History(ctx context.Context, id string, limit int) ([]domain.HistoryEntry, error) {
	entries, _, err := s.HistoryBefore(ctx, id, limit, nil)
	return entries, err
}

// HistoryBefore returns up to limit posted entries strictly older than before
// using keyset pagination ordered by (posted_at DESC, transaction_id DESC, entry_no DESC).
// A non-empty nextCursor indicates at least one additional entry exists.
func (s *Store) HistoryBefore(ctx context.Context, id string, limit int, before *domain.HistoryCursor) ([]domain.HistoryEntry, string, error) {
	if !domain.ValidID(id) || limit < 1 || limit > 500 {
		return nil, "", domain.ErrInvalid
	}
	if _, err := s.Account(ctx, id); err != nil {
		return nil, "", err
	}
	var (
		rows pgx.Rows
		err  error
	)
	fetchLimit := limit + 1
	if before == nil {
		rows, err = s.pool.Query(ctx, `SELECT e.account_id, e.currency, e.side, e.amount, e.transaction_id,
			t.kind, e.entry_no, e.shard, t.posted_at
			FROM ledger_entries e JOIN ledger_transactions t ON t.id = e.transaction_id
			WHERE e.account_id = $1 AND t.state = 'POSTED'
			ORDER BY t.posted_at DESC, t.id DESC, e.entry_no DESC LIMIT $2`, id, fetchLimit)
	} else {
		rows, err = s.pool.Query(ctx, `SELECT e.account_id, e.currency, e.side, e.amount, e.transaction_id,
			t.kind, e.entry_no, e.shard, t.posted_at
			FROM ledger_entries e JOIN ledger_transactions t ON t.id = e.transaction_id
			WHERE e.account_id = $1 AND t.state = 'POSTED'
				AND (t.posted_at, t.id, e.entry_no) < ($2, $3, $4)
			ORDER BY t.posted_at DESC, t.id DESC, e.entry_no DESC LIMIT $5`,
			id, before.PostedAt, before.TransactionID, before.Number, fetchLimit)
	}
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	history := make([]domain.HistoryEntry, 0, limit)
	for rows.Next() {
		var entry domain.HistoryEntry
		if err := rows.Scan(&entry.AccountID, &entry.Currency, &entry.Side, &entry.Amount, &entry.TransactionID,
			&entry.Kind, &entry.Number, &entry.Shard, &entry.PostedAt); err != nil {
			return nil, "", err
		}
		entry.PostedAt = entry.PostedAt.UTC()
		history = append(history, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	nextCursor := ""
	if len(history) > limit {
		history = history[:limit]
		last := history[len(history)-1]
		nextCursor = domain.EncodeHistoryCursor(domain.HistoryCursor{
			PostedAt:      last.PostedAt,
			TransactionID: last.TransactionID,
			Number:        last.Number,
		})
	}
	return history, nextCursor, nil
}
