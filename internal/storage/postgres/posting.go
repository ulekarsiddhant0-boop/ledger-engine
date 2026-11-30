package postgres

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/outbox"
)

const transferFields = `id, source_account_id, destination_account_id, currency, amount, state,
	created_at, expires_at, resolved_at, COALESCE(ledger_transaction_id, '')`

func scanTransfer(row pgx.Row) (domain.Transfer, error) {
	var transfer domain.Transfer
	err := row.Scan(&transfer.ID, &transfer.Source, &transfer.Destination, &transfer.Currency, &transfer.Amount,
		&transfer.State, &transfer.CreatedAt, &transfer.ExpiresAt, &transfer.ResolvedAt, &transfer.LedgerTransactionID)
	transfer.CreatedAt = transfer.CreatedAt.UTC()
	if transfer.ExpiresAt != nil {
		utc := transfer.ExpiresAt.UTC()
		transfer.ExpiresAt = &utc
	}
	if transfer.ResolvedAt != nil {
		utc := transfer.ResolvedAt.UTC()
		transfer.ResolvedAt = &utc
	}
	return transfer, storageError(err)
}

func (s *Store) Transfer(ctx context.Context, id string) (domain.Transfer, error) {
	if !domain.ValidID(id) {
		return domain.Transfer{}, domain.ErrInvalid
	}
	return scanTransfer(s.pool.QueryRow(ctx, "SELECT "+transferFields+" FROM transfers WHERE id = $1", id))
}

func (s *Store) Apply(ctx context.Context, key string, op domain.Operation) (domain.Result, error) {
	if err := op.Validate(); err != nil {
		return domain.Result{}, err
	}
	scope := "financial"
	if op.Kind == domain.Expire {
		scope = "expiration"
	}
	result, replay, err := idempotent(ctx, s, scope, key, op, func(ctx context.Context, tx pgx.Tx) (domain.Result, error) {
		return s.apply(ctx, tx, op, key)
	}, func(ctx context.Context, tx pgx.Tx, result domain.Result) error {
		payload := struct {
			Operation domain.Operation `json:"operation"`
			Result    domain.Result    `json:"result"`
		}{op, result}
		if err := appendAudit(ctx, tx, key, string(op.Kind), result.TransactionID, payload); err != nil {
			return err
		}
		return outbox.Record(ctx, tx, string(op.Kind), result)
	})
	if err != nil {
		return domain.Result{}, err
	}
	result.Replayed = replay
	return result, nil
}

func (s *Store) apply(ctx context.Context, tx pgx.Tx, op domain.Operation, routeKey string) (domain.Result, error) {
	entries := op.Entries
	var reversalOf *string
	switch op.Kind {
	case domain.Reserve:
		return s.reserve(ctx, tx, op)
	case domain.PostPending, domain.VoidPending, domain.Expire:
		return s.resolvePending(ctx, tx, op, routeKey)
	case domain.Deposit, domain.Withdrawal, domain.Move:
		source, err := getAccount(ctx, tx, op.Source)
		if err != nil {
			return domain.Result{}, err
		}
		destination, err := getAccount(ctx, tx, op.Destination)
		if err != nil {
			return domain.Result{}, err
		}
		entries, err = domain.DirectionalEntries(op.Kind, source, destination, op.Amount)
		if err != nil {
			return domain.Result{}, err
		}
	case domain.Journal:
	case domain.Reverse:
		var err error
		entries, err = reversedEntries(ctx, tx, op.Reference)
		if err != nil {
			return domain.Result{}, err
		}
		reversalOf = &op.Reference
	default:
		return domain.Result{}, fmt.Errorf("%w: operation is unavailable", domain.ErrInvalid)
	}

	id, err := s.post(ctx, tx, op.Kind, entries, reversalOf, routeKey)
	if err != nil {
		return domain.Result{}, err
	}
	result := domain.Result{TransactionID: id}
	if op.Kind == domain.Deposit || op.Kind == domain.Withdrawal || op.Kind == domain.Move {
		query := `WITH moments AS (SELECT clock_timestamp() AS now)
			INSERT INTO transfers (id, source_account_id, destination_account_id, currency, amount, state,
				created_at, resolved_at, ledger_transaction_id)
			SELECT $1, $2, $3, $4, $5, 'POSTED', now, now, $6 FROM moments RETURNING ` + transferFields
		row := tx.QueryRow(ctx, query, domain.NewID(), op.Source, op.Destination, entries[0].Currency, op.Amount, id)
		transfer, err := scanTransfer(row)
		if err != nil {
			return domain.Result{}, err
		}
		result.Transfer = &transfer
	}
	return result, nil
}

func reversedEntries(ctx context.Context, tx pgx.Tx, reference string) ([]domain.Entry, error) {
	rows, err := tx.Query(ctx, `SELECT e.account_id,e.currency,e.side,e.amount
		FROM ledger_entries e JOIN ledger_transactions t ON t.id = e.transaction_id
		WHERE t.id = $1 AND t.state = 'POSTED' ORDER BY e.entry_no`, reference)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []domain.Entry
	type identity struct {
		account, currency string
		side              domain.Side
	}
	last := make(map[identity]int)
	for rows.Next() {
		var entry domain.Entry
		if err := rows.Scan(&entry.AccountID, &entry.Currency, &entry.Side, &entry.Amount); err != nil {
			return nil, err
		}
		entry.Side = entry.Side.Opposite()
		key := identity{entry.AccountID, entry.Currency, entry.Side}
		if index, found := last[key]; found {
			fill := min(entry.Amount, math.MaxInt64-entries[index].Amount)
			entries[index].Amount += fill
			entry.Amount -= fill
		}
		if entry.Amount > 0 {
			last[key] = len(entries)
			entries = append(entries, entry)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, domain.ErrNotFound
	}
	return entries, nil
}

type lockedAccount struct {
	normal     domain.Side
	currency   string
	overdraft  int64
	posted     int64
	reserved   int64
	shardCount int
}

func (s *Store) lockAccounts(ctx context.Context, tx pgx.Tx, entries []domain.Entry) (map[string]lockedAccount, error) {
	locks := make(map[string]lockedAccount, len(entries))
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		if _, known := locks[entry.AccountID]; !known {
			ids = append(ids, entry.AccountID)
			locks[entry.AccountID] = lockedAccount{}
		}
	}
	sort.Strings(ids)
	query := `SELECT a.normal, a.currency, a.overdraft, a.shard_count, b.posted, b.reserved
			FROM account_balances b JOIN accounts a ON a.id = b.account_id
			WHERE b.account_id = $1 AND b.shard = 0`
	if s.strategy != Serializable {
		query += " FOR UPDATE OF b"
	}
	start := time.Now()
	for _, id := range ids {
		var account lockedAccount
		err := tx.QueryRow(ctx, query, id).
			Scan(&account.normal, &account.currency, &account.overdraft, &account.shardCount, &account.posted, &account.reserved)
		if err != nil {
			return nil, storageError(err)
		}
		if account.shardCount != 1 {
			return nil, fmt.Errorf("%w: selected strategy requires unsharded accounts", domain.ErrInvalid)
		}
		locks[id] = account
	}
	if s.strategy != Serializable {
		s.lockNanos.Add(uint64(time.Since(start).Nanoseconds()))
	}
	return locks, nil
}

func validateBalances(entries []domain.Entry, accounts map[string]lockedAccount) error {
	totals := make(map[string]*big.Int, len(accounts))
	for _, entry := range entries {
		account := accounts[entry.AccountID]
		if account.currency != entry.Currency {
			return fmt.Errorf("%w: entry currency differs from account", domain.ErrInvalid)
		}
		total := totals[entry.AccountID]
		if total == nil {
			total = big.NewInt(account.posted)
			totals[entry.AccountID] = total
		}
		total.Add(total, big.NewInt(entry.Delta(account.normal)))
	}
	for id, total := range totals {
		if !total.IsInt64() {
			return domain.ErrOverflow
		}
		account := accounts[id]
		if _, err := domain.NewBalance(total.Int64(), account.reserved, account.overdraft); err != nil {
			return err
		}
	}
	return nil
}

type physicalEntry struct {
	domain.Entry
	shard int
}

func (s *Store) post(ctx context.Context, tx pgx.Tx, kind domain.OperationKind,
	entries []domain.Entry, reversalOf *string, routeKey string) (string, error) {
	if err := domain.ValidateEntries(entries); err != nil {
		return "", err
	}
	var physical []physicalEntry
	if s.strategy == Splitting {
		var err error
		physical, err = s.routeEntries(ctx, tx, entries, routeKey)
		if err != nil {
			return "", err
		}
	} else {
		accounts, err := s.lockAccounts(ctx, tx, entries)
		if err != nil {
			return "", err
		}
		if err := validateBalances(entries, accounts); err != nil {
			return "", err
		}
		physical = make([]physicalEntry, len(entries))
		for i, entry := range entries {
			physical[i] = physicalEntry{Entry: entry}
		}
	}
	id := domain.NewID()
	if _, err := tx.Exec(ctx, "INSERT INTO ledger_transactions (id,kind,reversal_of) VALUES ($1,$2,$3)", id, kind, reversalOf); err != nil {
		return "", err
	}
	for index, entry := range physical {
		_, err := tx.Exec(ctx, `INSERT INTO ledger_entries (transaction_id, entry_no, account_id, shard, currency, side, amount)
			VALUES ($1,$2,$3,$4,$5,$6,$7)`, id, index+1, entry.AccountID, entry.shard, entry.Currency, entry.Side, entry.Amount)
		if err != nil {
			return "", err
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE ledger_transactions SET state = 'POSTED' WHERE id = $1", id); err != nil {
		return "", err
	}
	return id, nil
}
