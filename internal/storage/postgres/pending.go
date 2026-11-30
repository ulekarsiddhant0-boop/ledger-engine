package postgres

import (
	"context"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/domain"
)

func (s *Store) reserve(ctx context.Context, tx pgx.Tx, op domain.Operation) (domain.Result, error) {
	source, err := getAccount(ctx, tx, op.Source)
	if err != nil {
		return domain.Result{}, err
	}
	destination, err := getAccount(ctx, tx, op.Destination)
	if err != nil {
		return domain.Result{}, err
	}
	if _, err := domain.DirectionalEntries(op.Kind, source, destination, op.Amount); err != nil {
		return domain.Result{}, err
	}
	query := `WITH moments AS (SELECT clock_timestamp() AS now)
		INSERT INTO transfers (id,source_account_id,destination_account_id,currency,amount,state,created_at,expires_at)
		SELECT $1,$2,$3,$4,$5,'PENDING',now,now + ($6::integer * interval '1 second') FROM moments
		RETURNING ` + transferFields
	transfer, err := scanTransfer(tx.QueryRow(ctx, query, domain.NewID(), source.ID, destination.ID,
		source.Currency, op.Amount, op.TTLSeconds))
	if err != nil {
		return domain.Result{}, err
	}
	shards, err := s.lockPendingBalances(ctx, tx, source.ID)
	if err != nil {
		return domain.Result{}, err
	}
	remaining := op.Amount
	for _, row := range shards {
		available := min(capacityFor(row, source.Overdraft, false), math.MaxInt64-row.reserved)
		amount := min(available, remaining)
		if amount <= 0 {
			continue
		}
		if _, err := tx.Exec(ctx, `INSERT INTO reservations (transfer_id,account_id,shard,amount)
			VALUES ($1,$2,$3,$4)`, transfer.ID, source.ID, row.shard, amount); err != nil {
			return domain.Result{}, err
		}
		remaining -= amount
		if remaining == 0 {
			return domain.Result{Transfer: &transfer}, nil
		}
	}
	return domain.Result{}, domain.ErrInsufficientFunds
}

func (s *Store) lockPendingBalances(ctx context.Context, tx pgx.Tx, id string) ([]physicalBalance, error) {
	started := time.Now()
	shards, err := lockPhysical(ctx, tx, id, nil)
	s.lockNanos.Add(uint64(time.Since(started).Nanoseconds()))
	return shards, err
}

func (s *Store) resolvePending(ctx context.Context, tx pgx.Tx, op domain.Operation, routeKey string) (domain.Result, error) {
	before, err := scanTransfer(tx.QueryRow(ctx, "SELECT "+transferFields+" FROM transfers WHERE id=$1 FOR UPDATE", op.Reference))
	if err != nil {
		return domain.Result{}, err
	}
	if before.ExpiresAt == nil {
		return domain.Result{}, domain.ErrInvalidState
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return domain.Result{}, err
	}
	next, err := domain.Resolve(before.State, op.Kind, now, *before.ExpiresAt)
	if err != nil {
		return domain.Result{}, err
	}
	ids := []string{before.Source}
	if next == domain.Posted {
		ids = append(ids, before.Destination)
		sort.Strings(ids)
	}
	for _, id := range ids {
		if _, err := s.lockPendingBalances(ctx, tx, id); err != nil {
			return domain.Result{}, err
		}
	}
	if _, err := tx.Exec(ctx, "DELETE FROM reservations WHERE transfer_id=$1", before.ID); err != nil {
		return domain.Result{}, err
	}

	var journalID string
	if next == domain.Posted {
		source, err := getAccount(ctx, tx, before.Source)
		if err != nil {
			return domain.Result{}, err
		}
		destination, err := getAccount(ctx, tx, before.Destination)
		if err != nil {
			return domain.Result{}, err
		}
		entries, err := domain.DirectionalEntries(domain.PostPending, source, destination, before.Amount)
		if err != nil {
			return domain.Result{}, err
		}
		journalID, err = s.post(ctx, tx, domain.PostPending, entries, nil, routeKey)
		if err != nil {
			return domain.Result{}, err
		}
	}
	query := `UPDATE transfers SET state=$2,resolved_at=$3,ledger_transaction_id=NULLIF($4,'')
		WHERE id=$1 RETURNING ` + transferFields
	transfer, err := scanTransfer(tx.QueryRow(ctx, query, before.ID, next, now, journalID))
	if err != nil {
		return domain.Result{}, err
	}
	return domain.Result{TransactionID: journalID, Transfer: &transfer}, nil
}

// ExpirePending processes up to limit database-due transfers.
func (s *Store) ExpirePending(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 1000 {
		return 0, domain.ErrInvalid
	}
	rows, err := s.pool.Query(ctx, `SELECT id FROM transfers
		WHERE state='PENDING' AND expires_at <= clock_timestamp() ORDER BY expires_at,id LIMIT $1`, limit)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	count := 0
	for _, id := range ids {
		result, err := s.Apply(ctx, "expire."+id, domain.Operation{Kind: domain.Expire, Reference: id})
		if errors.Is(err, domain.ErrInvalidState) {
			continue
		}
		if err != nil {
			return count, err
		}
		if !result.Replayed {
			count++
		}
	}
	return count, nil
}
