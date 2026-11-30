package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/domain"
)

var errCreditNeedsFullLock = errors.New("routed shard has insufficient credit capacity")

type physicalBalance struct {
	shard                      int
	posted, reserved, capacity int64
}

func (s *Store) routeEntries(ctx context.Context, tx pgx.Tx, entries []domain.Entry, key string) ([]physicalEntry, error) {
	plan, err := tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	physical, err := s.routeWithLocks(ctx, plan, entries, key, false)
	if err == nil {
		return physical, plan.Commit(ctx)
	}
	if rollback := plan.Rollback(ctx); rollback != nil {
		return nil, rollback
	}
	if !errors.Is(err, errCreditNeedsFullLock) {
		return nil, err
	}
	// Discard first-pass locks before acquiring all candidates in global order.
	return s.routeWithLocks(ctx, tx, entries, key, true)
}

func (s *Store) routeWithLocks(ctx context.Context, tx pgx.Tx, entries []domain.Entry, key string,
	allRows bool) ([]physicalEntry, error) {
	byAccount := make(map[string][]domain.Entry)
	for _, entry := range entries {
		byAccount[entry.AccountID] = append(byAccount[entry.AccountID], entry)
	}
	ids := make([]string, 0, len(byAccount))
	for id := range byAccount {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var routed []physicalEntry
	for _, id := range ids {
		account, err := getAccount(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		var gain, loss []domain.Entry
		for _, entry := range byAccount[id] {
			if entry.Currency != account.Currency {
				return nil, fmt.Errorf("%w: entry currency differs from account", domain.ErrInvalid)
			}
			if entry.Side == account.Normal {
				gain = append(gain, entry)
			} else {
				loss = append(loss, entry)
			}
		}
		var target *int
		if !allRows && account.Shards > 1 && len(loss) == 0 {
			hash := sha256.Sum256([]byte(key + "\x00" + id))
			shard := int(binary.BigEndian.Uint64(hash[:8]) % uint64(account.Shards))
			target = &shard
		}
		started := time.Now()
		rows, err := lockPhysical(ctx, tx, id, target)
		s.lockNanos.Add(uint64(time.Since(started).Nanoseconds()))
		if err != nil {
			return nil, err
		}
		pieces, err := allocateParts(gain, loss, rows, account.Overdraft)
		if target != nil && errors.Is(err, domain.ErrOverflow) {
			return nil, errCreditNeedsFullLock
		}
		if err != nil {
			return nil, err
		}
		routed = append(routed, pieces...)
	}
	return routed, nil
}

func lockPhysical(ctx context.Context, tx pgx.Tx, id string, target *int) ([]physicalBalance, error) {
	rows, err := tx.Query(ctx, `SELECT b.shard, b.posted, b.reserved, s.capacity
		FROM account_balances b JOIN account_shards s
		ON (b.account_id,b.shard)=(s.account_id,s.shard) WHERE b.account_id=$1
		AND ($2::int IS NULL OR b.shard=$2) ORDER BY b.shard FOR UPDATE OF b`, id, target)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var balances []physicalBalance
	for rows.Next() {
		var b physicalBalance
		if err := rows.Scan(&b.shard, &b.posted, &b.reserved, &b.capacity); err != nil {
			return nil, err
		}
		balances = append(balances, b)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(balances) == 0 {
		return nil, errors.New("account has no materialized balance rows")
	}
	return balances, nil
}

func allocateParts(gain, loss []domain.Entry, rows []physicalBalance, overdraft int64) ([]physicalEntry, error) {
	var physical []physicalEntry
	// Match offsetting entries first. They add no balance delta and can use a
	// common row even when the account is full or has no available funds.
	for len(gain) > 0 && len(loss) > 0 {
		amount := min(gain[0].Amount, loss[0].Amount)
		for _, entry := range []domain.Entry{gain[0], loss[0]} {
			entry.Amount = amount
			physical = append(physical, physicalEntry{entry, rows[0].shard})
		}
		gain[0].Amount -= amount
		loss[0].Amount -= amount
		if gain[0].Amount == 0 {
			gain = gain[1:]
		}
		if loss[0].Amount == 0 {
			loss = loss[1:]
		}
	}

	credit := len(gain) > 0
	remaining := loss
	if credit {
		remaining = gain
	}
	shard := 0
	for _, entry := range remaining {
		for entry.Amount > 0 && shard < len(rows) {
			row := &rows[shard]
			room := capacityFor(*row, overdraft, credit)
			if room <= 0 {
				shard++
				continue
			}
			piece := entry
			piece.Amount = min(room, entry.Amount)
			physical = append(physical, physicalEntry{piece, row.shard})
			entry.Amount -= piece.Amount
			if credit {
				row.posted += piece.Amount
			} else {
				row.posted -= piece.Amount
			}
		}
		if entry.Amount != 0 {
			if credit {
				return nil, domain.ErrOverflow
			}
			return nil, domain.ErrInsufficientFunds
		}
	}
	return physical, nil
}

func capacityFor(row physicalBalance, overdraft int64, credit bool) int64 {
	if credit {
		// A system account can be below zero. Clamp capacity subtraction
		// if the mathematical credit headroom is greater than MaxInt64.
		if row.posted < 0 && row.capacity > math.MaxInt64+row.posted {
			return math.MaxInt64
		}
		return row.capacity - row.posted
	}
	available := row.posted - row.reserved
	room, err := domain.Add(available, overdraft)
	if err != nil {
		return math.MaxInt64
	}
	return room
}
