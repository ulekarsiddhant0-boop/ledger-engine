// Package postgres implements the ledger's PostgreSQL storage boundary.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

type Store struct {
	pool            *pgxpool.Pool
	strategy        Strategy
	group           *groupWriter
	lockNanos       atomic.Uint64
	dbTxnNanos      atomic.Uint64
	dbTxns          atomic.Uint64
	retries         atomic.Uint64
	deadlocks       atomic.Uint64
	deadlockRetries atomic.Uint64
	exhausted       atomic.Uint64
	crashHook       func(crashStage)
}

type Strategy string

const (
	Ordered      Strategy = "rowlock"
	Serializable Strategy = "serializable"
	GroupCommit  Strategy = "groupcommit"
	Splitting    Strategy = "splitting"
)

type Stats struct {
	LockNanos            uint64
	DBTransactionNanos   uint64
	DBTransactions       uint64
	SerializationRetries uint64
	Deadlocks            uint64
	DeadlockRetries      uint64
	RetryExhausted       uint64
	QueueDepth           uint64
	GroupBatches         uint64
	GroupRequests        uint64
	QueueNanos           uint64
	GroupCommitNanos     uint64
}

func (s *Store) Stats() Stats {
	result := Stats{
		LockNanos: s.lockNanos.Load(), DBTransactionNanos: s.dbTxnNanos.Load(), DBTransactions: s.dbTxns.Load(),
		SerializationRetries: s.retries.Load(), Deadlocks: s.deadlocks.Load(),
		DeadlockRetries: s.deadlockRetries.Load(), RetryExhausted: s.exhausted.Load(),
	}
	if s.group != nil {
		group := s.group.stats()
		result.QueueDepth = group.QueueDepth
		result.GroupBatches = group.GroupBatches
		result.GroupRequests = group.GroupRequests
		result.QueueNanos = group.QueueNanos
		result.GroupCommitNanos = group.GroupCommitNanos
		result.DBTransactions = group.DBTransactions
		result.DBTransactionNanos = group.DBTxnNanos
	}
	return result
}

type crashStage string

const (
	duringExecution crashStage = "during_execution"
	beforeCommit    crashStage = "before_commit"
	afterCommit     crashStage = "after_commit"
)

// New uses a caller-owned connection pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, strategy: Ordered}
}

func NewWithStrategy(pool *pgxpool.Pool, strategy Strategy) (*Store, error) {
	if strategy == GroupCommit {
		return NewWithGroupOptions(pool, GroupOptions{})
	}
	if strategy != Ordered && strategy != Serializable && strategy != Splitting {
		return nil, errors.New("invalid ledger strategy")
	}
	return &Store{pool: pool, strategy: strategy}, nil
}

func NewWithGroupOptions(pool *pgxpool.Pool, options GroupOptions) (*Store, error) {
	group, err := newGroupWriter(pool, options)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool, strategy: GroupCommit, group: group}, nil
}

// Close drains asynchronous writers. The caller owns the database pool.
func (s *Store) Close(ctx context.Context) error {
	if s.group == nil {
		return nil
	}
	return s.group.close(ctx)
}

func OpenPool(ctx context.Context, connectionURL string) (*pgxpool.Pool, error) {
	if connectionURL == "" {
		return nil, errors.New("database connection URL is required")
	}
	config, err := pgxpool.ParseConfig(connectionURL)
	if err != nil {
		return nil, errors.New("invalid database connection URL")
	}
	config.ConnConfig.RuntimeParams["synchronous_commit"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func (s *Store) Ready(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// CheckDurability verifies PostgreSQL durability settings required for financial correctness.
func (s *Store) CheckDurability(ctx context.Context) error {
	for _, setting := range []string{"fsync", "synchronous_commit", "full_page_writes"} {
		var value string
		if err := s.pool.QueryRow(ctx, "SHOW "+setting).Scan(&value); err != nil {
			return fmt.Errorf("check %s: %w", setting, err)
		}
		if value != "on" {
			return fmt.Errorf("durability violation: %s=%s (expected on)", setting, value)
		}
	}
	return nil
}

type queries interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func (s *Store) transact(ctx context.Context, lockIDs []string, exclusive bool,
	operation func(context.Context, pgx.Tx) error) error {
	if s.group != nil {
		return storageError(s.group.submit(ctx, lockIDs, exclusive, operation))
	}
	options := pgx.TxOptions{IsoLevel: pgx.ReadCommitted}
	if s.strategy == Serializable {
		options.IsoLevel = pgx.Serializable
	}
	const maxAttempts = 6
	for attempt := 0; ; attempt++ {
		err := s.transactOnce(ctx, options, operation)
		var failure *pgconn.PgError
		if !errors.As(err, &failure) {
			return storageError(err)
		}
		if failure.Code == "40P01" {
			s.deadlocks.Add(1)
		}
		if s.strategy != Serializable || (failure.Code != "40001" && failure.Code != "40P01") {
			return storageError(err)
		}
		if attempt+1 == maxAttempts {
			s.exhausted.Add(1)
			return fmt.Errorf("%w: transaction retry budget exhausted", domain.ErrBusy)
		}
		upper := time.Millisecond << attempt
		delay := upper/2 + time.Duration(rand.Int64N(int64(upper/2)))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if failure.Code == "40001" {
			s.retries.Add(1)
		} else {
			s.deadlockRetries.Add(1)
		}
	}
}

func (s *Store) transactOnce(ctx context.Context, options pgx.TxOptions, operation func(context.Context, pgx.Tx) error) error {
	started := time.Now()
	defer func() {
		s.dbTxns.Add(1)
		s.dbTxnNanos.Add(uint64(time.Since(started).Nanoseconds()))
	}()
	tx, err := s.pool.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := operation(ctx, tx); err != nil {
		return err
	}
	s.atCrashBoundary(beforeCommit)
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	s.atCrashBoundary(afterCommit)
	return nil
}

func (s *Store) atCrashBoundary(stage crashStage) {
	if s.crashHook != nil {
		s.crashHook(stage)
	}
}

func storageError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return err
	}
	switch pgErr.Code {
	case "23505":
		return domain.ErrConflict
	case "22003":
		return domain.ErrOverflow
	case "23514":
		switch pgErr.ConstraintName {
		case "ledger_available_funds":
			return domain.ErrInsufficientFunds
		case "ledger_capacity":
			return domain.ErrOverflow
		case "ledger_transfer_state":
			return domain.ErrInvalidState
		}
	}
	return err
}
