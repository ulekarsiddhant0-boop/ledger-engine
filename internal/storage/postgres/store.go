// Package postgres implements the ledger's PostgreSQL storage boundary.
package postgres

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

type Store struct {
	pool      *pgxpool.Pool
	lockNanos atomic.Uint64
	crashHook func(crashStage)
}

type crashStage string

const (
	duringExecution crashStage = "during_execution"
	beforeCommit    crashStage = "before_commit"
	afterCommit     crashStage = "after_commit"
)

// New uses a caller-owned connection pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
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

type queries interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func (s *Store) transact(ctx context.Context, operation func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := operation(tx); err != nil {
		return storageError(err)
	}
	s.atCrashBoundary(beforeCommit)
	if err := tx.Commit(ctx); err != nil {
		return storageError(err)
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
