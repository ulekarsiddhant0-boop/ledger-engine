// Package migrations applies the embedded PostgreSQL schema.
package migrations

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var files embed.FS

// Apply runs the migration set in a single transaction. The connection
// search_path determines the migration schema.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(
			hashtextextended('ledger-engine/migrations/' || current_database() || '/' || current_schema(), 0))`); err != nil {
			return fmt.Errorf("lock migrations: %w", err)
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS ledger_schema_migrations (
			name text PRIMARY KEY,
			checksum bytea NOT NULL CHECK (octet_length(checksum) = 32),
			applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
		)`); err != nil {
			return fmt.Errorf("prepare migration history: %w", err)
		}
		for _, name := range names {
			raw, err := files.ReadFile(name)
			if err != nil {
				return err
			}
			sql := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
			checksum := sha256.Sum256(sql)
			var prior []byte
			err = tx.QueryRow(ctx, "SELECT checksum FROM ledger_schema_migrations WHERE name = $1", name).Scan(&prior)
			switch {
			case err == nil:
				if !bytes.Equal(prior, checksum[:]) {
					return fmt.Errorf("checksum changed for applied migration %s", name)
				}
				continue
			case !errors.Is(err, pgx.ErrNoRows):
				return fmt.Errorf("read migration history: %w", err)
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("apply migration %s: %w", name, err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO ledger_schema_migrations (name, checksum) VALUES ($1, $2)", name, checksum[:]); err != nil {
				return fmt.Errorf("record migration %s: %w", name, err)
			}
		}
		return nil
	})
}
