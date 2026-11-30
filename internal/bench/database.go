package bench

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

func databaseConfig(dsn string, connections int32) (*pgxpool.Config, error) {
	if dsn == "" {
		return nil, errors.New("LEDGER_BENCH_DATABASE_URL is required")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid LEDGER_BENCH_DATABASE_URL")
	}
	name := config.ConnConfig.Database
	if name != "ledger_bench" && !strings.HasPrefix(name, "ledger_bench_") {
		return nil, errors.New("LEDGER_BENCH_DATABASE_URL must name a dedicated ledger_bench or ledger_bench_* database")
	}
	config.ConnConfig.RuntimeParams["synchronous_commit"] = "on"
	config.ConnConfig.RuntimeParams["timezone"] = "UTC"
	config.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	config.MaxConns = connections
	config.MinConns = 0
	config.MinIdleConns = 0
	return config, nil
}

func inspectDatabase(ctx context.Context, pool *pgxpool.Pool, environment *Environment) error {
	var database string
	err := pool.QueryRow(ctx, `SELECT current_database(), current_setting('server_version'),
		current_setting('fsync'), current_setting('synchronous_commit'), current_setting('full_page_writes')`).
		Scan(&database, &environment.DatabaseVersion, &environment.Fsync, &environment.SynchronousCommit, &environment.FullPageWrites)
	if err != nil {
		return fmt.Errorf("inspect benchmark database: %w", err)
	}
	if database != pool.Config().ConnConfig.Database || environment.Fsync != "on" || environment.SynchronousCommit != "on" {
		return errors.New("benchmark database must match the dedicated database name and use fsync and synchronous_commit")
	}
	return nil
}

func withIsolatedPool(ctx context.Context, admin *pgxpool.Pool, run func(*pgxpool.Pool) error) (err error) {
	schema := "b_" + strings.ToLower(domain.NewID())
	name := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		return fmt.Errorf("create benchmark schema: %w", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, cleanupErr := admin.Exec(cleanup, "DROP SCHEMA "+name+" CASCADE"); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("drop benchmark schema %s: %w", schema, cleanupErr))
		}
	}()
	config := admin.Config()
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return err
	}
	defer pool.Close()
	var active *string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&active); err != nil {
		return err
	}
	if active == nil || *active != schema {
		return errors.New("benchmark connection did not select its generated schema")
	}
	return run(pool)
}
