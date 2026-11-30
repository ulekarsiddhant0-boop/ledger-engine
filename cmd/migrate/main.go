package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"ledger-engine/internal/storage/postgres"
	"ledger-engine/migrations"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := migrate(ctx); err != nil {
		slog.Error("database migration failed", "error", err)
		os.Exit(1)
	}
	slog.Info("database migrations applied")
}

func migrate(ctx context.Context) error {
	pool, err := postgres.OpenPool(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()
	return migrations.Apply(ctx, pool)
}
