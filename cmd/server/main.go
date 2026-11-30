package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ledger-engine/internal/api"
	"ledger-engine/internal/storage/postgres"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger); err != nil {
		logger.Error("server stopped", "reason", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	address := os.Getenv("LEDGER_ADDR")
	if address == "" {
		address = "127.0.0.1:8080"
	}
	timeout := 5 * time.Second
	if value := os.Getenv("LEDGER_REQUEST_TIMEOUT"); value != "" {
		var err error
		timeout, err = time.ParseDuration(value)
		if err != nil || timeout <= 0 || timeout > time.Minute {
			return errors.New("LEDGER_REQUEST_TIMEOUT must be a positive duration no greater than one minute")
		}
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	pool, err := postgres.OpenPool(startup, os.Getenv("DATABASE_URL"))
	cancel()
	if err != nil {
		return errors.New("connect to PostgreSQL using DATABASE_URL")
	}
	defer pool.Close()
	strategy := postgres.Strategy(os.Getenv("LEDGER_STRATEGY"))
	if strategy == "" {
		strategy = postgres.Ordered
	}
	store, err := postgres.NewWithStrategy(pool, strategy)
	if err != nil {
		return err
	}
	handler, err := api.New(store, api.Config{
		APIToken: os.Getenv("LEDGER_API_TOKEN"), AdminToken: os.Getenv("LEDGER_ADMIN_TOKEN"),
		RequestTimeout: timeout, Logger: logger,
	})
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr: address, Handler: handler, ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: timeout, WriteTimeout: timeout + 3*time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
	done := make(chan error, 1)
	go func() {
		logger.Info("ledger server starting", "address", address)
		done <- server.ListenAndServe()
	}()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), timeout+3*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
	}
	return nil
}
