package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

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

func run(ctx context.Context, logger *slog.Logger) (runErr error) {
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
	expireEvery := time.Second
	if value := os.Getenv("LEDGER_EXPIRATION_INTERVAL"); value != "" {
		var err error
		expireEvery, err = time.ParseDuration(value)
		if err != nil || expireEvery <= 0 || expireEvery > time.Hour {
			return errors.New("LEDGER_EXPIRATION_INTERVAL must be a positive duration no greater than one hour")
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
	store, err := newStore(pool, strategy)
	if err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), timeout+3*time.Second)
		defer cancel()
		if err := store.Close(shutdown); err != nil {
			logger.Error("ledger writer shutdown incomplete")
		}
	}()
	var expired atomic.Uint64
	handler, err := api.New(store, api.Config{
		APIToken: os.Getenv("LEDGER_API_TOKEN"), AdminToken: os.Getenv("LEDGER_ADMIN_TOKEN"),
		RequestTimeout: timeout, Logger: logger,
		Metrics: func() []api.Metric { return ledgerMetrics(store, &expired) },
	})
	if err != nil {
		return err
	}
	finishProfiles, err := startProfiles(os.Getenv("LEDGER_CPU_PROFILE"), os.Getenv("LEDGER_HEAP_PROFILE"))
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, finishProfiles()) }()
	worker, stopWorker := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		expireTransfers(worker, store, expireEvery, logger, &expired)
	}()
	defer func() {
		stopWorker()
		<-stopped
	}()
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

func expireTransfers(ctx context.Context, store *postgres.Store, interval time.Duration, logger *slog.Logger, expired *atomic.Uint64) {
	timer := time.NewTicker(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			query, cancel := context.WithTimeout(ctx, 10*time.Second)
			count, err := store.ExpirePending(query, 100)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Warn("pending transfer expiration failed")
			}
			if count > 0 {
				expired.Add(uint64(count))
				logger.Info("pending transfers expired", "count", count)
			}
		}
	}
}

func newStore(pool *pgxpool.Pool, strategy postgres.Strategy) (*postgres.Store, error) {
	if strategy != postgres.GroupCommit {
		return postgres.NewWithStrategy(pool, strategy)
	}
	options := postgres.GroupOptions{}
	for _, setting := range []struct {
		env string
		dst *int
	}{
		{"LEDGER_GROUP_SHARDS", &options.Shards},
		{"LEDGER_GROUP_QUEUE", &options.QueueCapacity},
		{"LEDGER_GROUP_BATCH", &options.BatchSize},
	} {
		if value := os.Getenv(setting.env); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 {
				return nil, errors.New(setting.env + " must be a positive integer")
			}
			*setting.dst = n
		}
	}
	if value := os.Getenv("LEDGER_GROUP_WAIT"); value != "" {
		wait, err := time.ParseDuration(value)
		if err != nil || wait <= 0 {
			return nil, errors.New("LEDGER_GROUP_WAIT must be a positive Go duration")
		}
		options.MaxWait = wait
	}
	return postgres.NewWithGroupOptions(pool, options)
}
