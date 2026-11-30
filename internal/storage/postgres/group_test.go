package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/testdb"
)

func TestGroupAcknowledgesAfterCommit(t *testing.T) {
	pool := testdb.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, "CREATE TABLE group_commit_probe (id integer PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	config := pool.Config()
	config.ConnConfig.RuntimeParams["synchronous_commit"] = "off"
	groupPool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer groupPool.Close()
	writer, err := newGroupWriter(groupPool, GroupOptions{
		Shards: 1, QueueCapacity: 8, BatchSize: 1, MaxWait: time.Millisecond,
		TransactionTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		shutdown, stop := context.WithTimeout(context.Background(), 6*time.Second)
		defer stop()
		if err := writer.close(shutdown); err != nil {
			t.Errorf("close group writer: %v", err)
		}
	}()

	hold, release := context.WithCancel(ctx)
	defer release()
	written := make(chan struct{})
	ack := make(chan error, 1)
	go func() {
		ack <- writer.submit(ctx, []string{"probe"}, false, func(txCtx context.Context, tx pgx.Tx) error {
			var synchronousCommit string
			if err := tx.QueryRow(txCtx, "SHOW synchronous_commit").Scan(&synchronousCommit); err != nil {
				return err
			}
			if synchronousCommit != "on" {
				return fmt.Errorf("synchronous_commit = %s, want on", synchronousCommit)
			}
			if _, err := tx.Exec(txCtx, "INSERT INTO group_commit_probe (id) VALUES (1)"); err != nil {
				return err
			}
			close(written)
			select {
			case <-hold.Done():
				return ctx.Err()
			case <-txCtx.Done():
				return txCtx.Err()
			}
		})
	}()
	select {
	case <-written:
	case err := <-ack:
		t.Fatalf("completed before writing the marker: %v", err)
	case <-ctx.Done():
		t.Fatal("group writer did not attempt the request")
	}
	var visible int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM group_commit_probe").Scan(&visible); err != nil || visible != 0 {
		t.Fatalf("uncommitted marker count = %d, %v", visible, err)
	}
	select {
	case err := <-ack:
		t.Fatalf("operation completed before its transaction could commit: %v", err)
	default:
	}
	release()
	select {
	case err := <-ack:
		if err != nil {
			t.Fatalf("acknowledgment after commit: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("operation never acknowledged after its transaction could commit")
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM group_commit_probe").Scan(&visible); err != nil || visible != 1 {
		t.Fatalf("acknowledged marker count = %d, %v", visible, err)
	}
}

func TestGroupQueueBackpressureAndDrain(t *testing.T) {
	pool := testdb.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	writer, err := newGroupWriter(pool, GroupOptions{
		Shards: 1, QueueCapacity: 1, BatchSize: 1, MaxWait: time.Millisecond,
		TransactionTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		shutdown, stop := context.WithTimeout(context.Background(), 6*time.Second)
		defer stop()
		if err := writer.close(shutdown); err != nil {
			t.Errorf("close group writer: %v", err)
		}
	}()

	hold, release := context.WithCancel(ctx)
	defer release()
	started := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- writer.submit(ctx, []string{"hold"}, false, func(txCtx context.Context, _ pgx.Tx) error {
			close(started)
			select {
			case <-hold.Done():
				return ctx.Err()
			case <-txCtx.Done():
				return txCtx.Err()
			}
		})
	}()
	select {
	case <-started:
	case err := <-first:
		t.Fatalf("first request ended before starting: %v", err)
	case <-ctx.Done():
		t.Fatal("writer did not start first request")
	}

	second := make(chan error, 1)
	operation := func(context.Context, pgx.Tx) error { return nil }
	go func() { second <- writer.submit(ctx, []string{"queue"}, false, operation) }()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for writer.stats().QueueDepth != 1 {
		select {
		case <-ticker.C:
		case err := <-second:
			t.Fatalf("queued request ended before first request committed: %v", err)
		case <-ctx.Done():
			t.Fatal("second request did not occupy the queue")
		}
	}
	if err := writer.submit(ctx, []string{"overflow"}, false, operation); !errors.Is(err, domain.ErrBusy) {
		t.Fatalf("full queue error = %v, want %v", err, domain.ErrBusy)
	}

	drain := make(chan error, 1)
	go func() { drain <- writer.close(ctx) }()
	for {
		writer.mu.Lock()
		closed := writer.closed
		writer.mu.Unlock()
		if closed {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("close did not shut the admission gate")
		}
	}
	select {
	case err := <-drain:
		t.Fatalf("shutdown returned before active transactions could finish: %v", err)
	default:
	}
	release()
	for _, result := range []<-chan error{first, second, drain} {
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("graceful drain failed: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("group shutdown did not drain admitted requests")
		}
	}
	if err := writer.submit(ctx, []string{"closed"}, false, operation); !errors.Is(err, domain.ErrBusy) {
		t.Fatalf("closed queue error = %v, want %v", err, domain.ErrBusy)
	}
}

func TestGroupCrossShardTransactions(t *testing.T) {
	pool := testdb.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	store, err := NewWithGroupOptions(pool, GroupOptions{
		Shards: 4, QueueCapacity: 64, BatchSize: 8, MaxWait: 2 * time.Millisecond,
		TransactionTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		shutdown, stop := context.WithTimeout(context.Background(), 6*time.Second)
		defer stop()
		if err := store.Close(shutdown); err != nil {
			t.Errorf("close group store: %v", err)
		}
	}()

	left, right := "alpha", ""
	for i := range 32 {
		candidate := fmt.Sprintf("wallet-%d", i)
		if store.group.shardFor([]string{left}) != store.group.shardFor([]string{candidate}) {
			right = candidate
			break
		}
	}
	if right == "" {
		t.Fatal("could not select two accounts on distinct groups")
	}
	for _, id := range []string{"cash", left, right} {
		kind := domain.Wallet
		if id == "cash" {
			kind = domain.System
		}
		if _, err := store.CreateAccount(ctx, "create-"+id, domain.AccountSpec{ID: id, Kind: kind, Currency: "USD"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{left, right} {
		op := domain.Operation{Kind: domain.Deposit, Source: "cash", Destination: id, Amount: 100}
		if _, err := store.Apply(ctx, "fund-"+id, op); err != nil {
			t.Fatal(err)
		}
	}
	const count = 32
	start := make(chan struct{})
	results := make(chan error, count)
	for i := range count {
		go func() {
			source, destination := left, right
			if i%2 == 0 {
				source, destination = destination, source
			}
			<-start
			op := domain.Operation{Kind: domain.Move, Source: source, Destination: destination, Amount: 1}
			_, err := store.Apply(ctx, fmt.Sprintf("move-%d", i), op)
			results <- err
		}()
	}
	close(start)
	for range count {
		select {
		case err := <-results:
			if err != nil {
				t.Errorf("opposing transfer failed: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("opposing transfers did not settle before the deadline")
		}
	}
	for _, id := range []string{left, right} {
		balance, err := store.Balance(ctx, id)
		if err != nil || balance != (domain.Balance{Posted: 100, Available: 100}) {
			t.Errorf("%s balance = %+v, %v", id, balance, err)
		}
	}
	stats := store.Stats()
	if stats.GroupBatches == 0 || stats.GroupRequests < count || stats.Deadlocks != 0 {
		t.Errorf("unexpected group commit metrics: %+v", stats)
	}
}
