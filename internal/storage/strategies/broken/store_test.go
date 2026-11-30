package broken

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/testdb"
)

func TestBrokenBaselineLosesConcurrentUpdate(t *testing.T) {
	pool := testdb.Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, err := Open(ctx, pool, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Seed(ctx, []SeedAccount{{ID: "source", Opening: 100}, {ID: "target"}}); err != nil {
		t.Fatal(err)
	}
	before, err := store.Reconcile(ctx)
	if err != nil || len(before) != 0 {
		t.Fatalf("opening balances fail reconciliation: %v, %v", before, err)
	}

	read := make(chan struct{}, 2)
	release := make(chan struct{})
	barrier := func(ctx context.Context) error {
		read <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	type completion struct {
		key    string
		result domain.Result
		err    error
	}
	completed := make(chan completion, 2)
	for _, key := range []string{"first", "second"} {
		go func() {
			result, err := store.move(ctx, key, "source", "target", 30, barrier)
			completed <- completion{key, result, err}
		}()
	}
	for range 2 {
		select {
		case <-read:
		case request := <-completed:
			t.Fatalf("request %s returned before both requests read balances: %v", request.key, request.err)
		case <-ctx.Done():
			t.Fatal("both concurrent reads did not reach the barrier")
		}
	}
	close(release)
	for range 2 {
		request := <-completed
		if request.err != nil || request.result.TransactionID == "" || request.result.Replayed {
			t.Fatalf("move %s failed: %+v, %v", request.key, request.result, request.err)
		}
		replay, err := store.Move(ctx, request.key, "source", "target", 30)
		if err != nil || !replay.Replayed || replay.TransactionID != request.result.TransactionID {
			t.Fatalf("replay %s failed: %+v, %v", request.key, replay, err)
		}
	}
	if _, err := store.Move(ctx, "first", "source", "target", 31); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("changed replay: got %v, want conflict", err)
	}
	differences, err := store.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []Discrepancy{{AccountID: "source", Posted: 70, Expected: "40"},
		{AccountID: "target", Posted: 30, Expected: "60"}}
	if !reflect.DeepEqual(differences, want) {
		t.Fatalf("reconciliation: got %+v, want %+v", differences, want)
	}
	t.Logf("both 30-unit moves posted with one lost balance update: %+v", differences)
}

func TestBrokenBaselineRejectsNormalDatabaseOrSchema(t *testing.T) {
	pool := testdb.Open(t)
	ctx := context.Background()
	if _, err := Open(ctx, pool, false); !errors.Is(err, ErrDisabled) {
		t.Fatalf("disabled experiment returned %v", err)
	}
	for _, name := range []string{"normal database", "public schema"} {
		t.Run(name, func(t *testing.T) {
			config := pool.Config()
			if name == "public schema" {
				config.ConnConfig.RuntimeParams["search_path"] = "public"
			} else {
				config.ConnConfig.Database = "ledger_dev"
			}
			other, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			if _, err := Open(ctx, other, true); !errors.Is(err, ErrDisabled) {
				t.Fatalf("unsafe experiment location returned %v", err)
			}
		})
	}
}
