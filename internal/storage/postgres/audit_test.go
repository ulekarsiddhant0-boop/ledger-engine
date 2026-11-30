package postgres_test

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	"ledger-engine/internal/audit"
	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestAuditConcurrentAppendExportAndTampering(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t)
	store := postgres.New(pool)
	createUSDAccount(t, ctx, store, "clearing", domain.System)
	createUSDAccount(t, ctx, store, "wallet", domain.Wallet)
	var writers sync.WaitGroup
	for i := range 24 {
		writers.Go(func() {
			key := fmt.Sprintf("deposit-%d", i)
			op := domain.Operation{Kind: domain.Deposit, Source: "clearing", Destination: "wallet", Amount: 2}
			result, err := store.Apply(ctx, key, op)
			if err != nil {
				t.Errorf("deposit %s: %v", key, err)
				return
			}
			replay, err := store.Apply(ctx, key, op)
			if err != nil || !replay.Replayed || replay.TransactionID != result.TransactionID {
				t.Errorf("replay %s: %+v, %v", key, replay, err)
			}
		})
	}
	writers.Wait()
	if _, err := store.Apply(ctx, "reject", domain.Operation{
		Kind: domain.Withdrawal, Source: "wallet", Destination: "clearing", Amount: 49,
	}); !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("expected rejected withdrawal, got %v", err)
	}
	report, err := store.VerifyAudit(ctx)
	if err != nil || !report.Valid || report.Events != 24 {
		t.Fatalf("verify database: %+v, %v", report, err)
	}
	events, err := store.Audit(ctx, nil, 0, 5)
	if err != nil || len(events) != 5 || events[0].TransactionID == "" {
		t.Fatalf("audit page: %+v, %v", events, err)
	}
	var exported bytes.Buffer
	if err := store.ExportAudit(ctx, &exported); err != nil {
		t.Fatal(err)
	}
	offline, err := audit.VerifyExport(bytes.NewReader(exported.Bytes()))
	if err != nil || offline != report {
		t.Fatalf("verify export: %+v, %v", offline, err)
	}
	truncated := bytes.SplitAfter(exported.Bytes(), []byte("\n"))
	offline, err = audit.VerifyExport(bytes.NewReader(bytes.Join(truncated[:len(truncated)-2], nil)))
	if err != nil || offline.Valid {
		t.Fatalf("truncated export: %+v, %v", offline, err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM audit_events"); err == nil {
		t.Fatal("audit event deletion succeeded")
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE audit_events DISABLE TRIGGER audit_events_append_only"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE audit_events SET payload=$1 WHERE event_id=$2", []byte(`{"modified":true}`), events[0].ID); err != nil {
		t.Fatal(err)
	}
	report, err = store.VerifyAudit(ctx)
	if err != nil || report.Valid || report.Issue == "" {
		t.Fatalf("modified database: %+v, %v", report, err)
	}
}
