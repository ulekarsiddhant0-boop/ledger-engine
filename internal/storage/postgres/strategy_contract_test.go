package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

func TestStrategiesMatchReferenceLedger(t *testing.T) {
	for _, strategy := range []postgres.Strategy{postgres.Ordered, postgres.Serializable, postgres.GroupCommit, postgres.Splitting} {
		t.Run(string(strategy), func(t *testing.T) {
			pool := testdb.Open(t)
			// Keep simultaneous client requests above the pool size on any test machine.
			config := pool.Config()
			config.MaxConns = 8
			bounded, err := pgxpool.NewWithConfig(t.Context(), config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(bounded.Close)
			store, err := postgres.NewWithStrategy(bounded, strategy)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := store.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			model := referenceLedger{
				t: t, store: store,
				balances: make(map[string]domain.Balance), events: make(map[string]int64),
			}
			model.seed(strategy)
			model.exerciseLifecycle(pool)
			model.exerciseSeededMoves()
			model.exerciseConcurrentDuplicates()
			model.checkPersistence(pool)
		})
	}
}

type referenceLedger struct {
	t        *testing.T
	store    *postgres.Store
	balances map[string]domain.Balance
	events   map[string]int64
}

func (m referenceLedger) seed(strategy postgres.Strategy) {
	m.t.Helper()
	merchantShards := 1
	if strategy == postgres.Splitting {
		merchantShards = 8
	}
	for _, spec := range []domain.AccountSpec{
		{ID: "cash", Currency: "USD", Kind: domain.System},
		{ID: "payer", Currency: "USD", Kind: domain.Wallet},
		{ID: "merchant", Currency: "USD", Kind: domain.Merchant, Shards: merchantShards},
		{ID: "recipient", Currency: "USD", Kind: domain.Wallet},
		{ID: "fees", Currency: "USD", Kind: domain.Fee},
		{ID: "euro-cash", Currency: "EUR", Kind: domain.System},
		{ID: "euro-wallet", Currency: "EUR", Kind: domain.Wallet},
		{ID: "stress-payer", Currency: "USD", Kind: domain.Wallet},
	} {
		if _, err := m.store.CreateAccount(m.t.Context(), "create-"+spec.ID, spec); err != nil {
			m.t.Fatal(err)
		}
		m.balances[spec.ID] = domain.Balance{}
	}
	m.apply("fund-payer", domain.Operation{Kind: domain.Deposit, Source: "cash", Destination: "payer", Amount: 1000}, true)
	m.change("cash", 1000, 0)
	m.change("payer", 1000, 0)
	m.apply("fund-euro", domain.Operation{Kind: domain.Deposit, Source: "euro-cash", Destination: "euro-wallet", Amount: 120}, true)
	m.change("euro-cash", 120, 0)
	m.change("euro-wallet", 120, 0)
	m.checkBalances()
}

func (m referenceLedger) exerciseLifecycle(pool *pgxpool.Pool) {
	m.t.Helper()
	move := domain.Operation{Kind: domain.Move, Source: "payer", Destination: "merchant", Amount: 200}
	m.apply("initial-move", move, true)
	m.change("payer", -200, 0)
	m.change("merchant", 200, 0)
	move.Amount++
	m.reject("initial-move", move, domain.ErrConflict)
	m.apply("withdraw", domain.Operation{Kind: domain.Withdrawal, Source: "merchant", Destination: "cash", Amount: 70}, true)
	m.change("merchant", -70, 0)
	m.change("cash", -70, 0)

	journal := m.apply("mixed-journal", domain.Operation{Kind: domain.Journal, Entries: []domain.Entry{
		{AccountID: "payer", Currency: "USD", Side: domain.Debit, Amount: 21},
		{AccountID: "merchant", Currency: "USD", Side: domain.Credit, Amount: 19},
		{AccountID: "fees", Currency: "USD", Side: domain.Credit, Amount: 2},
		{AccountID: "euro-wallet", Currency: "EUR", Side: domain.Debit, Amount: 3},
		{AccountID: "euro-cash", Currency: "EUR", Side: domain.Credit, Amount: 3},
	}}, true)
	m.change("payer", -21, 0)
	m.change("merchant", 19, 0)
	m.change("fees", 2, 0)
	m.change("euro-wallet", -3, 0)
	m.change("euro-cash", -3, 0)
	m.checkBalances()
	m.apply("reverse-journal", domain.Operation{Kind: domain.Reverse, Reference: journal.TransactionID}, true)
	m.change("payer", 21, 0)
	m.change("merchant", -19, 0)
	m.change("fees", -2, 0)
	m.change("euro-wallet", 3, 0)
	m.change("euro-cash", 3, 0)

	reserve := domain.Operation{Kind: domain.Reserve, Source: "merchant", Destination: "recipient", Amount: 80, TTLSeconds: 60}
	held := m.apply("open-hold", reserve, false)
	m.requireState(held, domain.Pending)
	m.change("merchant", 0, 80)
	m.checkBalances()
	overspend := domain.Operation{Kind: domain.Move, Source: "merchant", Destination: "recipient", Amount: 51}
	m.reject("use-held-funds", overspend, domain.ErrInsufficientFunds)
	posted := m.apply("post-hold", domain.Operation{Kind: domain.PostPending, Reference: held.Transfer.ID}, true)
	m.requireState(posted, domain.Posted)
	m.change("merchant", -80, -80)
	m.change("recipient", 80, 0)
	m.assertReplay("open-hold", reserve, held)

	voidable := m.apply("open-voidable", domain.Operation{
		Kind: domain.Reserve, Source: "recipient", Destination: "payer", Amount: 13, TTLSeconds: 60,
	}, true)
	m.requireState(voidable, domain.Pending)
	m.change("recipient", 0, 13)
	voided := m.apply("void-hold", domain.Operation{Kind: domain.VoidPending, Reference: voidable.Transfer.ID}, true)
	m.requireState(voided, domain.Voided)
	m.change("recipient", 0, -13)
	m.reject("post-voided", domain.Operation{Kind: domain.PostPending, Reference: voidable.Transfer.ID}, domain.ErrInvalidState)

	expiring := m.apply("open-expiring", domain.Operation{
		Kind: domain.Reserve, Source: "recipient", Destination: "payer", Amount: 11, TTLSeconds: 1,
	}, false)
	m.requireState(expiring, domain.Pending)
	m.change("recipient", 0, 11)
	if _, err := pool.Exec(m.t.Context(), `SELECT pg_sleep(greatest(0, extract(epoch from ($1::timestamptz - clock_timestamp())))::double precision)`, *expiring.Transfer.ExpiresAt); err != nil {
		m.t.Fatal(err)
	}
	if count, err := m.store.ExpirePending(m.t.Context(), 20); err != nil || count != 1 {
		m.t.Fatalf("expired %d pending transfers: %v", count, err)
	}
	if count, err := m.store.ExpirePending(m.t.Context(), 20); err != nil || count != 0 {
		m.t.Fatalf("expired %d transfers on the second pass: %v", count, err)
	}
	m.events[string(domain.Expire)]++
	m.change("recipient", 0, -11)
	if after, err := m.store.Transfer(m.t.Context(), expiring.Transfer.ID); err != nil || after.State != domain.Expired {
		m.t.Fatalf("expired transfer = %+v, %v", after, err)
	}
	m.checkBalances()
}

func (m referenceLedger) exerciseSeededMoves() {
	m.t.Helper()
	accounts := []string{"payer", "merchant", "recipient", "fees"}
	random := rand.New(rand.NewPCG(17, 42))
	for step := range 48 {
		from := random.IntN(len(accounts))
		to := (from + 1 + random.IntN(len(accounts)-1)) % len(accounts)
		amount := int64(1 + random.IntN(75))
		key := fmt.Sprintf("seeded-%d", step)
		source, destination := accounts[from], accounts[to]
		op := domain.Operation{Kind: domain.Move, Source: source, Destination: destination, Amount: amount}
		if m.balances[source].Available < amount {
			m.reject(key, op, domain.ErrInsufficientFunds)
			continue
		}
		m.apply(key, op, step%5 == 0)
		m.change(source, -amount, 0)
		m.change(destination, amount, 0)
	}
	// This key was rejected at an available balance of 50. Funding the same
	// account now lets a fresh key succeed while the original remains rejected.
	m.apply("refund-merchant", domain.Operation{Kind: domain.Deposit, Source: "cash", Destination: "merchant", Amount: 51}, false)
	m.change("cash", 51, 0)
	m.change("merchant", 51, 0)
	overspend := domain.Operation{Kind: domain.Move, Source: "merchant", Destination: "recipient", Amount: 51}
	m.reject("use-held-funds", overspend, domain.ErrInsufficientFunds)
	m.apply("fresh-key-after-funding", overspend, true)
	m.change("merchant", -51, 0)
	m.change("recipient", 51, 0)
	m.checkBalances()
}

func (m referenceLedger) exerciseConcurrentDuplicates() {
	m.t.Helper()
	m.apply("stress-fund", domain.Operation{Kind: domain.Deposit, Source: "cash", Destination: "stress-payer", Amount: 25}, false)
	m.change("cash", 25, 0)
	m.change("stress-payer", 25, 0)
	const keys, copies, winners = 10, 4, 8
	ctx, cancel := context.WithTimeout(m.t.Context(), 30*time.Second)
	defer cancel()
	start := make(chan struct{})
	type outcome struct {
		key    int
		result domain.Result
		err    error
	}
	outcomes := make(chan outcome, keys*copies)
	op := domain.Operation{Kind: domain.Move, Source: "stress-payer", Destination: "merchant", Amount: 3}
	for i := range keys {
		for range copies {
			go func() {
				<-start
				result, err := applyWithCallerRetry(ctx, m.store, fmt.Sprintf("stress-%d", i), op)
				outcomes <- outcome{key: i, result: result, err: err}
			}()
		}
	}
	close(start)
	var successes, rejections, fresh [keys]int
	var journals [keys]string
	for range keys * copies {
		item := <-outcomes
		switch {
		case item.err == nil:
			successes[item.key]++
			if !item.result.Replayed {
				fresh[item.key]++
			}
			journal := item.result.TransactionID
			if journal == "" || (journals[item.key] != "" && journals[item.key] != journal) {
				m.t.Errorf("stress key %d returned different journals: %q and %q", item.key, journals[item.key], journal)
			}
			journals[item.key] = journal
		case errors.Is(item.err, domain.ErrInsufficientFunds):
			rejections[item.key]++
		default:
			m.t.Errorf("stress key %d: %v", item.key, item.err)
		}
	}
	posted := 0
	for i := range keys {
		switch {
		case successes[i] == copies && fresh[i] == 1 && rejections[i] == 0:
			posted++
		case successes[i] == 0 && fresh[i] == 0 && rejections[i] == copies:
		default:
			m.t.Errorf("stress key %d: %d successful responses, %d fresh commits, %d rejections", i, successes[i], fresh[i], rejections[i])
		}
	}
	if posted != winners {
		m.t.Fatalf("stress posted %d unique journals, want %d", posted, winners)
	}
	m.events[string(domain.Move)] += winners
	m.change("stress-payer", -winners*3, 0)
	m.change("merchant", winners*3, 0)
	m.checkBalances()
}

func applyWithCallerRetry(ctx context.Context, store *postgres.Store, key string, op domain.Operation) (domain.Result, error) {
	for attempt := range 6 {
		result, err := store.Apply(ctx, key, op)
		if !errors.Is(err, domain.ErrBusy) || attempt == 5 {
			return result, err
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return domain.Result{}, ctx.Err()
		case <-timer.C:
		}
	}
	return domain.Result{}, domain.ErrBusy
}

func (m referenceLedger) checkPersistence(pool *pgxpool.Pool) {
	m.t.Helper()
	ctx := m.t.Context()
	report, err := m.store.Reconcile(ctx, 25)
	if err != nil || !report.Clean {
		m.t.Fatalf("reconciliation = %+v, %v", report, err)
	}
	audit, err := m.store.VerifyAudit(ctx)
	if err != nil || !audit.Valid {
		m.t.Fatalf("audit verification = %+v, %v", audit, err)
	}
	outbox := make(map[string]int64, len(m.events))
	var postedJournals int64
	for kind, count := range m.events {
		outbox["ledger."+kind] = count
		switch domain.OperationKind(kind) {
		case domain.Deposit, domain.Withdrawal, domain.Move, domain.Journal, domain.Reverse, domain.PostPending:
			postedJournals += count
		}
	}
	var journalCount int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ledger_transactions`).Scan(&journalCount); err != nil || journalCount != postedJournals {
		m.t.Errorf("journal count = %d, want %d, err %v", journalCount, postedJournals, err)
	}
	for _, check := range []struct {
		query string
		want  map[string]int64
	}{
		{`SELECT event_type, count(*) FROM audit_events GROUP BY event_type`, m.events},
		{`SELECT event_type, count(*) FROM outbox_events GROUP BY event_type`, outbox},
	} {
		rows, err := pool.Query(ctx, check.query)
		if err != nil {
			m.t.Fatal(err)
		}
		got := make(map[string]int64)
		var kind string
		var count int64
		_, err = pgx.ForEachRow(rows, []any{&kind, &count}, func() error {
			got[kind] = count
			return nil
		})
		if err != nil || !maps.Equal(got, check.want) {
			m.t.Errorf("durable events for %q = %v, want %v, err %v", check.query, got, check.want, err)
		}
	}
}

func (m referenceLedger) apply(key string, op domain.Operation, replay bool) domain.Result {
	m.t.Helper()
	result, err := m.store.Apply(m.t.Context(), key, op)
	if err != nil || result.Replayed {
		m.t.Fatalf("fresh %s = %+v, %v", key, result, err)
	}
	m.events[string(op.Kind)]++
	if replay {
		m.assertReplay(key, op, result)
	}
	return result
}

func (m referenceLedger) assertReplay(key string, op domain.Operation, result domain.Result) {
	m.t.Helper()
	replay, err := m.store.Apply(m.t.Context(), key, op)
	result.Replayed = true
	if err != nil || !reflect.DeepEqual(replay, result) {
		m.t.Fatalf("replay %s = %+v, %v, want %+v", key, replay, err, result)
	}
}

func (m referenceLedger) reject(key string, op domain.Operation, expected error) {
	m.t.Helper()
	if _, err := m.store.Apply(m.t.Context(), key, op); !errors.Is(err, expected) {
		m.t.Fatalf("reject %s = %v, want %v", key, err, expected)
	}
}

func (m referenceLedger) change(id string, posted, reserved int64) {
	balance := m.balances[id]
	balance.Posted += posted
	balance.Reserved += reserved
	balance.Available = balance.Posted - balance.Reserved
	m.balances[id] = balance
}

func (m referenceLedger) checkBalances() {
	m.t.Helper()
	for id, expected := range m.balances {
		if got, err := m.store.Balance(m.t.Context(), id); err != nil || got != expected {
			m.t.Errorf("balance %s = %+v, %v, want %+v", id, got, err, expected)
		}
	}
}

func (m referenceLedger) requireState(result domain.Result, state domain.TransferState) {
	m.t.Helper()
	if result.Transfer == nil || result.Transfer.State != state ||
		(state == domain.Pending && result.Transfer.ExpiresAt == nil) ||
		(state == domain.Posted && (result.TransactionID == "" || result.Transfer.LedgerTransactionID != result.TransactionID)) {
		m.t.Fatalf("transfer state %s, result = %+v", state, result)
	}
}
