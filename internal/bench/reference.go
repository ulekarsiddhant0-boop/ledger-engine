package bench

import (
	"context"
	"fmt"
	"maps"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
	"ledger-engine/internal/reconcile"
	"ledger-engine/internal/storage/strategies/broken"
)

type amounts struct {
	posted   int64
	reserved int64
}

// The reference uses seeded amounts and acknowledged requests only. It does not
// derive expected balances from ledger tables or use the posting planner.
type reference struct {
	balances map[string]amounts
	posts    map[string]struct{}
	check    Correctness
}

func newReference(opening map[string]int64) *reference {
	model := &reference{balances: make(map[string]amounts, len(opening)), posts: make(map[string]struct{})}
	for id, amount := range opening {
		model.balances[id] = amounts{posted: amount}
	}
	return model
}

func (r *reference) mismatch(format string, args ...any) {
	r.check.ReferenceMismatches++
	if len(r.check.Issues) < 20 {
		r.check.Issues = append(r.check.Issues, fmt.Sprintf(format, args...))
	}
}

func (r *reference) addTransaction(id string) {
	_, known := r.posts[id]
	if known || id == "" {
		r.mismatch("missing or duplicate acknowledged transaction ID %q", id)
		return
	}
	r.posts[id] = struct{}{}
}

func (r *reference) record(job execution) {
	if job.count == 0 || job.samples[0].outcome != "ok" {
		return
	}
	first := job.samples[0]
	r.recordNew(first, first.operation)
	if job.count != 2 || job.samples[1].outcome != "ok" {
		return
	}
	second := job.samples[1]
	if second.key == first.key {
		if !second.result.Replayed || second.result.TransactionID != first.result.TransactionID {
			r.mismatch("request %s did not replay its original transaction", second.key)
		}
		return
	}
	r.recordNew(second, first.operation)
}

func (r *reference) recordNew(request sample, first domain.Operation) {
	if request.result.Replayed {
		r.mismatch("first use of request key %s unexpectedly replayed", request.key)
		return
	}
	op := request.operation
	switch op.Kind {
	case domain.Move:
		r.change(op.Source, -op.Amount, 0)
		r.change(op.Destination, op.Amount, 0)
	case domain.Deposit:
		r.change(op.Source, op.Amount, 0)
		r.change(op.Destination, op.Amount, 0)
	case domain.Withdrawal:
		r.change(op.Source, -op.Amount, 0)
		r.change(op.Destination, -op.Amount, 0)
	case domain.Journal:
		for _, entry := range op.Entries {
			delta := -entry.Amount
			if entry.Side == domain.Credit {
				delta = entry.Amount
			}
			r.change(entry.AccountID, delta, 0)
		}
	case domain.Reserve:
		r.change(op.Source, 0, op.Amount)
	case domain.PostPending:
		r.change(first.Source, -first.Amount, -first.Amount)
		r.change(first.Destination, first.Amount, 0)
	case domain.VoidPending:
		r.change(first.Source, 0, -first.Amount)
	case domain.Reverse:
		r.change(first.Source, first.Amount, 0)
		r.change(first.Destination, -first.Amount, 0)
	}
	if op.Kind != domain.Reserve && op.Kind != domain.VoidPending {
		r.addTransaction(request.result.TransactionID)
	} else if request.result.TransactionID != "" || request.result.Transfer == nil {
		r.mismatch("request %s returned invalid state for %s", request.key, op.Kind)
	}
}

func (r *reference) change(id string, posted, reserved int64) {
	amount, ok := r.balances[id]
	if !ok {
		r.mismatch("unseeded reference account %s", id)
		return
	}
	// Workload and opening-balance limits keep all independent sums in range.
	r.balances[id] = amounts{posted: amount.posted + posted, reserved: amount.reserved + reserved}
}

func (r *reference) verify(ctx context.Context, pool *pgxpool.Pool, baseline *broken.Store) (Correctness, error) {
	balanceSQL := `SELECT account_id, SUM(posted)::bigint, SUM(reserved)::bigint
		FROM account_balances GROUP BY account_id ORDER BY account_id`
	postsSQL := `SELECT id FROM ledger_transactions WHERE state = 'POSTED' ORDER BY id`
	if baseline == nil {
		report, err := reconcile.Run(ctx, pool, 20)
		if err != nil {
			return r.check, err
		}
		r.check.ReconciliationFindings = report.TotalFindings
		for _, finding := range report.Findings {
			ids := []string{finding.AccountID, finding.TransactionID, finding.TransferID}
			r.check.Issues = append(r.check.Issues, fmt.Sprintf("reconciliation: %s %s", finding.Code, strings.TrimSpace(strings.Join(ids, " "))))
		}
	} else {
		report, err := baseline.Reconcile(ctx)
		if err != nil {
			return r.check, err
		}
		r.check.ReconciliationFindings = int64(len(report))
		for _, finding := range report[:min(20, len(report))] {
			r.check.Issues = append(r.check.Issues, fmt.Sprintf("reconciliation: %s expected %s posted, observed %d", finding.AccountID, finding.Expected, finding.Posted))
		}
		balanceSQL = `SELECT id, posted, 0::bigint FROM broken_accounts ORDER BY id`
		postsSQL = `SELECT id FROM broken_movements ORDER BY id`
	}
	if err := r.verifyBalances(ctx, pool, balanceSQL); err != nil {
		return r.check, err
	}
	if err := r.verifyTransactions(ctx, pool, postsSQL); err != nil {
		return r.check, err
	}
	r.check.OK = r.check.ReconciliationFindings == 0 && r.check.ReferenceMismatches == 0
	return r.check, nil
}

func (r *reference) verifyBalances(ctx context.Context, pool *pgxpool.Pool, sql string) error {
	balances := maps.Clone(r.balances)
	rows, err := pool.Query(ctx, sql)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var actual amounts
		if err := rows.Scan(&id, &actual.posted, &actual.reserved); err != nil {
			return err
		}
		expected, found := balances[id]
		if !found || expected != actual {
			r.mismatch("%s reference posted/reserved %d/%d, observed %d/%d", id,
				expected.posted, expected.reserved, actual.posted, actual.reserved)
		}
		delete(balances, id)
	}
	if len(balances) > 0 {
		r.mismatch("%d reference accounts missing from database", len(balances))
	}
	return rows.Err()
}

func (r *reference) verifyTransactions(ctx context.Context, pool *pgxpool.Pool, sql string) error {
	posts := maps.Clone(r.posts)
	r.check.ExpectedTransactions = len(posts)
	rows, err := pool.Query(ctx, sql)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		r.check.ActualTransactions++
		if _, found := posts[id]; !found {
			r.mismatch("unexpected committed transaction %s", id)
		}
		delete(posts, id)
	}
	if len(posts) > 0 {
		r.mismatch("%d acknowledged transactions missing from database", len(posts))
	}
	return rows.Err()
}
