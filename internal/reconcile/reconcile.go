// Package reconcile checks the journal and its projections in one PostgreSQL snapshot.
package reconcile

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

const MaxFindings = 1000

type Finding struct {
	Code          string  `json:"code"`
	AccountID     string  `json:"account_id,omitempty"`
	Shard         *int    `json:"shard,omitempty"`
	TransactionID string  `json:"transaction_id,omitempty"`
	TransferID    string  `json:"transfer_id,omitempty"`
	Currency      string  `json:"currency,omitempty"`
	Expected      *string `json:"expected,omitempty"`
	Actual        *string `json:"actual,omitempty"`
}

type Report struct {
	SnapshotAt    time.Time `json:"snapshot_at"`
	Clean         bool      `json:"clean"`
	TotalFindings int64     `json:"total_findings"`
	Findings      []Finding `json:"findings"`
}

//go:embed findings.sql
var findingsSQL string

// Run limits the returned detail rows while retaining the full discrepancy count.
func Run(ctx context.Context, pool *pgxpool.Pool, limit int) (Report, error) {
	if limit < 1 || limit > MaxFindings {
		return Report{}, domain.ErrInvalid
	}
	var report Report
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, pool, options, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT statement_timestamp()").Scan(&report.SnapshotAt); err != nil {
			return fmt.Errorf("record reconciliation snapshot time: %w", err)
		}
		report.SnapshotAt = report.SnapshotAt.UTC()
		report.Findings = make([]Finding, 0)
		rows, err := tx.Query(ctx, findingsSQL, limit)
		if err != nil {
			return fmt.Errorf("query reconciliation findings: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var finding Finding
			if err := rows.Scan(&finding.Code, &finding.AccountID, &finding.Shard, &finding.TransactionID,
				&finding.TransferID, &finding.Currency, &finding.Expected, &finding.Actual, &report.TotalFindings); err != nil {
				return fmt.Errorf("read reconciliation finding: %w", err)
			}
			report.Findings = append(report.Findings, finding)
		}
		return rows.Err()
	})
	if err != nil {
		return Report{}, err
	}
	report.Clean = report.TotalFindings == 0
	return report, nil
}
