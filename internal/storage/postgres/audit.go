package postgres

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/audit"
	"ledger-engine/internal/domain"
)

type groupAuditShardKey struct{}

const auditPartitions = 64

func appendAudit(ctx context.Context, tx pgx.Tx, routeKey, kind, transactionID string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	shard := int(accountHash(routeKey) % auditPartitions)
	if worker, grouped := ctx.Value(groupAuditShardKey{}).(int); grouped {
		// A batch only locks its worker's chain, including across requests.
		shard = auditPartitions + worker
	}
	event := audit.Event{Shard: shard, ID: domain.NewID(), Type: kind, TransactionID: transactionID, Payload: payload}
	err = tx.QueryRow(ctx, `SELECT sequence + 1, head_hash, clock_timestamp()
		FROM audit_chain_heads WHERE shard = $1 FOR UPDATE`, shard).
		Scan(&event.Sequence, &event.PreviousHash, &event.OccurredAt)
	if err != nil {
		return err
	}
	event.OccurredAt = event.OccurredAt.UTC()
	digest := audit.Hash(event)
	_, err = tx.Exec(ctx, `INSERT INTO audit_events
		(shard, sequence, event_id, event_type, transaction_id, payload, previous_hash, event_hash, occurred_at)
		VALUES ($1,$2,$3,$4,NULLIF($5,''),$6,$7,$8,$9)`, shard, event.Sequence, event.ID,
		kind, transactionID, payload, event.PreviousHash, digest[:], event.OccurredAt)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE audit_chain_heads SET sequence=$2, head_hash=$3 WHERE shard=$1`, shard, event.Sequence, digest[:])
	return err
}

const auditFields = `shard, sequence, event_id, event_type, COALESCE(transaction_id,''),
	payload, previous_hash, event_hash, occurred_at`

func auditEvent(row pgx.CollectableRow) (audit.Event, error) {
	var event audit.Event
	var payload []byte
	var at time.Time
	err := row.Scan(&event.Shard, &event.Sequence, &event.ID, &event.Type, &event.TransactionID,
		&payload, &event.PreviousHash, &event.Hash, &at)
	event.Payload = payload
	event.OccurredAt = at.UTC()
	return event, err
}

func (s *Store) Audit(ctx context.Context, shard *int, after int64, limit int) ([]audit.Event, error) {
	if limit < 1 || limit > 500 || after < 0 || (shard == nil && after != 0) || (shard != nil && (*shard < 0 || *shard > 2147483647)) {
		return nil, domain.ErrInvalid
	}
	rows, err := s.pool.Query(ctx, `SELECT `+auditFields+`
		FROM audit_events WHERE ($1::integer IS NULL OR shard=$1) AND sequence>$2
		ORDER BY shard,sequence LIMIT $3`, shard, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.AppendRows(make([]audit.Event, 0), rows, auditEvent)
}

func (s *Store) auditSnapshot(ctx context.Context, header func(audit.Snapshot) error, visit func(audit.Event) error) error {
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT shard, sequence, head_hash FROM audit_chain_heads ORDER BY shard`)
		if err != nil {
			return err
		}
		heads, err := pgx.CollectRows(rows, pgx.RowToStructByPos[audit.Head])
		if err != nil {
			return err
		}
		if err := header(audit.Snapshot{Version: 1, Heads: heads}); err != nil {
			return err
		}
		rows, err = tx.Query(ctx, `SELECT `+auditFields+` FROM audit_events ORDER BY shard,sequence`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			event, err := auditEvent(rows)
			if err != nil {
				return err
			}
			if err := visit(event); err != nil {
				return err
			}
		}
		return rows.Err()
	})
}

func (s *Store) VerifyAudit(ctx context.Context) (audit.Report, error) {
	var verifier *audit.Verifier
	err := s.auditSnapshot(ctx, func(snapshot audit.Snapshot) error {
		verifier = audit.NewVerifier(snapshot)
		return nil
	}, func(event audit.Event) error {
		verifier.Add(event)
		return nil
	})
	if err != nil {
		return audit.Report{}, err
	}
	return verifier.Finish(), nil
}

func (s *Store) ExportAudit(ctx context.Context, output io.Writer) error {
	encoder := json.NewEncoder(output)
	return s.auditSnapshot(ctx, func(snapshot audit.Snapshot) error {
		return encoder.Encode(snapshot)
	}, func(event audit.Event) error {
		return encoder.Encode(event)
	})
}
