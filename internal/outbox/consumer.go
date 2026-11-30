package outbox

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/domain"
)

// ConsumeOnce records delivery and applies a database effect in one transaction.
// The effect is skipped when this consumer already committed the same event ID.
func (q *Queue) ConsumeOnce(ctx context.Context, consumer string, event Event,
	apply func(context.Context, pgx.Tx, Event) error) (bool, error) {
	if !domain.ValidID(consumer) || !domain.ValidID(event.ID) || apply == nil {
		return false, errors.New("outbox consumer requires valid IDs and a transactional handler")
	}
	applied := false
	err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		inserted, err := tx.Exec(ctx, `INSERT INTO outbox_inbox (consumer, event_id)
			VALUES ($1, $2) ON CONFLICT (consumer, event_id) DO NOTHING`, consumer, event.ID)
		if err != nil || inserted.RowsAffected() == 0 {
			return err
		}
		applied = true
		return apply(ctx, tx, event)
	})
	return applied && err == nil, err
}

// RunSampleBatch processes one batch using the sample's event-count projection.
// A delivery can be seen again if its acknowledgement is interrupted.
func (q *Queue) RunSampleBatch(ctx context.Context, limit int) (int, error) {
	const consumer = "ledger-sample"
	deliveries, err := q.Claim(ctx, limit)
	if err != nil {
		return 0, err
	}
	acknowledged := 0
	var failures error
	for _, delivery := range deliveries {
		if err := ctx.Err(); err != nil {
			return acknowledged, errors.Join(failures, err)
		}
		_, err := q.ConsumeOnce(ctx, consumer, delivery.Event, func(ctx context.Context, tx pgx.Tx, event Event) error {
			_, err := tx.Exec(ctx, `INSERT INTO outbox_sample_counts (consumer, event_type, event_count)
				VALUES ($1, $2, 1) ON CONFLICT (consumer, event_type) DO UPDATE
				SET event_count = outbox_sample_counts.event_count + 1`, consumer, event.Type)
			return err
		})
		if err != nil {
			failures = errors.Join(failures, err, q.Retry(ctx, delivery, err))
			continue
		}
		if err := q.Acknowledge(ctx, delivery); err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		acknowledged++
	}
	return acknowledged, failures
}
