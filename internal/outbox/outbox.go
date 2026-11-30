// Package outbox records financial events and leases them for at-least-once delivery.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

// Record belongs inside the same transaction as the new financial outcome.
func Record(ctx context.Context, tx pgx.Tx, eventType string, result domain.Result) error {
	aggregateType, aggregateID := "transaction", result.TransactionID
	if result.Transfer != nil {
		aggregateType, aggregateID = "transfer", result.Transfer.ID
	}
	if eventType == "" || aggregateID == "" {
		return errors.New("outbox event requires a type and aggregate ID")
	}
	payload, err := json.Marshal(struct {
		Version int           `json:"version"`
		Result  domain.Result `json:"result"`
	}{Version: 1, Result: result})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox_events
		(id, aggregate_type, aggregate_id, event_type, ledger_transaction_id, payload)
		VALUES ($1, $2, $3, $4, NULLIF($5, ''), $6)`,
		domain.NewID(), aggregateType, aggregateID, "ledger."+eventType, result.TransactionID, payload)
	return err
}

type Event struct {
	ID                  string          `json:"id"`
	AggregateType       string          `json:"aggregate_type"`
	AggregateID         string          `json:"aggregate_id"`
	Type                string          `json:"event_type"`
	LedgerTransactionID string          `json:"ledger_transaction_id,omitempty"`
	Payload             json.RawMessage `json:"payload"`
	CreatedAt           time.Time       `json:"created_at"`
}

type Delivery struct {
	Event
	Attempts    int
	LeaseToken  string
	LeasedUntil time.Time
}

type Options struct {
	Lease       time.Duration
	MaxAttempts int
	RetryBase   time.Duration
	RetryMax    time.Duration
}

type Queue struct {
	pool    *pgxpool.Pool
	options Options
}

func New(pool *pgxpool.Pool, options Options) (*Queue, error) {
	if options.Lease == 0 {
		options.Lease = 30 * time.Second
	}
	if options.MaxAttempts == 0 {
		options.MaxAttempts = 8
	}
	if options.RetryBase == 0 {
		options.RetryBase = time.Second
	}
	if options.RetryMax == 0 {
		options.RetryMax = time.Minute
	}
	if options.Lease < time.Microsecond || options.MaxAttempts < 1 || options.MaxAttempts > 100 ||
		options.RetryBase < time.Microsecond || options.RetryMax < options.RetryBase {
		return nil, errors.New("invalid outbox lease or retry settings")
	}
	return &Queue{pool: pool, options: options}, nil
}

// Claim leases a batch atomically and closes expired leases at the attempt limit.
func (q *Queue) Claim(ctx context.Context, limit int) ([]Delivery, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("outbox claim limit must be between 1 and 1000")
	}
	rows, err := q.pool.Query(ctx, `WITH exhausted AS (
		SELECT id FROM outbox_events
		WHERE published_at IS NULL AND failed_at IS NULL AND attempts >= $2
			AND COALESCE(leased_until, available_at) <= statement_timestamp()
		ORDER BY available_at, id LIMIT $1 FOR UPDATE SKIP LOCKED
	), dead_lettered AS (
		UPDATE outbox_events e SET failed_at = clock_timestamp(), lease_token = NULL, leased_until = NULL,
			last_error = CASE WHEN leased_until IS NOT NULL THEN 'lease expired on final attempt'
				ELSE COALESCE(last_error, 'attempt limit reached') END
		FROM exhausted WHERE e.id = exhausted.id
	), ready AS (
		SELECT id FROM outbox_events
		WHERE published_at IS NULL AND failed_at IS NULL AND attempts < $2
			AND available_at <= statement_timestamp()
			AND (leased_until IS NULL OR leased_until <= statement_timestamp())
		ORDER BY available_at, id LIMIT $1 FOR UPDATE SKIP LOCKED
	)
	UPDATE outbox_events e SET attempts = e.attempts + 1, lease_token = $3,
		leased_until = clock_timestamp() + ($4::bigint * interval '1 microsecond')
	FROM ready WHERE e.id = ready.id
	RETURNING e.id, e.aggregate_type, e.aggregate_id, e.event_type,
		COALESCE(e.ledger_transaction_id, ''), e.payload, e.created_at, e.attempts, e.lease_token, e.leased_until`,
		limit, q.options.MaxAttempts, domain.NewID(), q.options.Lease.Microseconds())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Delivery, error) {
		var delivery Delivery
		err := row.Scan(&delivery.ID, &delivery.AggregateType, &delivery.AggregateID, &delivery.Type,
			&delivery.LedgerTransactionID, &delivery.Payload, &delivery.CreatedAt, &delivery.Attempts,
			&delivery.LeaseToken, &delivery.LeasedUntil)
		delivery.CreatedAt = delivery.CreatedAt.UTC()
		delivery.LeasedUntil = delivery.LeasedUntil.UTC()
		return delivery, err
	})
}

var ErrLeaseLost = errors.New("outbox delivery lease lost")

const ownedLease = ` WHERE id = $1 AND lease_token = $2 AND leased_until > clock_timestamp()`

// Acknowledge marks a completed delivery after the consumer commits its effect.
func (q *Queue) Acknowledge(ctx context.Context, delivery Delivery) error {
	return q.updateDelivery(ctx, delivery, `UPDATE outbox_events SET published_at = clock_timestamp(),
		lease_token = NULL, leased_until = NULL, last_error = NULL`+ownedLease)
}

// Retry releases the lease and delays the next claim, or fails the event on the final attempt.
func (q *Queue) Retry(ctx context.Context, delivery Delivery, cause error) error {
	if cause == nil {
		return errors.New("outbox retry requires a failure reason")
	}
	delay := q.options.RetryBase
	for attempt := 1; attempt < delivery.Attempts && delay < q.options.RetryMax; attempt++ {
		delay += min(delay, q.options.RetryMax-delay)
	}
	reason := strings.ReplaceAll(strings.ToValidUTF8(cause.Error(), "?"), "\x00", "?")
	const maxReasonBytes = 2048
	if len(reason) > maxReasonBytes {
		end := maxReasonBytes
		for !utf8.RuneStart(reason[end]) {
			end--
		}
		reason = reason[:end]
	}
	return q.updateDelivery(ctx, delivery, `UPDATE outbox_events SET
		failed_at = CASE WHEN attempts >= $3 THEN clock_timestamp() END,
		available_at = CASE WHEN attempts >= $3 THEN available_at
			ELSE clock_timestamp() + ($4::bigint * interval '1 microsecond') END,
		lease_token = NULL, leased_until = NULL, last_error = $5`+ownedLease,
		q.options.MaxAttempts, delay.Microseconds(), reason)
}

func (q *Queue) updateDelivery(ctx context.Context, delivery Delivery, query string, parameters ...any) error {
	args := append([]any{delivery.ID, delivery.LeaseToken}, parameters...)
	updated, err := q.pool.Exec(ctx, query, args...)
	if err != nil {
		return err
	}
	if updated.RowsAffected() != 1 {
		return fmt.Errorf("%w: %s", ErrLeaseLost, delivery.ID)
	}
	return nil
}
