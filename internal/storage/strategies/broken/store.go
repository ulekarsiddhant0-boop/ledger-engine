// Package broken implements an intentionally incorrect experiment. It accepts
// only explicitly enabled, disposable schemas and is never used by the service.
package broken

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

var ErrDisabled = errors.New("broken baseline requires explicit enablement and a disposable test or benchmark schema")

var generatedSchema = regexp.MustCompile(`^[tb]_[a-z2-7]{26,48}$`)

// Store posts same-currency wallet moves inside an isolated experiment. It
// deliberately calculates replacements from unlocked reads and writes them
// only after taking the implicit UPDATE locks in stable account order.
type Store struct {
	pool      *pgxpool.Pool
	accounts  pgx.Identifier
	movements string
	entries   string
}

// Open creates fresh experimental tables in a generated t_ or b_ schema of
// a database ending in _test or named ledger_bench[_...]. The caller owns the
// pool and disposable schema. Tables are always schema-qualified.
func Open(ctx context.Context, pool *pgxpool.Pool, enabled bool) (*Store, error) {
	if !enabled || pool == nil {
		return nil, ErrDisabled
	}
	config := pool.Config().ConnConfig
	schema := config.RuntimeParams["search_path"]
	if !disposable(config.Database, schema) {
		return nil, ErrDisabled
	}
	var database string
	var activeSchema *string
	if err := pool.QueryRow(ctx, "SELECT current_database(), current_schema()").Scan(&database, &activeSchema); err != nil {
		return nil, err
	}
	if database != config.Database || activeSchema == nil || *activeSchema != schema {
		return nil, ErrDisabled
	}
	s := &Store{
		pool:      pool,
		accounts:  pgx.Identifier{schema, "broken_accounts"},
		movements: pgx.Identifier{schema, "broken_movements"}.Sanitize(),
		entries:   pgx.Identifier{schema, "broken_entries"}.Sanitize(),
	}
	if err := s.initialize(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func disposable(database, schema string) bool {
	return generatedSchema.MatchString(schema) && (strings.HasSuffix(database, "_test") ||
		database == "ledger_bench" || strings.HasPrefix(database, "ledger_bench_"))
}

func (s *Store) initialize(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	accounts := s.accounts.Sanitize()
	if _, err := tx.Exec(ctx, `CREATE TABLE `+accounts+` (
		id text COLLATE "C" PRIMARY KEY,
		opening bigint NOT NULL CHECK (opening >= 0),
		posted bigint NOT NULL CHECK (posted >= 0)
	)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE `+s.movements+` (
		id text PRIMARY KEY,
		request_key text NOT NULL UNIQUE,
		source text NOT NULL REFERENCES `+accounts+`(id),
		destination text NOT NULL REFERENCES `+accounts+`(id),
		amount bigint NOT NULL CHECK (amount > 0),
		created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
		CHECK (source <> destination)
	)`); err != nil {
		return err
	}
	// One immutable movement as written by this store defines two equal legs.
	// The account balance projection is calculated separately by Move.
	if _, err := tx.Exec(ctx, `CREATE VIEW `+s.entries+` AS
		SELECT id AS movement_id, source AS account_id, 'debit' AS side, amount FROM `+s.movements+`
		UNION ALL
		SELECT id, destination, 'credit', amount FROM `+s.movements); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type SeedAccount struct {
	ID      string
	Opening int64
}

func (s *Store) Seed(ctx context.Context, accounts []SeedAccount) error {
	for _, account := range accounts {
		if !domain.ValidID(account.ID) || account.Opening < 0 {
			return domain.ErrInvalid
		}
	}
	_, err := s.pool.CopyFrom(ctx, s.accounts, []string{"id", "opening", "posted"},
		pgx.CopyFromSlice(len(accounts), func(index int) ([]any, error) {
			account := accounts[index]
			return []any{account.ID, account.Opening, account.Opening}, nil
		}))
	return err
}

// Move supports USD wallet transfers and replays successful request keys. The
// two authoritative entries commit atomically with stale balance replacements.
func (s *Store) Move(ctx context.Context, key, source, destination string, amount int64) (domain.Result, error) {
	return s.move(ctx, key, source, destination, amount, nil)
}

func (s *Store) move(ctx context.Context, key, source, destination string, amount int64,
	afterRead func(context.Context) error) (domain.Result, error) {
	op := domain.Operation{Kind: domain.Move, Source: source, Destination: destination, Amount: amount}
	if !domain.ValidID(key) {
		return domain.Result{}, domain.ErrInvalid
	}
	if err := op.Validate(); err != nil {
		return domain.Result{}, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Result{}, err
	}
	defer tx.Rollback(ctx)
	var id string
	var created time.Time
	err = tx.QueryRow(ctx, `INSERT INTO `+s.movements+` (id,request_key,source,destination,amount)
		SELECT $1,$2,$3,$4,$5 WHERE (SELECT count(*) FROM `+s.accounts.Sanitize()+` WHERE id IN ($3,$4))=2
		ON CONFLICT (request_key) DO NOTHING RETURNING id,created_at`, domain.NewID(), key, source, destination, amount).
		Scan(&id, &created)
	replayed := errors.Is(err, pgx.ErrNoRows)
	if replayed {
		var originalSource, originalDestination string
		var originalAmount int64
		err = tx.QueryRow(ctx, `SELECT id,source,destination,amount,created_at FROM `+s.movements+` WHERE request_key=$1`, key).
			Scan(&id, &originalSource, &originalDestination, &originalAmount, &created)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Result{}, domain.ErrNotFound
		}
		if err == nil && (originalSource != source || originalDestination != destination || originalAmount != amount) {
			return domain.Result{}, domain.ErrConflict
		}
	}
	if err != nil {
		return domain.Result{}, err
	}
	if !replayed {
		if err := s.replaceBalances(ctx, tx, op, afterRead); err != nil {
			return domain.Result{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Result{}, err
	}
	created = created.UTC()
	transfer := domain.Transfer{ID: id, Source: source, Destination: destination, Currency: "USD", Amount: amount,
		State: domain.Posted, CreatedAt: created, ResolvedAt: &created, LedgerTransactionID: id}
	return domain.Result{TransactionID: id, Transfer: &transfer, Replayed: replayed}, nil
}

func (s *Store) replaceBalances(ctx context.Context, tx pgx.Tx, op domain.Operation, afterRead func(context.Context) error) error {
	var source, destination int64
	accounts := s.accounts.Sanitize()
	err := tx.QueryRow(ctx, `SELECT source.posted,destination.posted
		FROM `+accounts+` source CROSS JOIN `+accounts+` destination
		WHERE source.id=$1 AND destination.id=$2`, op.Source, op.Destination).Scan(&source, &destination)
	if err != nil {
		return err
	}
	if source < op.Amount {
		return domain.ErrInsufficientFunds
	}
	credit, err := domain.Add(destination, op.Amount)
	if err != nil {
		return err
	}
	if afterRead != nil {
		if err := afterRead(ctx); err != nil {
			return err
		}
	}
	firstID, secondID := op.Source, op.Destination
	firstValue, secondValue := source-op.Amount, credit
	if secondID < firstID {
		firstID, secondID = secondID, firstID
		firstValue, secondValue = secondValue, firstValue
	}
	// PostgreSQL locks each row before this assignment, but the replacement
	// is computed from an older read. A concurrent posted movement is lost.
	update := `UPDATE ` + accounts + ` SET posted=$2 WHERE id=$1`
	if _, err := tx.Exec(ctx, update, firstID, firstValue); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, update, secondID, secondValue)
	return err
}

type Discrepancy struct {
	AccountID string `json:"account_id"`
	Posted    int64  `json:"posted"`
	Expected  string `json:"expected"`
}

// Reconcile uses one statement snapshot and numeric arithmetic to compare the
// materialized balance with opening balance and all committed ledger legs.
func (s *Store) Reconcile(ctx context.Context) ([]Discrepancy, error) {
	rows, err := s.pool.Query(ctx, `WITH computed AS (
		SELECT a.id,a.posted,a.opening::numeric + COALESCE(SUM(CASE e.side
			WHEN 'credit' THEN e.amount::numeric WHEN 'debit' THEN -e.amount::numeric END),0) AS expected
		FROM `+s.accounts.Sanitize()+` a LEFT JOIN `+s.entries+` e ON a.id=e.account_id
		GROUP BY a.id,a.posted,a.opening
	)
	SELECT id,posted,expected::text FROM computed WHERE posted<>expected ORDER BY id`)
	if err != nil {
		return nil, err
	}
	discrepancies, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Discrepancy])
	if err != nil {
		return nil, fmt.Errorf("reconcile broken baseline: %w", err)
	}
	return discrepancies, nil
}
