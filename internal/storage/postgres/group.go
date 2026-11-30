package postgres

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"ledger-engine/internal/domain"
)

// GroupOptions controls the worker and queue for each group-commit shard.
type GroupOptions struct {
	Shards             int
	QueueCapacity      int
	BatchSize          int
	MaxWait            time.Duration
	TransactionTimeout time.Duration
}

func (config GroupOptions) normalize() (GroupOptions, error) {
	if config.Shards == 0 {
		config.Shards = 4
	}
	if config.QueueCapacity == 0 {
		config.QueueCapacity = 1024
	}
	if config.BatchSize == 0 {
		config.BatchSize = 32
	}
	if config.MaxWait == 0 {
		config.MaxWait = 2 * time.Millisecond
	}
	if config.TransactionTimeout == 0 {
		config.TransactionTimeout = 10 * time.Second
	}
	if config.Shards < 1 || config.Shards > 64 || config.QueueCapacity < 1 || config.QueueCapacity > 65536 ||
		config.BatchSize < 1 || config.BatchSize > 4096 || config.MaxWait < 0 || config.MaxWait > 5*time.Second ||
		config.TransactionTimeout < 0 || config.TransactionTimeout > 5*time.Minute {
		return GroupOptions{}, errors.New("invalid group commit options")
	}
	return config, nil
}

type groupStats struct {
	QueueDepth       uint64
	GroupBatches     uint64
	GroupRequests    uint64
	QueueNanos       uint64
	GroupCommitNanos uint64
	DBTransactions   uint64
	DBTxnNanos       uint64
}

const (
	groupWaiting uint32 = iota
	groupRunning
	groupCanceled
)

type groupRequest struct {
	ctx       context.Context
	locks     []string
	exclusive bool
	operation func(context.Context, pgx.Tx) error
	queuedAt  time.Time
	state     atomic.Uint32
	result    chan error
}

type groupWriter struct {
	pool   *pgxpool.Pool
	config GroupOptions
	queues []chan *groupRequest
	ctx    context.Context
	stop   context.CancelFunc
	done   chan struct{}

	mu     sync.Mutex
	closed bool

	queueDepth atomic.Int64
	batches    atomic.Uint64
	requests   atomic.Uint64
	queueNanos atomic.Uint64
	commitTime atomic.Uint64
	dbTxns     atomic.Uint64
	dbTxnNanos atomic.Uint64
}

func newGroupWriter(pool *pgxpool.Pool, config GroupOptions) (*groupWriter, error) {
	config, err := config.normalize()
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, errors.New("group commit requires a connection pool")
	}
	ctx, stop := context.WithCancel(context.Background())
	w := &groupWriter{
		pool: pool, config: config, queues: make([]chan *groupRequest, config.Shards),
		ctx: ctx, stop: stop, done: make(chan struct{}),
	}
	var workers sync.WaitGroup
	for shard := range w.queues {
		queue := make(chan *groupRequest, config.QueueCapacity)
		w.queues[shard] = queue
		workers.Go(func() { w.run(shard, queue) })
	}
	go func() {
		workers.Wait()
		stop()
		close(w.done)
	}()
	return w, nil
}

func accountHash(id string) uint32 {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(id))
	return hash.Sum32()
}

func (w *groupWriter) shardFor(locks []string) int {
	if len(locks) == 0 {
		return 0
	}
	return int(accountHash(locks[0]) % uint32(len(w.queues)))
}

func (w *groupWriter) submit(ctx context.Context, locks []string, exclusive bool,
	operation func(context.Context, pgx.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	req := &groupRequest{
		ctx: ctx, locks: slices.Clone(locks), exclusive: exclusive, operation: operation,
		queuedAt: time.Now(), result: make(chan error, 1),
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return fmt.Errorf("%w: group commit queue is closed", domain.ErrBusy)
	}
	queue := w.queues[w.shardFor(locks)]
	w.queueDepth.Add(1)
	select {
	case queue <- req:
		w.mu.Unlock()
	default:
		w.queueDepth.Add(-1)
		w.mu.Unlock()
		return fmt.Errorf("%w: group commit queue is full", domain.ErrBusy)
	}
	select {
	case err := <-req.result:
		return err
	case <-ctx.Done():
		if req.state.CompareAndSwap(groupWaiting, groupCanceled) {
			return ctx.Err()
		}
		// A running operation owns its transaction outcome. Waiting also keeps
		// callback arguments and result variables safe across cancellation.
		return <-req.result
	}
}

func (w *groupWriter) close(ctx context.Context) error {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		for _, queue := range w.queues {
			close(queue)
		}
	}
	w.mu.Unlock()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		w.stop()
		return ctx.Err()
	}
}

func (w *groupWriter) stats() groupStats {
	return groupStats{
		QueueDepth: uint64(w.queueDepth.Load()), GroupBatches: w.batches.Load(), GroupRequests: w.requests.Load(),
		QueueNanos: w.queueNanos.Load(), GroupCommitNanos: w.commitTime.Load(),
		DBTransactions: w.dbTxns.Load(), DBTxnNanos: w.dbTxnNanos.Load(),
	}
}

func (w *groupWriter) run(shard int, queue <-chan *groupRequest) {
	for first := range queue {
		w.queueDepth.Add(-1)
		batch := make([]*groupRequest, 1, w.config.BatchSize)
		batch[0] = first
		if w.config.BatchSize > 1 {
			timer := time.NewTimer(w.config.MaxWait)
		collect:
			for len(batch) < w.config.BatchSize {
				select {
				case req, ok := <-queue:
					if !ok {
						break collect
					}
					w.queueDepth.Add(-1)
					batch = append(batch, req)
				case <-timer.C:
					break collect
				case <-w.ctx.Done():
					break collect
				}
			}
			timer.Stop()
		}
		outcomes, err := w.commitBatch(shard, batch)
		for index, req := range batch {
			if err != nil {
				req.result <- err
			} else {
				req.result <- outcomes[index]
			}
		}
	}
}

const groupLockNamespace int32 = 0x4c454447

func lockGroupAccounts(ctx context.Context, tx pgx.Tx, batch []*groupRequest) (bool, error) {
	keys := make(map[int32]struct{})
	exclusive, active := false, false
	for _, req := range batch {
		if req.ctx.Err() != nil || req.state.Load() != groupWaiting {
			continue
		}
		active = true
		exclusive = exclusive || req.exclusive
		for _, id := range req.locks {
			key := int32(accountHash(id) & 0x7fffffff)
			if key == 0 {
				key = 1
			}
			keys[key] = struct{}{}
		}
	}
	if !active {
		return false, nil
	}
	// Zero is the gate shared by ordinary batches and held exclusively by
	// operations whose ledger accounts are not known in advance.
	if exclusive {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, 0)`, groupLockNamespace)
		return true, err
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared($1, 0)`, groupLockNamespace); err != nil {
		return false, err
	}
	ordered := make([]int32, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	slices.Sort(ordered)
	for _, key := range ordered {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, groupLockNamespace, key); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (w *groupWriter) commitBatch(shard int, batch []*groupRequest) ([]error, error) {
	started := time.Now()
	defer func() {
		w.dbTxns.Add(1)
		w.dbTxnNanos.Add(uint64(time.Since(started).Nanoseconds()))
	}()
	ctx, cancel := context.WithTimeout(w.ctx, w.config.TransactionTimeout)
	defer cancel()
	ctx = context.WithValue(ctx, groupAuditShardKey{}, shard)
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = on`); err != nil {
		return nil, err
	}
	var startedAt time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&startedAt); err != nil {
		return nil, err
	}
	active, err := lockGroupAccounts(ctx, tx, batch)
	if err != nil {
		return nil, err
	}
	outcomes := make([]error, len(batch))
	if !active {
		for index, req := range batch {
			outcomes[index] = req.ctx.Err()
		}
		return outcomes, nil
	}
	processed, committed := 0, 0
	for index, req := range batch {
		if req.ctx.Err() != nil || !req.state.CompareAndSwap(groupWaiting, groupRunning) {
			outcomes[index] = req.ctx.Err()
			continue
		}
		processed++
		w.queueNanos.Add(uint64(time.Since(req.queuedAt).Nanoseconds()))
		savepoint, err := tx.Begin(ctx)
		if err != nil {
			return nil, err
		}
		outcomes[index] = req.operation(ctx, savepoint)
		if outcomes[index] != nil {
			if err := savepoint.Rollback(ctx); err != nil {
				return nil, err
			}
			continue
		}
		if err := savepoint.Commit(ctx); err != nil {
			return nil, err
		}
		committed++
	}
	if processed == 0 {
		return outcomes, nil
	}
	if _, err := tx.Exec(ctx, `INSERT INTO group_commit_batches (id,shard,request_count,committed_count,started_at)
		VALUES ($1,$2,$3,$4,$5)`, domain.NewID(), shard, processed, committed, startedAt); err != nil {
		return nil, err
	}
	committing := time.Now()
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	w.commitTime.Add(uint64(time.Since(committing).Nanoseconds()))
	w.batches.Add(1)
	w.requests.Add(uint64(processed))
	return outcomes, nil
}
