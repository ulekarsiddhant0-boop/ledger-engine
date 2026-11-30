package main

import (
	"sync/atomic"
	"time"

	"ledger-engine/internal/api"
	"ledger-engine/internal/storage/postgres"
)

func ledgerMetrics(store *postgres.Store, expired *atomic.Uint64) []api.Metric {
	s := store.Stats()
	return []api.Metric{
		{Name: "ledger_balance_lock_seconds_total", Counter: true, Value: float64(s.LockNanos) / float64(time.Second)},
		{Name: "ledger_db_transaction_seconds_total", Counter: true, Value: float64(s.DBTransactionNanos) / float64(time.Second)},
		{Name: "ledger_db_transactions_total", Counter: true, Value: float64(s.DBTransactions)},
		{Name: "ledger_serialization_retries_total", Counter: true, Value: float64(s.SerializationRetries)},
		{Name: "ledger_deadlocks_total", Counter: true, Value: float64(s.Deadlocks)},
		{Name: "ledger_deadlock_retries_total", Counter: true, Value: float64(s.DeadlockRetries)},
		{Name: "ledger_retry_exhausted_total", Counter: true, Value: float64(s.RetryExhausted)},
		{Name: "ledger_group_queue_depth", Value: float64(s.QueueDepth)},
		{Name: "ledger_group_batches_total", Counter: true, Value: float64(s.GroupBatches)},
		{Name: "ledger_group_requests_total", Counter: true, Value: float64(s.GroupRequests)},
		{Name: "ledger_group_queue_seconds_total", Counter: true, Value: float64(s.QueueNanos) / float64(time.Second)},
		{Name: "ledger_group_commit_seconds_total", Counter: true, Value: float64(s.GroupCommitNanos) / float64(time.Second)},
		{Name: "ledger_expired_transfers_total", Counter: true, Value: float64(expired.Load())},
	}
}
