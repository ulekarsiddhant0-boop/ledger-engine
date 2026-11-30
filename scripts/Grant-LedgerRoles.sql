\set ON_ERROR_STOP on

-- Run as the migrated schema owner. The two login roles must already exist.
BEGIN;
SELECT current_database() AS ledger_database \gset
SELECT 1 / CASE WHEN current_user <> :'app_role' AND current_user <> :'consumer_role'
                AND :'app_role' <> :'consumer_role' THEN 1 ELSE 0 END;

GRANT CONNECT ON DATABASE :"ledger_database" TO :"app_role", :"consumer_role";
REVOKE CREATE ON SCHEMA :"ledger_schema" FROM PUBLIC, :"app_role", :"consumer_role";
GRANT USAGE ON SCHEMA :"ledger_schema" TO :"app_role", :"consumer_role";

ALTER FUNCTION :"ledger_schema".ledger_initialize_account() SECURITY DEFINER SET search_path TO :"ledger_schema", pg_temp;
ALTER FUNCTION :"ledger_schema".ledger_guard_entry() SECURITY DEFINER SET search_path TO :"ledger_schema", pg_temp;
ALTER FUNCTION :"ledger_schema".ledger_post_transaction() SECURITY DEFINER SET search_path TO :"ledger_schema", pg_temp;
ALTER FUNCTION :"ledger_schema".ledger_reserve_balance() SECURITY DEFINER SET search_path TO :"ledger_schema", pg_temp;
REVOKE EXECUTE ON FUNCTION :"ledger_schema".ledger_initialize_account(), :"ledger_schema".ledger_guard_entry(),
    :"ledger_schema".ledger_post_transaction(), :"ledger_schema".ledger_reserve_balance()
    FROM PUBLIC, :"app_role", :"consumer_role";

GRANT SELECT ON :"ledger_schema".accounts, :"ledger_schema".account_shards,
    :"ledger_schema".account_balances, :"ledger_schema".ledger_transactions, :"ledger_schema".ledger_entries,
    :"ledger_schema".transfers, :"ledger_schema".reservations, :"ledger_schema".idempotency_keys,
    :"ledger_schema".audit_chain_heads, :"ledger_schema".audit_events TO :"app_role";
GRANT INSERT (id, kind, currency, overdraft, shard_count, normal) ON :"ledger_schema".accounts TO :"app_role";
-- Row locking requires UPDATE on at least one column. The balance trigger protects row identity.
GRANT UPDATE (account_id) ON :"ledger_schema".account_balances TO :"app_role";
GRANT INSERT (id, kind, reversal_of), UPDATE (state) ON :"ledger_schema".ledger_transactions TO :"app_role";
GRANT INSERT ON :"ledger_schema".ledger_entries, :"ledger_schema".audit_events,
    :"ledger_schema".group_commit_batches TO :"app_role";
GRANT INSERT, UPDATE (state, resolved_at, ledger_transaction_id) ON :"ledger_schema".transfers TO :"app_role";
GRANT INSERT, DELETE ON :"ledger_schema".reservations TO :"app_role";
GRANT INSERT (scope, key, request_hash), UPDATE (response) ON :"ledger_schema".idempotency_keys TO :"app_role";
GRANT UPDATE (sequence, head_hash) ON :"ledger_schema".audit_chain_heads TO :"app_role";
GRANT INSERT (id, aggregate_type, aggregate_id, event_type, ledger_transaction_id, payload)
    ON :"ledger_schema".outbox_events TO :"app_role";

GRANT SELECT, UPDATE (available_at, attempts, lease_token, leased_until, published_at, failed_at, last_error)
    ON :"ledger_schema".outbox_events TO :"consumer_role";
GRANT SELECT (consumer, event_id), INSERT (consumer, event_id) ON :"ledger_schema".outbox_inbox TO :"consumer_role";
GRANT SELECT, INSERT, UPDATE (event_count) ON :"ledger_schema".outbox_sample_counts TO :"consumer_role";
COMMIT;
