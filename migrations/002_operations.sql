CREATE TABLE audit_chain_heads (
    shard integer PRIMARY KEY CHECK (shard >= 0),
    sequence bigint NOT NULL DEFAULT 0 CHECK (sequence >= 0),
    head_hash bytea NOT NULL DEFAULT decode(repeat('00', 32), 'hex')
        CHECK (octet_length(head_hash) = 32)
);

CREATE TABLE audit_events (
    shard integer NOT NULL REFERENCES audit_chain_heads(shard),
    sequence bigint NOT NULL CHECK (sequence > 0),
    event_id text NOT NULL UNIQUE,
    event_type text NOT NULL CHECK (event_type <> ''),
    transaction_id text REFERENCES ledger_transactions(id),
    payload bytea NOT NULL CHECK (octet_length(payload) > 0),
    previous_hash bytea NOT NULL CHECK (octet_length(previous_hash) = 32),
    event_hash bytea NOT NULL CHECK (octet_length(event_hash) = 32),
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (shard, sequence)
);

CREATE INDEX audit_events_transaction_idx ON audit_events (transaction_id)
    WHERE transaction_id IS NOT NULL;

CREATE TABLE outbox_events (
    id text PRIMARY KEY,
    aggregate_type text NOT NULL CHECK (aggregate_type <> ''),
    aggregate_id text NOT NULL CHECK (aggregate_id <> ''),
    event_type text NOT NULL CHECK (event_type <> ''),
    ledger_transaction_id text REFERENCES ledger_transactions(id),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_token text,
    leased_until timestamptz,
    published_at timestamptz,
    failed_at timestamptz,
    last_error text,
    CHECK ((lease_token IS NULL) = (leased_until IS NULL)),
    CHECK (published_at IS NULL OR failed_at IS NULL),
    CHECK (lease_token IS NULL OR (published_at IS NULL AND failed_at IS NULL))
);

CREATE INDEX outbox_events_unfinished_idx ON outbox_events (available_at, id)
    WHERE published_at IS NULL AND failed_at IS NULL;

CREATE INDEX outbox_events_transaction_idx ON outbox_events (ledger_transaction_id)
    WHERE ledger_transaction_id IS NOT NULL;

CREATE TABLE outbox_inbox (
    consumer text NOT NULL CHECK (consumer <> ''),
    event_id text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer, event_id)
);

CREATE TABLE reconciliation_runs (
    id text PRIMARY KEY,
    started_at timestamptz NOT NULL,
    completed_at timestamptz NOT NULL,
    discrepancy_count bigint NOT NULL CHECK (discrepancy_count >= 0),
    CHECK (completed_at >= started_at)
);

CREATE INDEX reconciliation_runs_started_idx ON reconciliation_runs (started_at DESC, id);

CREATE TABLE reconciliation_discrepancies (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id text NOT NULL REFERENCES reconciliation_runs(id),
    kind text NOT NULL CHECK (kind <> ''),
    subject_id text NOT NULL,
    details jsonb NOT NULL
);

CREATE INDEX reconciliation_discrepancies_run_idx ON reconciliation_discrepancies (run_id, id);

CREATE TABLE group_commit_batches (
    id text PRIMARY KEY,
    shard integer NOT NULL CHECK (shard >= 0),
    request_count integer NOT NULL CHECK (request_count > 0),
    committed_count integer NOT NULL CHECK (committed_count >= 0 AND committed_count <= request_count),
    started_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (created_at >= started_at)
);
