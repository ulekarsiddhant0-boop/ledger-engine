CREATE TABLE accounts (
    id text COLLATE "C" PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    currency text COLLATE "C" NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    kind text NOT NULL CHECK (kind IN ('system','wallet','merchant','fee','settlement')),
    normal text NOT NULL,
    overdraft bigint NOT NULL DEFAULT 0 CHECK (overdraft >= 0),
    shard_count integer NOT NULL DEFAULT 1 CHECK (shard_count BETWEEN 1 AND 32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (id, currency),
    CHECK ((kind = 'system' AND normal = 'debit') OR (kind <> 'system' AND normal = 'credit')),
    CHECK (overdraft = 0 OR kind = 'system'),
    CHECK (shard_count = 1 OR kind IN ('merchant','fee','settlement'))
);

CREATE TABLE account_shards (
    account_id text COLLATE "C" NOT NULL REFERENCES accounts(id),
    shard integer NOT NULL CHECK (shard BETWEEN 0 AND 31),
    capacity bigint NOT NULL CHECK (capacity > 0),
    PRIMARY KEY (account_id, shard)
);

CREATE TABLE account_balances (
    account_id text COLLATE "C" NOT NULL,
    shard integer NOT NULL,
    posted bigint NOT NULL DEFAULT 0,
    reserved bigint NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    PRIMARY KEY (account_id, shard),
    FOREIGN KEY (account_id, shard) REFERENCES account_shards(account_id, shard)
);

CREATE FUNCTION ledger_immutable_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable ledger record' USING ERRCODE = '23514', CONSTRAINT = 'ledger_immutable';
END;
$$;

CREATE TRIGGER immutable_accounts BEFORE UPDATE OR DELETE ON accounts
FOR EACH ROW EXECUTE FUNCTION ledger_immutable_row();

CREATE FUNCTION ledger_guard_shards() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' OR pg_trigger_depth() < 2 THEN
        RAISE EXCEPTION 'account shards are initialized with their account'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_account_shards BEFORE INSERT OR UPDATE OR DELETE ON account_shards
FOR EACH ROW EXECUTE FUNCTION ledger_guard_shards();

CREATE FUNCTION ledger_guard_balance() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    quota bigint;
    credit_line bigint;
BEGIN
    IF pg_trigger_depth() < 2 OR TG_OP = 'DELETE'
        OR (TG_OP = 'UPDATE' AND (NEW.account_id, NEW.shard) IS DISTINCT FROM (OLD.account_id, OLD.shard)) THEN
        RAISE EXCEPTION 'balances are maintained by ledger triggers'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_immutable';
    END IF;
    SELECT s.capacity, a.overdraft INTO STRICT quota, credit_line
    FROM account_shards s JOIN accounts a ON a.id = s.account_id
    WHERE s.account_id = NEW.account_id AND s.shard = NEW.shard;
    IF NEW.posted > quota THEN
        RAISE EXCEPTION 'shard balance exceeds capacity'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_capacity';
    END IF;
    IF NEW.posted::numeric - NEW.reserved::numeric < -credit_line::numeric THEN
        RAISE EXCEPTION 'insufficient available balance'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_available_funds';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_account_balances BEFORE INSERT OR UPDATE OR DELETE ON account_balances
FOR EACH ROW EXECUTE FUNCTION ledger_guard_balance();

CREATE FUNCTION ledger_initialize_account() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO account_shards (account_id, shard, capacity)
    SELECT NEW.id, n, (9223372036854775807::bigint / NEW.shard_count)
        + CASE WHEN n < (9223372036854775807::bigint % NEW.shard_count) THEN 1 ELSE 0 END
    FROM generate_series(0, NEW.shard_count - 1) AS n;
    INSERT INTO account_balances (account_id, shard)
    SELECT account_id, shard FROM account_shards WHERE account_id = NEW.id;
    RETURN NEW;
END;
$$;

CREATE TRIGGER initialize_account AFTER INSERT ON accounts
FOR EACH ROW EXECUTE FUNCTION ledger_initialize_account();

CREATE TABLE ledger_transactions (
    id text COLLATE "C" PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    kind text NOT NULL CHECK (kind IN ('deposit','withdrawal','transfer','journal','reversal','post')),
    state text NOT NULL DEFAULT 'DRAFT' CHECK (state IN ('DRAFT','POSTED')),
    entry_count integer NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    reversal_of text COLLATE "C" REFERENCES ledger_transactions(id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    posted_at timestamptz,
    CHECK ((kind = 'reversal') = (reversal_of IS NOT NULL)),
    CHECK (reversal_of IS NULL OR reversal_of <> id),
    CHECK ((state = 'POSTED') = (posted_at IS NOT NULL))
);
CREATE UNIQUE INDEX one_reversal_per_transaction ON ledger_transactions(reversal_of) WHERE reversal_of IS NOT NULL;

CREATE TABLE ledger_entries (
    transaction_id text COLLATE "C" NOT NULL REFERENCES ledger_transactions(id),
    entry_no integer NOT NULL CHECK (entry_no >= 1),
    account_id text COLLATE "C" NOT NULL,
    shard integer NOT NULL,
    currency text COLLATE "C" NOT NULL,
    side text NOT NULL CHECK (side IN ('debit','credit')),
    amount bigint NOT NULL CHECK (amount > 0),
    PRIMARY KEY (transaction_id, entry_no),
    FOREIGN KEY (account_id, shard) REFERENCES account_shards(account_id, shard),
    FOREIGN KEY (account_id, currency) REFERENCES accounts(id, currency)
);
CREATE INDEX ledger_entry_account_history ON ledger_entries (account_id, transaction_id, entry_no);

CREATE FUNCTION ledger_guard_entry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Change the tuple so writers using an older repeatable-read snapshot
    -- receive a serialization error instead of posting over an unseen entry.
    UPDATE ledger_transactions SET entry_count = entry_count + 1
    WHERE id = NEW.transaction_id AND state = 'DRAFT';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'entries require a draft transaction'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_entry_insert BEFORE INSERT ON ledger_entries
FOR EACH ROW EXECUTE FUNCTION ledger_guard_entry();
CREATE TRIGGER immutable_entries BEFORE UPDATE OR DELETE ON ledger_entries
FOR EACH ROW EXECUTE FUNCTION ledger_immutable_row();

CREATE FUNCTION ledger_post_transaction() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    change record;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'DRAFT' OR NEW.entry_count <> 0 THEN
            RAISE EXCEPTION 'a new journal must start as an empty draft' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.state <> 'DRAFT' OR (NEW.id, NEW.kind, NEW.reversal_of, NEW.created_at)
        IS DISTINCT FROM (OLD.id, OLD.kind, OLD.reversal_of, OLD.created_at) THEN
        RAISE EXCEPTION 'immutable ledger header' USING ERRCODE = '23514', CONSTRAINT = 'ledger_immutable';
    END IF;
    IF NEW.state = 'DRAFT' THEN
        IF pg_trigger_depth() < 2 OR NEW.entry_count <> OLD.entry_count + 1 THEN
            RAISE EXCEPTION 'draft updates require an inserted entry' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.entry_count <> OLD.entry_count OR NEW.entry_count < 2
        OR EXISTS (
            SELECT 1 FROM ledger_entries WHERE transaction_id = OLD.id GROUP BY currency
            HAVING SUM(CASE side WHEN 'debit' THEN amount::numeric ELSE -amount::numeric END) <> 0
        ) THEN
        RAISE EXCEPTION 'ledger entries must balance per currency'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_balanced_journal';
    END IF;
    IF NEW.reversal_of IS NOT NULL THEN
        IF NOT EXISTS (SELECT 1 FROM ledger_transactions WHERE id = NEW.reversal_of AND state = 'POSTED')
            OR EXISTS (
                SELECT 1 FROM ledger_entries
                WHERE transaction_id IN (OLD.id, NEW.reversal_of)
                GROUP BY account_id, currency
                HAVING SUM(CASE side WHEN 'debit' THEN amount::numeric ELSE -amount::numeric END) <> 0
            ) THEN
            RAISE EXCEPTION 'reversal must compensate a posted transaction'
                USING ERRCODE = '23514', CONSTRAINT = 'ledger_valid_reversal';
        END IF;
    END IF;
    FOR change IN
        SELECT e.account_id, e.shard,
            SUM(CASE WHEN e.side = a.normal THEN e.amount::numeric ELSE -e.amount::numeric END) AS delta
        FROM ledger_entries e JOIN accounts a ON a.id = e.account_id
        WHERE e.transaction_id = OLD.id GROUP BY e.account_id, e.shard ORDER BY e.account_id, e.shard
    LOOP
        IF change.delta <> 0 THEN
            UPDATE account_balances
            SET posted = (posted::numeric + change.delta)::bigint
            WHERE account_id = change.account_id AND shard = change.shard;
        END IF;
    END LOOP;
    NEW.posted_at := clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE TRIGGER post_transaction BEFORE INSERT OR UPDATE ON ledger_transactions
FOR EACH ROW EXECUTE FUNCTION ledger_post_transaction();
CREATE TRIGGER immutable_transaction_delete BEFORE DELETE ON ledger_transactions
FOR EACH ROW EXECUTE FUNCTION ledger_immutable_row();

CREATE FUNCTION ledger_check_posted() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM ledger_transactions WHERE id = NEW.id AND state <> 'POSTED') THEN
        RAISE EXCEPTION 'a draft journal cannot commit' USING ERRCODE = '23514', CONSTRAINT = 'ledger_unposted_draft';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER ledger_draft_must_post AFTER INSERT ON ledger_transactions
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_check_posted();

CREATE TABLE transfers (
    id text COLLATE "C" PRIMARY KEY CHECK (id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    source_account_id text COLLATE "C" NOT NULL,
    destination_account_id text COLLATE "C" NOT NULL,
    currency text COLLATE "C" NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    state text NOT NULL CHECK (state IN ('PENDING','POSTED','VOIDED','EXPIRED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz,
    resolved_at timestamptz,
    ledger_transaction_id text COLLATE "C" UNIQUE REFERENCES ledger_transactions(id),
    FOREIGN KEY (source_account_id, currency) REFERENCES accounts(id, currency),
    FOREIGN KEY (destination_account_id, currency) REFERENCES accounts(id, currency),
    CHECK (source_account_id <> destination_account_id),
    CHECK ((state = 'POSTED') = (ledger_transaction_id IS NOT NULL)),
    CHECK ((state = 'PENDING') = (resolved_at IS NULL)),
    CHECK (state = 'POSTED' OR expires_at IS NOT NULL),
    CHECK (expires_at IS NULL OR expires_at > created_at),
    CHECK (resolved_at IS NULL OR resolved_at >= created_at)
);
CREATE INDEX pending_transfer_expiration ON transfers (expires_at,id) WHERE state = 'PENDING';

CREATE TABLE reservations (
    transfer_id text COLLATE "C" NOT NULL REFERENCES transfers(id),
    account_id text COLLATE "C" NOT NULL,
    shard integer NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    PRIMARY KEY (transfer_id, account_id, shard),
    FOREIGN KEY (account_id, shard) REFERENCES account_shards(account_id, shard)
);

CREATE FUNCTION ledger_transition_transfer() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state = 'PENDING' OR (NEW.state = 'POSTED' AND NEW.expires_at IS NULL) THEN
            RETURN NEW;
        END IF;
    ELSIF OLD.state = 'PENDING' AND NEW.state IN ('POSTED','VOIDED','EXPIRED')
        AND (NEW.id, NEW.source_account_id, NEW.destination_account_id, NEW.currency, NEW.amount,
            NEW.created_at, NEW.expires_at)
            IS NOT DISTINCT FROM (OLD.id, OLD.source_account_id, OLD.destination_account_id, OLD.currency,
                OLD.amount, OLD.created_at, OLD.expires_at)
        AND ((NEW.state = 'EXPIRED') = (NEW.resolved_at >= NEW.expires_at)) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid transfer transition' USING ERRCODE = '23514', CONSTRAINT = 'ledger_transfer_state';
END;
$$;

CREATE TRIGGER guard_transfer BEFORE INSERT OR UPDATE ON transfers
FOR EACH ROW EXECUTE FUNCTION ledger_transition_transfer();
CREATE TRIGGER immutable_transfer_delete BEFORE DELETE ON transfers
FOR EACH ROW EXECUTE FUNCTION ledger_immutable_row();

CREATE FUNCTION ledger_reserve_balance() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    owner_id text;
    current_state text;
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT source_account_id, state INTO STRICT owner_id, current_state FROM transfers
        WHERE id = NEW.transfer_id FOR UPDATE;
        IF owner_id <> NEW.account_id OR current_state <> 'PENDING' THEN
            RAISE EXCEPTION 'reservation requires its pending transfer source' USING ERRCODE = '23514';
        END IF;
        UPDATE account_balances SET reserved = reserved + NEW.amount
        WHERE account_id = NEW.account_id AND shard = NEW.shard;
        RETURN NEW;
    END IF;
    -- This also gives direct SQL callers the transfer-before-balance lock order.
    PERFORM 1 FROM transfers WHERE id = OLD.transfer_id FOR UPDATE;
    UPDATE account_balances SET reserved = reserved - OLD.amount
    WHERE account_id = OLD.account_id AND shard = OLD.shard;
    RETURN OLD;
END;
$$;

CREATE TRIGGER reserve_balance BEFORE INSERT OR DELETE ON reservations
FOR EACH ROW EXECUTE FUNCTION ledger_reserve_balance();
CREATE TRIGGER immutable_reservation_update BEFORE UPDATE ON reservations
FOR EACH ROW EXECUTE FUNCTION ledger_immutable_row();

CREATE FUNCTION ledger_check_reservations() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    ref text;
    item transfers%ROWTYPE;
    total numeric;
BEGIN
    IF TG_TABLE_NAME = 'transfers' THEN
        ref := NEW.id;
    ELSIF TG_OP = 'DELETE' THEN
        ref := OLD.transfer_id;
    ELSE
        ref := NEW.transfer_id;
    END IF;
    SELECT * INTO STRICT item FROM transfers WHERE id = ref;
    SELECT COALESCE(SUM(amount), 0) INTO total FROM reservations WHERE transfer_id = ref;
    IF total <> (CASE WHEN item.state = 'PENDING' THEN item.amount ELSE 0 END) THEN
        RAISE EXCEPTION 'reservation balance disagrees with transfer state'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_transfer_reservations';
    END IF;
    IF item.state = 'POSTED' AND NOT EXISTS (
        SELECT 1 FROM ledger_transactions WHERE id = item.ledger_transaction_id AND state = 'POSTED'
    ) THEN
        RAISE EXCEPTION 'posted transfer requires a posted ledger journal'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_transfer_journal';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER check_transfer_reservations AFTER INSERT OR UPDATE ON transfers
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_check_reservations();
CREATE CONSTRAINT TRIGGER check_reservation_transfer AFTER INSERT OR DELETE ON reservations
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_check_reservations();

CREATE TABLE idempotency_keys (
    scope text NOT NULL,
    key text NOT NULL CHECK (length(key) BETWEEN 1 AND 128),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    response jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope, key)
);
