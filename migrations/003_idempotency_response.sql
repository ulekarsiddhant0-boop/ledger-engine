CREATE FUNCTION ledger_idempotency_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.response IS NULL AND NEW.response IS NOT NULL
        AND (NEW.scope, NEW.key, NEW.request_hash, NEW.created_at)
            IS NOT DISTINCT FROM (OLD.scope, OLD.key, OLD.request_hash, OLD.created_at) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'idempotency identity and committed results are immutable'
        USING ERRCODE = '23514', CONSTRAINT = 'ledger_immutable';
END;
$$;

CREATE TRIGGER guard_idempotency_key BEFORE UPDATE OR DELETE ON idempotency_keys
FOR EACH ROW EXECUTE FUNCTION ledger_idempotency_update();

CREATE FUNCTION ledger_idempotency_result() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM idempotency_keys
        WHERE scope = NEW.scope AND key = NEW.key AND response IS NULL) THEN
        RAISE EXCEPTION 'idempotency claim requires a committed result'
            USING ERRCODE = '23514', CONSTRAINT = 'ledger_idempotency_result';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER check_idempotency_result AFTER INSERT ON idempotency_keys
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_idempotency_result();
