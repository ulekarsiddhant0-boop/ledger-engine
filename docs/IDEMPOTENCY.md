# Idempotency and recovery

Every financial write accepts a client-generated key of 1 to 128 characters. Use an ASCII letter or digit first, followed by letters, digits, dots, underscores or hyphens. Account creations and financial operations use separate key scopes. Reuse the original key after a timeout or ambiguous commit.

The store hashes a versioned JSON envelope containing the scope and request. Field order and whitespace at the transport layer do not alter the hash. Journal entry order is part of the request. A previously committed key with a different hash returns a conflict.

```mermaid
sequenceDiagram
    participant Client
    participant Service
    participant PostgreSQL
    Client->>Service: Submit or retry with key
    Service->>PostgreSQL: Insert key claim inside transaction
    alt First request
        Service->>PostgreSQL: Apply ledger changes in savepoint
        Service->>PostgreSQL: Append audit and outbox events for successful financial writes
        Service->>PostgreSQL: Save result and commit
        PostgreSQL-->>Service: Commit confirmed
    else Request already committed
        Service->>PostgreSQL: Check hash and read saved result
    end
    Service-->>Client: Return original outcome
```

The request claim, financial changes, audit event, outbox event, and result commit atomically. Business rejections roll back the operation savepoint and persist the rejection in the outer transaction. Transient database failures or event-write failures roll back the claim along with the operation, which permits retry. Database constraints require a result for every committed claim.

The PostgreSQL integration suite sent 20 concurrent requests using the same key and observed one posting. Subprocess tests exited during execution, before commit, and after commit. Retrying each case produced one financial effect. A reply can be lost or delivered multiple times over the network, so clients should use the saved result to identify the committed operation.

```powershell
. .\scripts\Enter-DevEnvironment.ps1
go test -count=1 ./internal/storage/postgres -run 'TestIdempotency|TestCommitCrashRecovery'
```
