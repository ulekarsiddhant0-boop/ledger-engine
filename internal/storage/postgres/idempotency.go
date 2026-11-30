package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"ledger-engine/internal/domain"
)

type rejection struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

var rejectionTypes = []struct {
	code  string
	cause error
}{
	{"invalid", domain.ErrInvalid},
	{"overflow", domain.ErrOverflow},
	{"insufficient_funds", domain.ErrInsufficientFunds},
	{"not_found", domain.ErrNotFound},
	{"conflict", domain.ErrConflict},
	{"invalid_state", domain.ErrInvalidState},
	{"expired", domain.ErrExpired},
}

func businessRejection(err error) *rejection {
	for _, known := range rejectionTypes {
		if errors.Is(err, known.cause) {
			return &rejection{Code: known.code, Message: err.Error()}
		}
	}
	return nil
}

type persistedRejection struct {
	rejection
	cause error
}

func (r persistedRejection) Error() string { return r.Message }
func (r persistedRejection) Unwrap() error { return r.cause }

type operationResponse[T any] struct {
	Value     *T         `json:"value,omitempty"`
	Rejection *rejection `json:"rejection,omitempty"`
}

func idempotent[T any](ctx context.Context, store *Store, scope, key string, request any,
	operation func(context.Context, pgx.Tx) (T, error),
	record func(context.Context, pgx.Tx, T) error) (T, bool, error) {
	var zero T
	if !domain.ValidID(key) {
		return zero, false, fmt.Errorf("%w: invalid idempotency key", domain.ErrInvalid)
	}
	hash, err := domain.RequestHash(scope, request)
	if err != nil {
		return zero, false, err
	}
	var response operationResponse[T]
	var replay bool
	var lockIDs []string
	var exclusive bool
	if store.group != nil {
		lockIDs, exclusive = groupIDs(scope, key, request)
	}
	err = store.transact(ctx, lockIDs, exclusive, func(ctx context.Context, tx pgx.Tx) error {
		claim, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (scope,key,request_hash)
			VALUES ($1,$2,$3) ON CONFLICT (scope,key) DO NOTHING`, scope, key, hash[:])
		if err != nil {
			return err
		}
		replay = claim.RowsAffected() == 0
		if replay {
			var storedHash, body []byte
			err = tx.QueryRow(ctx, "SELECT request_hash, response FROM idempotency_keys WHERE scope=$1 AND key=$2",
				scope, key).Scan(&storedHash, &body)
			if err != nil {
				return err
			}
			if !bytes.Equal(storedHash, hash[:]) {
				return domain.ErrConflict
			}
			return json.Unmarshal(body, &response)
		}

		store.atCrashBoundary(duringExecution)
		savepoint, err := tx.Begin(ctx)
		if err != nil {
			return err
		}
		value, err := operation(ctx, savepoint)
		if err == nil {
			if record != nil {
				if err := record(ctx, savepoint, value); err != nil {
					return err
				}
			}
			if err := savepoint.Commit(ctx); err != nil {
				return err
			}
			response = operationResponse[T]{Value: &value}
		} else {
			rejection := businessRejection(storageError(err))
			if rejection == nil {
				return err
			}
			if err := savepoint.Rollback(ctx); err != nil {
				return err
			}
			response = operationResponse[T]{Rejection: rejection}
		}
		body, err := json.Marshal(response)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE idempotency_keys SET response=$3 WHERE scope=$1 AND key=$2", scope, key, body)
		return err
	})
	if err != nil {
		return zero, false, err
	}
	if response.Value != nil && response.Rejection == nil {
		return *response.Value, replay, nil
	}
	if response.Value == nil && response.Rejection != nil {
		for _, known := range rejectionTypes {
			if response.Rejection.Code == known.code {
				return zero, replay, persistedRejection{rejection: *response.Rejection, cause: known.cause}
			}
		}
	}
	return zero, false, errors.New("invalid stored idempotency result")
}

func groupIDs(scope, key string, request any) ([]string, bool) {
	keyID := "key:" + scope + ":" + key
	switch input := request.(type) {
	case domain.AccountSpec:
		if input.ID != "" {
			return []string{"account:" + input.ID, keyID}, false
		}
	case domain.Operation:
		if input.Source != "" {
			return []string{"account:" + input.Source, "account:" + input.Destination, keyID}, false
		}
		if len(input.Entries) > 0 {
			ids := make([]string, 0, len(input.Entries)+1)
			for _, entry := range input.Entries {
				ids = append(ids, "account:"+entry.AccountID)
			}
			return append(ids, keyID), false
		}
		return []string{keyID}, true
	}
	return []string{keyID}, false
}
