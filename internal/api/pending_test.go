package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"

	"ledger-engine/internal/domain"
)

func TestPendingTransferRoutes(t *testing.T) {
	const body = `{"source":"alice","destination":"bob","amount":15,"ttl_seconds":60}`
	tests := []struct {
		name, path, token, key, body string
		status                       int
		operation                    domain.Operation
		state                        domain.TransferState
	}{
		{"create", "/transfers/pending", clientToken, "reserve-1", body, http.StatusCreated,
			domain.Operation{Kind: domain.Reserve, Source: "alice", Destination: "bob", Amount: 15, TTLSeconds: 60}, domain.Pending},
		{"post", "/transfers/pending-1/post", clientToken, "post-1", "", http.StatusOK,
			domain.Operation{Kind: domain.PostPending, Reference: "pending-1"}, domain.Posted},
		{"void", "/transfers/pending-1/void", clientToken, "void-1", "", http.StatusOK,
			domain.Operation{Kind: domain.VoidPending, Reference: "pending-1"}, domain.Voided},
		{"missing ttl", "/transfers/pending", clientToken, "reserve-2", `{"source":"alice","destination":"bob","amount":15}`,
			http.StatusBadRequest, domain.Operation{}, ""},
		{"terminal operation rejects a body", "/transfers/pending-1/post", clientToken, "post-2", "{}",
			http.StatusBadRequest, domain.Operation{}, ""},
		{"idempotency required", "/transfers/pending-1/void", clientToken, "", "",
			http.StatusBadRequest, domain.Operation{}, ""},
		{"authentication required", "/transfers/pending", "", "reserve-3", body,
			http.StatusUnauthorized, domain.Operation{}, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			app := handler(t, stubStore{
				apply: func(_ context.Context, key string, operation domain.Operation) (domain.Result, error) {
					calls++
					if key != test.key || !reflect.DeepEqual(operation, test.operation) {
						t.Fatalf("unexpected apply key %q, operation %+v", key, operation)
					}
					return domain.Result{Transfer: &domain.Transfer{ID: "pending-1", State: test.state}}, nil
				},
			}, time.Second)
			rec := request(app, "POST", test.path, test.token, test.key, test.body)
			expectStatus(t, rec, test.status)
			if test.state == "" {
				if calls != 0 {
					t.Fatalf("invalid request called the store %d times", calls)
				}
				return
			}
			var result domain.Result
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if calls != 1 || result.Transfer == nil || result.Transfer.State != test.state ||
				rec.Header().Get("Location") != "/transfers/pending-1" {
				t.Fatalf("unexpected pending response %+v, location %q", result, rec.Header().Get("Location"))
			}
		})
	}
}
