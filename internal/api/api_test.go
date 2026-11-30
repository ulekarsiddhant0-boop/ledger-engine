package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ledger-engine/internal/api"
	"ledger-engine/internal/domain"
	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/testdb"
)

const (
	clientToken = "test-client-token-123"
	adminToken  = "test-admin-token-456"
)

type stubStore struct {
	api.Store
	ready func(context.Context) error
	apply func(context.Context, string, domain.Operation) (domain.Result, error)
}

func (s stubStore) Ready(ctx context.Context) error {
	return s.ready(ctx)
}

func (s stubStore) Apply(ctx context.Context, key string, op domain.Operation) (domain.Result, error) {
	return s.apply(ctx, key, op)
}

func handler(t *testing.T, store api.Store, timeout time.Duration) http.Handler {
	t.Helper()
	app, err := api.New(store, api.Config{
		APIToken: clientToken, AdminToken: adminToken, RequestTimeout: timeout,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return app
}

func request(app http.Handler, method, path, token, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	return rec
}

func expectStatus(t *testing.T, rec *httptest.ResponseRecorder, status int) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d, response: %s", rec.Code, status, rec.Body)
	}
	if rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("X-Request-ID") == "" {
		t.Fatalf("unexpected reply headers: %v", rec.Header())
	}
}

func TestRequestValidation(t *testing.T) {
	const movement = `{"source":"alice","destination":"bob","amount":5}`
	app := handler(t, stubStore{}, time.Second)
	tests := []struct {
		name   string
		method string
		path   string
		token  string
		key    string
		body   string
		status int
	}{
		{"missing authentication", "GET", "/accounts/alice", "", "", "", 401},
		{"invalid authentication", "GET", "/accounts/alice", "incorrect-token-123", "", "", 401},
		{"anonymous health", "GET", "/health", "", "", "", 200},
		{"privileged account", "POST", "/accounts", clientToken, "key", `{"kind":"system","currency":"USD"}`, 403},
		{"privileged cash boundary", "POST", "/deposits", clientToken, "key", movement, 403},
		{"missing idempotency", "POST", "/transfers", clientToken, "", movement, 400},
		{"invalid idempotency", "POST", "/transfers", clientToken, "not allowed", movement, 400},
		{"missing content type", "POST", "/transfers", clientToken, "key", "", 415},
		{"oversized", "POST", "/transfers", clientToken, "key", strings.Repeat(" ", 65537), 413},
		{"unknown field", "POST", "/transfers", clientToken, "key", `{"kind":"transfer"}`, 400},
		{"noninteger amount", "POST", "/transfers", clientToken, "key", `{"amount":5.1}`, 400},
		{"duplicate normalized field", "POST", "/transfers", clientToken, "key", `{"amount":1,"am\u006funt":2}`, 400},
		{"case alias", "POST", "/transfers", clientToken, "key", `{"Amount":1}`, 400},
		{"null field", "POST", "/transfers", clientToken, "key", `{"amount":null}`, 400},
		{"nested duplicate field", "POST", "/transactions", adminToken, "key", `{"entries":[{"amount":1,"amount":2}]}`, 400},
		{"multiple objects", "POST", "/transfers", clientToken, "key", movement + "{}", 400},
		{"negative amount", "POST", "/transfers", clientToken, "key", `{"source":"alice","destination":"bob","amount":-5}`, 400},
		{"unknown history query", "GET", "/accounts/alice/transactions?force=true", clientToken, "", "", 400},
		{"duplicate history limit", "GET", "/accounts/alice/transactions?limit=1&limit=2", clientToken, "", "", 400},
		{"out of bounds history limit", "GET", "/accounts/alice/transactions?limit=501", clientToken, "", "", 400},
		{"unknown route", "GET", "/unavailable", "", "", "", 404},
		{"wrong method", "PUT", "/transfers", "", "", "", 405},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rec := request(app, test.method, test.path, test.token, test.key, test.body)
			expectStatus(t, rec, test.status)
			if test.status >= 400 {
				var reply struct {
					Code      string `json:"code"`
					RequestID string `json:"request_id"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil {
					t.Fatal(err)
				}
				if reply.Code == "" || reply.RequestID != rec.Header().Get("X-Request-ID") {
					t.Fatalf("invalid problem response: %+v", reply)
				}
			}
		})
	}
}

func TestReadinessAndRequestCancellation(t *testing.T) {
	app := handler(t, stubStore{
		ready: func(context.Context) error { return errors.New("sensitive diagnostic") },
		apply: func(ctx context.Context, _ string, _ domain.Operation) (domain.Result, error) {
			<-ctx.Done()
			return domain.Result{}, ctx.Err()
		},
	}, 10*time.Millisecond)
	ready := request(app, "GET", "/ready", "", "", "")
	expectStatus(t, ready, http.StatusServiceUnavailable)
	if strings.Contains(ready.Body.String(), "sensitive diagnostic") {
		t.Fatal("readiness leaked internal error")
	}
	rec := request(app, "POST", "/transfers", clientToken, "timeout-1", `{"source":"alice","destination":"bob","amount":5}`)
	expectStatus(t, rec, http.StatusGatewayTimeout)
}

func TestPostgresHTTPFlow(t *testing.T) {
	app := handler(t, postgres.New(testdb.Open(t)), 5*time.Second)
	check := func(method, path, token, key, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		rec := request(app, method, path, token, key, body)
		expectStatus(t, rec, status)
		return rec
	}
	check("GET", "/ready", "", "", "", 200)
	check("POST", "/accounts", adminToken, "system-1", `{"id":"cash","kind":"system","currency":"USD"}`, 201)
	check("POST", "/accounts", clientToken, "wallet-1", `{"id":"alice","kind":"wallet","currency":"USD"}`, 201)
	check("POST", "/accounts", clientToken, "wallet-2", `{"id":"bob","kind":"wallet","currency":"USD"}`, 201)
	check("GET", "/accounts/alice", clientToken, "", "", 200)
	check("POST", "/deposits", adminToken, "deposit-1", `{"source":"cash","destination":"alice","amount":100}`, 201)
	const movement = `{"source":"alice","destination":"bob","amount":25}`
	first := check("POST", "/transfers", clientToken, "transfer-1", movement, 201)
	replay := check("POST", "/transfers", clientToken, "transfer-1", movement, 201)
	if first.Body.String() != replay.Body.String() {
		t.Fatalf("idempotent replay differs: first %s, replay %s", first.Body, replay.Body)
	}
	check("POST", "/transfers", clientToken, "transfer-1", `{"source":"alice","destination":"bob","amount":27}`, 409)
	check("POST", "/transfers", clientToken, "transfer-2", `{"source":"alice","destination":"bob","amount":200}`, 422)
	check("GET", first.Header().Get("Location"), clientToken, "", "", 200)
	check("GET", "/accounts/alice/transactions?limit=2", clientToken, "", "", 200)

	balance := check("GET", "/accounts/bob/balance", clientToken, "", "", 200)
	var posted domain.Balance
	if err := json.Unmarshal(balance.Body.Bytes(), &posted); err != nil || posted.Posted != 25 || posted.Available != 25 {
		t.Fatalf("unexpected balance %+v, err %v", posted, err)
	}
	var transfer domain.Result
	if err := json.Unmarshal(first.Body.Bytes(), &transfer); err != nil {
		t.Fatal(err)
	}
	check("POST", "/transactions/"+transfer.TransactionID+"/reverse", adminToken, "reverse-1", "", 201)
	check("POST", "/withdrawals", adminToken, "withdraw-1", `{"source":"alice","destination":"cash","amount":50}`, 201)
	check("GET", "/accounts/unavailable", clientToken, "", "", 404)
}
