package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"ledger-engine/internal/audit"
)

type auditStub struct {
	stubStore
	list   func(*int, int64, int) []audit.Event
	verify func() audit.Report
}

func (s auditStub) Audit(_ context.Context, shard *int, after int64, limit int) ([]audit.Event, error) {
	return s.list(shard, after, limit), nil
}

func (s auditStub) VerifyAudit(context.Context) (audit.Report, error) {
	return s.verify(), nil
}

func TestAuditAdminAccess(t *testing.T) {
	var verified int
	app := handler(t, auditStub{verify: func() audit.Report {
		verified++
		return audit.Report{Valid: true, Chains: 2, Events: 5}
	}}, time.Second)
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/audit"},
		{http.MethodPost, "/audit/verify"},
	} {
		expectStatus(t, request(app, route.method, route.path, "", "", ""), http.StatusUnauthorized)
		expectStatus(t, request(app, route.method, route.path, clientToken, "", ""), http.StatusForbidden)
	}
	expectStatus(t, request(app, http.MethodPost, "/audit/verify", adminToken, "", "{}"), http.StatusBadRequest)
	response := request(app, http.MethodPost, "/audit/verify", adminToken, "", "")
	expectStatus(t, response, http.StatusOK)
	var report audit.Report
	if err := json.Unmarshal(response.Body.Bytes(), &report); err != nil || !report.Valid || report.Chains != 2 || report.Events != 5 {
		t.Fatalf("verification response = %+v, %v", report, err)
	}
	if verified != 1 {
		t.Fatalf("verification store called %d times, want 1", verified)
	}
}

func TestAuditCursorValidation(t *testing.T) {
	type call struct {
		shard int
		after int64
		limit int
	}
	var calls []call
	app := handler(t, auditStub{list: func(shard *int, after int64, limit int) []audit.Event {
		actual := call{shard: -1, after: after, limit: limit}
		if shard != nil {
			actual.shard = *shard
		}
		calls = append(calls, actual)
		return []audit.Event{}
	}}, time.Second)
	for _, query := range []string{
		"?after=0", "?after=1", "?shard=-1", "?shard=2147483648", "?shard=1&after=-1",
		"?shard=1&after=9223372036854775808", "?shard=1&shard=2", "?shard=1&after=1&after=2",
		"?limit=0", "?limit=501", "?limit=1&limit=2", "?limit=%GG", "?unknown=1",
	} {
		t.Run(query, func(t *testing.T) {
			expectStatus(t, request(app, http.MethodGet, "/audit"+query, adminToken, "", ""), http.StatusBadRequest)
		})
	}
	for _, test := range []struct {
		query string
		want  call
	}{
		{"", call{-1, 0, 100}},
		{"?shard=0&after=0&limit=1", call{0, 0, 1}},
		{"?shard=2147483647&after=9223372036854775807&limit=500", call{2147483647, 9223372036854775807, 500}},
	} {
		previous := len(calls)
		response := request(app, http.MethodGet, "/audit"+test.query, adminToken, "", "")
		expectStatus(t, response, http.StatusOK)
		if len(calls) != previous+1 || calls[previous] != test.want || response.Body.String() != "[]\n" {
			t.Errorf("audit list for %q: calls = %v, response = %s", test.query, calls, response.Body)
		}
	}
	if len(calls) != 3 {
		t.Fatalf("audit list store called %d times, want 3", len(calls))
	}
}
