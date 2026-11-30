package api_test

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestMetricsUseBoundedRoutesAndRequireAdmin(t *testing.T) {
	app := handler(t, stubStore{}, time.Second)
	expectStatus(t, request(app, http.MethodGet, "/metrics", "", "", ""), http.StatusUnauthorized)
	expectStatus(t, request(app, http.MethodGet, "/metrics", clientToken, "", ""), http.StatusForbidden)
	for _, path := range []string{"/accounts/private-one", "/accounts/private-two?key=secret"} {
		expectStatus(t, request(app, http.MethodGet, path, "", "", ""), http.StatusUnauthorized)
	}
	request(app, http.MethodGet, "/unknown/unique-value", "", "", "")
	request(app, http.MethodGet, "/accounts//private-three", "", "", "")
	response := request(app, http.MethodGet, "/metrics", adminToken, "", "")
	body := response.Body.String()
	if response.Code != http.StatusOK || !strings.HasPrefix(response.Header().Get("Content-Type"), "text/plain;") {
		t.Fatalf("metrics response: %d %v", response.Code, response.Header())
	}
	for _, want := range []string{
		`ledger_http_requests_total{route="GET /accounts/{id}",status="401"} 2`,
		`ledger_http_requests_total{route="",status="404"} 1`,
		`ledger_http_request_duration_seconds_count{route="GET /metrics",status="403"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %s in %q", want, body)
		}
	}
	for _, forbidden := range []string{"private-", "unique-value", "secret"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("metrics exposed caller-supplied data: %q", body)
		}
	}
}
