package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"ledger-engine/internal/reconcile"
)

type reconcileStub struct {
	stubStore
	check func(int) reconcile.Report
}

func (s reconcileStub) Reconcile(_ context.Context, limit int) (reconcile.Report, error) {
	return s.check(limit), nil
}

func TestReconciliationRoute(t *testing.T) {
	var calls []int
	app := handler(t, reconcileStub{check: func(limit int) reconcile.Report {
		calls = append(calls, limit)
		return reconcile.Report{Clean: true, Findings: []reconcile.Finding{}}
	}}, time.Second)
	expectStatus(t, request(app, http.MethodGet, "/reconcile", "", "", ""), http.StatusUnauthorized)
	expectStatus(t, request(app, http.MethodGet, "/reconcile", clientToken, "", ""), http.StatusForbidden)
	for _, query := range []string{"?limit=0", "?limit=1001", "?limit=", "?limit=1&limit=2", "?other=1"} {
		expectStatus(t, request(app, http.MethodGet, "/reconcile"+query, adminToken, "", ""), http.StatusBadRequest)
	}
	for _, query := range []string{"", "?limit=2"} {
		response := request(app, http.MethodGet, "/reconcile"+query, adminToken, "", "")
		expectStatus(t, response, http.StatusOK)
		var report reconcile.Report
		if err := json.Unmarshal(response.Body.Bytes(), &report); err != nil || !report.Clean || report.Findings == nil {
			t.Errorf("reconciliation response = %+v, %v", report, err)
		}
	}
	if len(calls) != 2 || calls[0] != 100 || calls[1] != 2 {
		t.Errorf("store calls = %v, want [100 2]", calls)
	}
}
