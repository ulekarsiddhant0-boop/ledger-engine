package api

import (
	"net/http"
	"net/url"
	"strconv"

	"ledger-engine/internal/reconcile"
)

func (s *server) registerReconciliation(mux *http.ServeMux) {
	mux.HandleFunc("GET /reconcile", s.authorize(administrator, s.reconcile))
}

func (s *server) reconcile(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	limit := 100
	if err == nil && len(query) == 1 && len(query["limit"]) == 1 {
		limit, err = strconv.Atoi(query["limit"][0])
	} else if len(query) > 0 {
		limit = 0
	}
	if err != nil || limit < 1 || limit > reconcile.MaxFindings {
		writeProblem(w, r, http.StatusBadRequest, "invalid_query", "limit must be an integer between 1 and 1000")
		return
	}
	report, err := s.store.Reconcile(r.Context(), limit)
	respond(w, r, report, err)
}
