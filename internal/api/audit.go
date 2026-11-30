package api

import (
	"net/http"
	"net/url"
	"strconv"
)

func (s *server) registerAudit(mux *http.ServeMux) {
	mux.HandleFunc("GET /audit", s.authorize(administrator, s.listAudit))
	mux.HandleFunc("POST /audit/verify", s.authorize(administrator, s.verifyAudit))
}

func (s *server) listAudit(w http.ResponseWriter, r *http.Request) {
	shard, after, limit, valid := auditQuery(r.URL.RawQuery)
	if !valid {
		writeProblem(w, r, http.StatusBadRequest, "invalid_query",
			"use a nonnegative shard, an optional nonnegative after value with a shard, and a limit of 1 to 500")
		return
	}
	events, err := s.store.Audit(r.Context(), shard, after, limit)
	respond(w, r, events, err)
}

func auditQuery(raw string) (shard *int, after int64, limit int, valid bool) {
	query, err := url.ParseQuery(raw)
	if err != nil {
		return nil, 0, 0, false
	}
	limit = 100
	for key, values := range query {
		if len(values) != 1 {
			return nil, 0, 0, false
		}
		switch key {
		case "shard":
			value, err := strconv.Atoi(values[0])
			if err != nil || value < 0 || value > 2147483647 {
				return nil, 0, 0, false
			}
			shard = &value
		case "after":
			after, err = strconv.ParseInt(values[0], 10, 64)
			if err != nil || after < 0 {
				return nil, 0, 0, false
			}
		case "limit":
			limit, err = strconv.Atoi(values[0])
			if err != nil || limit < 1 || limit > 500 {
				return nil, 0, 0, false
			}
		default:
			return nil, 0, 0, false
		}
	}
	return shard, after, limit, !query.Has("after") || shard != nil
}

func (s *server) verifyAudit(w http.ResponseWriter, r *http.Request) {
	if !emptyBody(w, r) {
		return
	}
	report, err := s.store.VerifyAudit(r.Context())
	respond(w, r, report, err)
}
