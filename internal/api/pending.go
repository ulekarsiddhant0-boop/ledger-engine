package api

import (
	"net/http"

	"ledger-engine/internal/domain"
)

func (s *server) registerPending(mux *http.ServeMux) {
	mux.HandleFunc("POST /transfers/pending", s.authorize(client, s.reserve))
	mux.HandleFunc("POST /transfers/{id}/post", s.authorize(client, s.resolveTransfer(domain.PostPending)))
	mux.HandleFunc("POST /transfers/{id}/void", s.authorize(client, s.resolveTransfer(domain.VoidPending)))
}

func (s *server) reserve(w http.ResponseWriter, r *http.Request) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var body struct {
		movement
		TTLSeconds int `json:"ttl_seconds"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	s.apply(w, r, key, domain.Operation{
		Kind: domain.Reserve, Source: body.Source, Destination: body.Destination,
		Amount: body.Amount, TTLSeconds: body.TTLSeconds,
	}, http.StatusCreated)
}

func (s *server) resolveTransfer(kind domain.OperationKind) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key, ok := idempotencyKey(w, r)
		if !ok || !emptyBody(w, r) {
			return
		}
		s.apply(w, r, key, domain.Operation{Kind: kind, Reference: r.PathValue("id")}, http.StatusOK)
	}
}
