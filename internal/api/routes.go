package api

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"ledger-engine/internal/domain"
)

type cursorHistoryStore interface {
	HistoryBefore(context.Context, string, int, *domain.HistoryCursor) ([]domain.HistoryEntry, string, error)
}

func (s *server) register(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", health)
	mux.HandleFunc("GET /ready", s.ready)

	mux.HandleFunc("POST /accounts", s.authorize(client, s.createAccount))
	mux.HandleFunc("GET /accounts/{id}", s.authorize(client, s.account))
	mux.HandleFunc("GET /accounts/{id}/balance", s.authorize(client, s.balance))
	mux.HandleFunc("GET /accounts/{id}/transactions", s.authorize(client, s.history))

	mux.HandleFunc("POST /deposits", s.authorize(administrator, s.directional(domain.Deposit)))
	mux.HandleFunc("POST /withdrawals", s.authorize(administrator, s.directional(domain.Withdrawal)))
	mux.HandleFunc("POST /transfers", s.authorize(client, s.directional(domain.Move)))
	mux.HandleFunc("GET /transfers/{id}", s.authorize(client, s.transfer))
	s.registerPending(mux)
	mux.HandleFunc("POST /transactions", s.authorize(administrator, s.journal))
	mux.HandleFunc("POST /transactions/{id}/reverse", s.authorize(administrator, s.reverse))
	s.registerAudit(mux)
	s.registerReconciliation(mux)
}

func health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ready(r.Context()); err != nil {
		writeProblem(w, r, http.StatusServiceUnavailable, "not_ready", "database is unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *server) createAccount(w http.ResponseWriter, r *http.Request) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var requested domain.AccountSpec
	if !readJSON(w, r, &requested) {
		return
	}
	level, _ := r.Context().Value(accessContextKey{}).(access)
	if level < administrator && (requested.Kind == domain.System || requested.Kind == domain.Fee || requested.Kind == domain.Settlement) {
		writeProblem(w, r, http.StatusForbidden, "forbidden", "administrator credentials are required")
		return
	}
	account, err := s.store.CreateAccount(r.Context(), key, requested)
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.Header().Set("Location", "/accounts/"+account.ID)
	writeJSON(w, http.StatusCreated, account)
}

func (s *server) account(w http.ResponseWriter, r *http.Request) {
	account, err := s.store.Account(r.Context(), r.PathValue("id"))
	respond(w, r, account, err)
}

func (s *server) balance(w http.ResponseWriter, r *http.Request) {
	balance, err := s.store.Balance(r.Context(), r.PathValue("id"))
	respond(w, r, balance, err)
}

func (s *server) history(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeProblem(w, r, http.StatusBadRequest, "invalid_query", "malformed query string")
		return
	}
	for key, values := range query {
		if (key != "limit" && key != "before") || len(values) != 1 {
			writeProblem(w, r, http.StatusBadRequest, "invalid_query", "only single limit and before parameters are allowed")
			return
		}
	}
	limit := 50
	if values := query["limit"]; len(values) == 1 {
		limit, err = strconv.Atoi(values[0])
		if err != nil || limit < 1 || limit > 500 {
			writeProblem(w, r, http.StatusBadRequest, "invalid_query", "limit must be between 1 and 500")
			return
		}
	}
	var before *domain.HistoryCursor
	if values := query["before"]; len(values) == 1 {
		decoded, err := domain.DecodeHistoryCursor(values[0])
		if err != nil {
			writeProblem(w, r, http.StatusBadRequest, "invalid_query", err.Error())
			return
		}
		before = &decoded
	}
	if cs, ok := s.store.(cursorHistoryStore); ok {
		entries, nextCursor, err := cs.HistoryBefore(r.Context(), r.PathValue("id"), limit, before)
		if err != nil {
			writeError(w, r, err)
			return
		}
		if nextCursor != "" {
			w.Header().Set("X-Next-Cursor", nextCursor)
		}
		writeJSON(w, http.StatusOK, entries)
		return
	}
	entries, err := s.store.History(r.Context(), r.PathValue("id"), limit)
	respond(w, r, entries, err)
}

func (s *server) transfer(w http.ResponseWriter, r *http.Request) {
	transfer, err := s.store.Transfer(r.Context(), r.PathValue("id"))
	respond(w, r, transfer, err)
}

func respond(w http.ResponseWriter, r *http.Request, value any, err error) {
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}

type movement struct {
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Amount      int64  `json:"amount"`
}

func (s *server) directional(kind domain.OperationKind) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key, ok := idempotencyKey(w, r)
		if !ok {
			return
		}
		var body movement
		if !readJSON(w, r, &body) {
			return
		}
		s.apply(w, r, key, domain.Operation{
			Kind: kind, Source: body.Source, Destination: body.Destination, Amount: body.Amount,
		}, http.StatusCreated)
	}
}

func (s *server) journal(w http.ResponseWriter, r *http.Request) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var body struct {
		Entries []domain.Entry `json:"entries"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	s.apply(w, r, key, domain.Operation{Kind: domain.Journal, Entries: body.Entries}, http.StatusCreated)
}

func (s *server) reverse(w http.ResponseWriter, r *http.Request) {
	key, ok := idempotencyKey(w, r)
	if !ok || !emptyBody(w, r) {
		return
	}
	s.apply(w, r, key, domain.Operation{Kind: domain.Reverse, Reference: r.PathValue("id")}, http.StatusCreated)
}

func (s *server) apply(w http.ResponseWriter, r *http.Request, key string, op domain.Operation, successStatus int) {
	if err := op.Validate(); err != nil {
		writeError(w, r, err)
		return
	}
	result, err := s.store.Apply(r.Context(), key, op)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if result.Transfer != nil {
		w.Header().Set("Location", "/transfers/"+result.Transfer.ID)
	}
	writeJSON(w, successStatus, result)
}
