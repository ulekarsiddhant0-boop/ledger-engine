// Package api exposes the ledger's HTTP interface.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"ledger-engine/internal/audit"
	"ledger-engine/internal/domain"
	"ledger-engine/internal/reconcile"
)

// Store is the financial behavior shared by the HTTP handlers and storage
// strategies. A successful write has committed before returning.
type Store interface {
	Ready(context.Context) error
	CreateAccount(context.Context, string, domain.AccountSpec) (domain.Account, error)
	Account(context.Context, string) (domain.Account, error)
	Balance(context.Context, string) (domain.Balance, error)
	History(context.Context, string, int) ([]domain.HistoryEntry, error)
	Apply(context.Context, string, domain.Operation) (domain.Result, error)
	Transfer(context.Context, string) (domain.Transfer, error)
	Audit(context.Context, *int, int64, int) ([]audit.Event, error)
	VerifyAudit(context.Context) (audit.Report, error)
	Reconcile(context.Context, int) (reconcile.Report, error)
}

type Config struct {
	APIToken       string
	AdminToken     string
	RequestTimeout time.Duration
	Logger         *slog.Logger
	Metrics        func() []Metric
}

type server struct {
	store      Store
	apiToken   [32]byte
	adminToken [32]byte
}

// New validates both service credentials before exposing any routes.
func New(store Store, config Config) (http.Handler, error) {
	if store == nil || !validToken(config.APIToken) || !validToken(config.AdminToken) ||
		config.APIToken == config.AdminToken || config.RequestTimeout <= 0 {
		return nil, errors.New("set distinct printable API and admin tokens of at least 16 characters and a positive request timeout")
	}
	s := &server{
		store:      store,
		apiToken:   sha256.Sum256([]byte(config.APIToken)),
		adminToken: sha256.Sum256([]byte(config.AdminToken)),
	}
	mux := http.NewServeMux()
	s.register(mux)
	metrics := &httpMetrics{samples: make(map[requestMetric]requestSample), extra: config.Metrics}
	mux.HandleFunc("GET /metrics", s.authorize(administrator, metrics.serve))
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return middleware(mux, logger, config.RequestTimeout, metrics), nil
}

func validToken(token string) bool {
	if len(token) < 16 || len(token) > 512 {
		return false
	}
	for _, letter := range token {
		if letter < 33 || letter > 126 || letter == ',' {
			return false
		}
	}
	return true
}

type access uint8

const (
	anonymous access = iota
	client
	administrator
)

type accessContextKey struct{}
type requestIDContextKey struct{}

func (s *server) authenticate(r *http.Request) access {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return anonymous
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || !validToken(token) {
		return anonymous
	}
	hash := sha256.Sum256([]byte(token))
	if subtle.ConstantTimeCompare(hash[:], s.adminToken[:]) == 1 {
		return administrator
	}
	if subtle.ConstantTimeCompare(hash[:], s.apiToken[:]) == 1 {
		return client
	}
	return anonymous
}

func (s *server) authorize(required access, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller := s.authenticate(r)
		switch {
		case caller == anonymous:
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeProblem(w, r, http.StatusUnauthorized, "unauthorized", "a valid bearer token is required")
		case caller < required:
			writeProblem(w, r, http.StatusForbidden, "forbidden", "administrator credentials are required")
		default:
			next(w, r.WithContext(context.WithValue(r.Context(), accessContextKey{}, caller)))
		}
	}
}

type statusWriter struct {
	http.ResponseWriter
	request  *http.Request
	code     int
	skipBody bool
}

func (w *statusWriter) WriteHeader(code int) {
	if w.code != 0 {
		return
	}
	w.code = code
	if w.request.Pattern == "" {
		switch code {
		case http.StatusNotFound:
			w.skipBody = true
			writeProblem(w.ResponseWriter, w.request, code, "route_not_found", "route was not found")
		case http.StatusMethodNotAllowed:
			w.skipBody = true
			writeProblem(w.ResponseWriter, w.request, code, "method_not_allowed", "method is unavailable for this route")
		}
		if w.skipBody {
			return
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(body []byte) (int, error) {
	if w.code == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.skipBody {
		return len(body), nil
	}
	return w.ResponseWriter.Write(body)
}

func middleware(mux *http.ServeMux, logger *slog.Logger, timeout time.Duration, metrics *httpMetrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		requestID := domain.NewID()
		ctx = context.WithValue(ctx, requestIDContextKey{}, requestID)
		r = r.WithContext(ctx)
		w.Header().Set("X-Request-ID", requestID)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		started := time.Now()
		response := &statusWriter{ResponseWriter: w, request: r}
		mux.ServeHTTP(response, r)
		route := r.Pattern
		if response.code >= 300 && response.code < 400 {
			// ServeMux may use the caller's path as the pattern on a redirect.
			route = ""
		}
		elapsed := time.Since(started)
		status := response.code
		if status == 0 {
			status = http.StatusOK
		}
		metrics.observe(route, status, elapsed)
		logger.Info("http request", "request_id", requestID, "route", route,
			"status", status, "duration_ms", elapsed.Milliseconds())
	})
}

type problem struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeProblem(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	requestID, _ := r.Context().Value(requestIDContextKey{}).(string)
	writeJSON(w, status, problem{Code: code, Message: message, RequestID: requestID})
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
		writeProblem(w, r, http.StatusGatewayTimeout, "timeout", "request deadline exceeded")
	case errors.Is(err, domain.ErrInvalid):
		writeProblem(w, r, http.StatusBadRequest, "invalid", domain.ErrInvalid.Error())
	case errors.Is(err, domain.ErrNotFound):
		writeProblem(w, r, http.StatusNotFound, "not_found", domain.ErrNotFound.Error())
	case errors.Is(err, domain.ErrConflict):
		writeProblem(w, r, http.StatusConflict, "conflict", domain.ErrConflict.Error())
	case errors.Is(err, domain.ErrInvalidState):
		writeProblem(w, r, http.StatusConflict, "invalid_state", domain.ErrInvalidState.Error())
	case errors.Is(err, domain.ErrExpired):
		writeProblem(w, r, http.StatusConflict, "expired", domain.ErrExpired.Error())
	case errors.Is(err, domain.ErrInsufficientFunds):
		writeProblem(w, r, http.StatusUnprocessableEntity, "insufficient_funds", domain.ErrInsufficientFunds.Error())
	case errors.Is(err, domain.ErrOverflow):
		writeProblem(w, r, http.StatusUnprocessableEntity, "overflow", domain.ErrOverflow.Error())
	case errors.Is(err, domain.ErrBusy):
		w.Header().Set("Retry-After", "1")
		writeProblem(w, r, http.StatusServiceUnavailable, "busy", domain.ErrBusy.Error())
	default:
		writeProblem(w, r, http.StatusInternalServerError, "internal", "request could not be completed")
	}
}
