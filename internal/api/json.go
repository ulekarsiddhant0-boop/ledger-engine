package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"unicode/utf8"

	"ledger-engine/internal/domain"
)

const maxJSONBytes int64 = 64 * 1024

func readJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	mediaType, parameters, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	charset := parameters["charset"]
	if err != nil || mediaType != "application/json" || (charset != "" && !strings.EqualFold(charset, "utf-8")) {
		writeProblem(w, r, http.StatusUnsupportedMediaType, "media_type", "content type must be application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBytes)
	raw, err := io.ReadAll(r.Body)
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeProblem(w, r, http.StatusRequestEntityTooLarge, "body_too_large", "JSON body exceeds 64 KiB")
		return false
	}
	if err != nil || !validJSONObject(raw) {
		writeProblem(w, r, http.StatusBadRequest, "invalid_json", "expected one JSON object with unique lowercase keys and non-null values")
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "invalid_json", "JSON fields or types are invalid")
		return false
	}
	return true
}

func validJSONObject(raw []byte) bool {
	if !utf8.Valid(raw) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	first, err := decoder.Token()
	if err != nil || first != json.Delim('{') || !scanValue(decoder, first, 0) {
		return false
	}
	_, err = decoder.Token()
	return errors.Is(err, io.EOF)
}

func scanValue(decoder *json.Decoder, token json.Token, depth int) bool {
	if token == nil || depth > 32 {
		return false
	}
	switch token {
	case json.Delim('{'):
		seen := make(map[string]struct{})
		for decoder.More() {
			key, err := decoder.Token()
			name, ok := key.(string)
			if err != nil || !ok || name != strings.ToLower(name) {
				return false
			}
			if _, duplicate := seen[name]; duplicate {
				return false
			}
			seen[name] = struct{}{}
			value, err := decoder.Token()
			if err != nil || !scanValue(decoder, value, depth+1) {
				return false
			}
		}
	case json.Delim('['):
		for decoder.More() {
			value, err := decoder.Token()
			if err != nil || !scanValue(decoder, value, depth+1) {
				return false
			}
		}
	default:
		return true
	}
	_, err := decoder.Token()
	return err == nil
}

func idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !domain.ValidID(keys[0]) {
		writeProblem(w, r, http.StatusBadRequest, "idempotency_key", "a valid Idempotency-Key header is required")
		return "", false
	}
	return keys[0], true
}

func emptyBody(w http.ResponseWriter, r *http.Request) bool {
	var buffer [1]byte
	n, err := r.Body.Read(buffer[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		writeProblem(w, r, http.StatusBadRequest, "unexpected_body", "this operation requires an empty body")
		return false
	}
	return true
}
