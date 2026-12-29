package domain

import (
	"errors"
	"testing"
	"time"
)

func TestHistoryCursorRoundTripAndValidation(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 20, 30, 123456789, time.UTC)
	txID := NewID()
	encoded := EncodeHistoryCursor(HistoryCursor{PostedAt: now, TransactionID: txID, Number: 2})
	decoded, err := DecodeHistoryCursor(encoded)
	if err != nil {
		t.Fatalf("unexpected decode error: %v", err)
	}
	if !decoded.PostedAt.Equal(now) || decoded.TransactionID != txID || decoded.Number != 2 {
		t.Fatalf("cursor round-trip mismatch: got %+v", decoded)
	}

	for _, bad := range []string{"", "not-base64!!!", "YWJj", "MjAyNi0wMS0wMVQwMDowMDowMFp8YmFkIGlkIXwx"} {
		if _, err := DecodeHistoryCursor(bad); !errors.Is(err, ErrInvalid) {
			t.Fatalf("expected ErrInvalid for %q, got %v", bad, err)
		}
	}
}
