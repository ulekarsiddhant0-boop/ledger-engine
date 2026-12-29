package domain

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// HistoryCursor identifies the last entry seen in keyset pagination ordered by
// (posted_at DESC, transaction_id DESC, entry_no DESC).
type HistoryCursor struct {
	PostedAt      time.Time
	TransactionID string
	Number        int
}

func EncodeHistoryCursor(c HistoryCursor) string {
	raw := fmt.Sprintf("%s|%s|%d", c.PostedAt.UTC().Format(time.RFC3339Nano), c.TransactionID, c.Number)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func DecodeHistoryCursor(encoded string) (HistoryCursor, error) {
	if encoded == "" || len(encoded) > 256 {
		return HistoryCursor{}, fmt.Errorf("%w: invalid history cursor", ErrInvalid)
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return HistoryCursor{}, fmt.Errorf("%w: invalid history cursor encoding", ErrInvalid)
	}
	parts := strings.Split(string(raw), "|")
	if len(parts) != 3 {
		return HistoryCursor{}, fmt.Errorf("%w: malformed history cursor", ErrInvalid)
	}
	ts, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil || !ValidID(parts[1]) {
		return HistoryCursor{}, fmt.Errorf("%w: invalid history cursor fields", ErrInvalid)
	}
	num, err := strconv.Atoi(parts[2])
	if err != nil || num < 0 {
		return HistoryCursor{}, fmt.Errorf("%w: invalid history cursor entry number", ErrInvalid)
	}
	return HistoryCursor{PostedAt: ts.UTC(), TransactionID: parts[1], Number: num}, nil
}
