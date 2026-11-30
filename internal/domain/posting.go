package domain

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/big"
	"time"
)

const MaxEntries = 256

type Entry struct {
	AccountID string `json:"account_id"`
	Currency  string `json:"currency"`
	Side      Side   `json:"side"`
	Amount    int64  `json:"amount"`
}

func (e Entry) Delta(normal Side) int64 {
	if e.Side == normal {
		return e.Amount
	}
	return -e.Amount
}

func ValidateEntries(entries []Entry) error {
	if len(entries) < 2 || len(entries) > MaxEntries {
		return fmt.Errorf("%w: a posting needs between 2 and %d entries", ErrInvalid, MaxEntries)
	}
	totals := make(map[string]*big.Int)
	for _, entry := range entries {
		if !ValidID(entry.AccountID) || !ValidCurrency(entry.Currency) || entry.Side.Opposite() == "" || entry.Amount <= 0 {
			return fmt.Errorf("%w: malformed ledger entry", ErrInvalid)
		}
		sum := totals[entry.Currency]
		if sum == nil {
			sum = new(big.Int)
			totals[entry.Currency] = sum
		}
		sum.Add(sum, big.NewInt(entry.Delta(Debit)))
	}
	for _, sum := range totals {
		if sum.Sign() != 0 {
			return fmt.Errorf("%w: debits and credits differ for a currency", ErrInvalid)
		}
	}
	return nil
}

// DirectionalEntries posts a movement between like-normal accounts, or a
// customer movement paired with a debit-normal external clearing account.
func DirectionalEntries(kind OperationKind, source, destination Account, amount int64) ([]Entry, error) {
	if !ValidCurrency(source.Currency) || source.Currency != destination.Currency {
		return nil, fmt.Errorf("%w: debit and credit accounts must share a currency", ErrInvalid)
	}
	sourceSide, destinationSide := source.Normal.Opposite(), destination.Normal
	switch kind {
	case Deposit:
		if source.Kind != System || destination.Kind == System {
			return nil, fmt.Errorf("%w: deposits require a system source", ErrInvalid)
		}
		sourceSide = source.Normal
	case Withdrawal:
		if source.Kind == System || destination.Kind != System {
			return nil, fmt.Errorf("%w: withdrawals require a system destination", ErrInvalid)
		}
		destinationSide = destination.Normal.Opposite()
	case Move, Reserve, PostPending:
		if source.Normal != destination.Normal {
			return nil, fmt.Errorf("%w: transfers require like-normal accounts", ErrInvalid)
		}
	default:
		return nil, fmt.Errorf("%w: unsupported directional posting", ErrInvalid)
	}
	entries := []Entry{
		{AccountID: source.ID, Currency: source.Currency, Side: sourceSide, Amount: amount},
		{AccountID: destination.ID, Currency: destination.Currency, Side: destinationSide, Amount: amount},
	}
	if source.ID == destination.ID {
		return nil, fmt.Errorf("%w: source and destination must differ", ErrInvalid)
	}
	if err := ValidateEntries(entries); err != nil {
		return nil, err
	}
	return entries, nil
}

type OperationKind string

const (
	Deposit     OperationKind = "deposit"
	Withdrawal  OperationKind = "withdrawal"
	Move        OperationKind = "transfer"
	Journal     OperationKind = "journal"
	Reverse     OperationKind = "reversal"
	Reserve     OperationKind = "pending"
	PostPending OperationKind = "post"
	VoidPending OperationKind = "void"
	Expire      OperationKind = "expire"
)

type Operation struct {
	Kind        OperationKind `json:"kind"`
	Source      string        `json:"source,omitempty"`
	Destination string        `json:"destination,omitempty"`
	Amount      int64         `json:"amount,omitempty"`
	Entries     []Entry       `json:"entries,omitempty"`
	Reference   string        `json:"reference,omitempty"`
	TTLSeconds  int           `json:"ttl_seconds,omitempty"`
}

func (o Operation) Validate() error {
	switch o.Kind {
	case Deposit, Withdrawal, Move, Reserve:
		if !ValidID(o.Source) || !ValidID(o.Destination) || o.Source == o.Destination || o.Amount <= 0 ||
			o.Reference != "" || len(o.Entries) > 0 {
			return fmt.Errorf("%w: source, destination or amount", ErrInvalid)
		}
		if o.Kind == Reserve {
			if o.TTLSeconds < 1 || o.TTLSeconds > 30*24*60*60 {
				return fmt.Errorf("%w: pending TTL must be between one second and 30 days", ErrInvalid)
			}
		} else if o.TTLSeconds != 0 {
			return fmt.Errorf("%w: TTL is only available for pending transfers", ErrInvalid)
		}
	case Journal:
		if o.Source != "" || o.Destination != "" || o.Amount != 0 || o.Reference != "" || o.TTLSeconds != 0 {
			return fmt.Errorf("%w: journal accepts only entries", ErrInvalid)
		}
		return ValidateEntries(o.Entries)
	case Reverse, PostPending, VoidPending, Expire:
		if !ValidID(o.Reference) || o.Source != "" || o.Destination != "" || o.Amount != 0 ||
			o.TTLSeconds != 0 || len(o.Entries) != 0 {
			return fmt.Errorf("%w: operation requires a reference", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: unknown operation", ErrInvalid)
	}
	return nil
}

// RequestHash hashes validated, normalized request structs. Entry order is part
// of the request. Transport whitespace and JSON object field order are irrelevant.
func RequestHash(scope string, request any) ([32]byte, error) {
	envelope := struct {
		Version int    `json:"version"`
		Scope   string `json:"scope"`
		Request any    `json:"request"`
	}{1, scope, request}
	canonical, err := json.Marshal(envelope)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(canonical), nil
}

type TransferState string

const (
	Pending TransferState = "PENDING"
	Posted  TransferState = "POSTED"
	Voided  TransferState = "VOIDED"
	Expired TransferState = "EXPIRED"
)

func Resolve(state TransferState, action OperationKind, now, expires time.Time) (TransferState, error) {
	if state != Pending {
		return "", ErrInvalidState
	}
	switch action {
	case PostPending, VoidPending:
		if !now.Before(expires) {
			return "", ErrExpired
		}
		if action == PostPending {
			return Posted, nil
		}
		return Voided, nil
	case Expire:
		if now.Before(expires) {
			return "", ErrInvalidState
		}
		return Expired, nil
	default:
		return "", ErrInvalidState
	}
}

type Transfer struct {
	ID                  string        `json:"id"`
	Source              string        `json:"source"`
	Destination         string        `json:"destination"`
	Currency            string        `json:"currency"`
	Amount              int64         `json:"amount"`
	State               TransferState `json:"state"`
	CreatedAt           time.Time     `json:"created_at"`
	ExpiresAt           *time.Time    `json:"expires_at,omitempty"`
	ResolvedAt          *time.Time    `json:"resolved_at,omitempty"`
	LedgerTransactionID string        `json:"ledger_transaction_id,omitempty"`
}

type HistoryEntry struct {
	Entry
	TransactionID string        `json:"transaction_id"`
	Kind          OperationKind `json:"kind"`
	Number        int           `json:"number"`
	Shard         int           `json:"shard"`
	PostedAt      time.Time     `json:"posted_at"`
}

type Result struct {
	TransactionID string    `json:"transaction_id,omitempty"`
	Transfer      *Transfer `json:"transfer,omitempty"`
	Replayed      bool      `json:"-"`
}
