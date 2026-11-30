// Package domain defines the financial contract shared by storage strategies.
package domain

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"
)

var (
	ErrInvalid           = errors.New("invalid request")
	ErrOverflow          = errors.New("amount exceeds int64 range")
	ErrInsufficientFunds = errors.New("insufficient available funds")
	ErrNotFound          = errors.New("record not found")
	ErrConflict          = errors.New("conflicting request")
	ErrInvalidState      = errors.New("invalid transfer state")
	ErrExpired           = errors.New("transfer has expired")
	ErrBusy              = errors.New("operation temporarily unavailable")
)

var (
	idPattern       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

func ValidID(value string) bool { return idPattern.MatchString(value) }

func ValidCurrency(value string) bool { return currencyPattern.MatchString(value) }

func NewID() string { return rand.Text() }

type Side string

const (
	Debit  Side = "debit"
	Credit Side = "credit"
)

func (s Side) Opposite() Side {
	switch s {
	case Debit:
		return Credit
	case Credit:
		return Debit
	default:
		return ""
	}
}

type AccountKind string

const (
	System     AccountKind = "system"
	Wallet     AccountKind = "wallet"
	Merchant   AccountKind = "merchant"
	Fee        AccountKind = "fee"
	Settlement AccountKind = "settlement"
)

func (k AccountKind) NormalSide() Side {
	switch k {
	case System:
		return Debit
	case Wallet, Merchant, Fee, Settlement:
		return Credit
	default:
		return ""
	}
}

type AccountSpec struct {
	ID        string      `json:"id,omitempty"`
	Kind      AccountKind `json:"kind"`
	Currency  string      `json:"currency"`
	Overdraft int64       `json:"overdraft,omitempty"`
	Shards    int         `json:"shards,omitempty"`
}

func (a AccountSpec) Normalize() (AccountSpec, error) {
	if (a.ID != "" && !ValidID(a.ID)) || !ValidCurrency(a.Currency) || a.Kind.NormalSide() == "" {
		return a, fmt.Errorf("%w: account ID, currency or kind", ErrInvalid)
	}
	if a.Overdraft < 0 || (a.Overdraft > 0 && a.Kind != System) {
		return a, fmt.Errorf("%w: overdraft is available only on system accounts", ErrInvalid)
	}
	if a.Shards == 0 {
		a.Shards = 1
	}
	if a.Shards < 1 || a.Shards > 32 || (a.Shards > 1 && a.Kind != Merchant && a.Kind != Fee && a.Kind != Settlement) {
		return a, fmt.Errorf("%w: shard count or account kind", ErrInvalid)
	}
	return a, nil
}

type Account struct {
	AccountSpec
	Normal    Side      `json:"normal"`
	CreatedAt time.Time `json:"created_at"`
}

type Balance struct {
	Posted    int64 `json:"posted"`
	Reserved  int64 `json:"reserved"`
	Available int64 `json:"available"`
}

func NewBalance(posted, reserved, overdraft int64) (Balance, error) {
	if reserved < 0 || overdraft < 0 {
		return Balance{}, fmt.Errorf("%w: negative reservation or overdraft", ErrInvalid)
	}
	available, err := Add(posted, -reserved)
	if err != nil {
		return Balance{}, err
	}
	if available < -overdraft {
		return Balance{}, ErrInsufficientFunds
	}
	return Balance{Posted: posted, Reserved: reserved, Available: available}, nil
}

func Add(left, right int64) (int64, error) {
	if (right > 0 && left > math.MaxInt64-right) || (right < 0 && left < math.MinInt64-right) {
		return 0, ErrOverflow
	}
	return left + right, nil
}
