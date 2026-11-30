// Package audit defines the hash and verification rules for append-only chains.
package audit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

type Event struct {
	Shard         int             `json:"shard"`
	Sequence      int64           `json:"sequence"`
	ID            string          `json:"id"`
	Type          string          `json:"type"`
	TransactionID string          `json:"transaction_id,omitempty"`
	Payload       json.RawMessage `json:"payload"`
	PreviousHash  []byte          `json:"previous_hash"`
	Hash          []byte          `json:"hash"`
	OccurredAt    time.Time       `json:"occurred_at"`
}

type Head struct {
	Shard    int    `json:"shard"`
	Sequence int64  `json:"sequence"`
	Hash     []byte `json:"hash"`
}

type Snapshot struct {
	Version int    `json:"version"`
	Heads   []Head `json:"heads"`
}

type Report struct {
	Valid  bool   `json:"valid"`
	Chains int    `json:"chains"`
	Events int64  `json:"events"`
	Issue  string `json:"issue,omitempty"`
}

type Verifier struct {
	ordered []Head
	heads   map[int]Head
	current map[int]Head
	report  Report
}

func NewVerifier(snapshot Snapshot) *Verifier {
	v := &Verifier{heads: make(map[int]Head), current: make(map[int]Head), report: Report{Valid: true}}
	if snapshot.Version != 1 || len(snapshot.Heads) == 0 {
		v.fail("invalid audit snapshot header")
	}
	for _, head := range snapshot.Heads {
		_, duplicate := v.heads[head.Shard]
		if duplicate || head.Shard < 0 || head.Sequence < 0 || len(head.Hash) != sha256.Size {
			v.fail("invalid or duplicate audit head for shard %d", head.Shard)
			continue
		}
		v.heads[head.Shard] = head
		v.ordered = append(v.ordered, head)
	}
	v.report.Chains = len(v.heads)
	return v
}

func (v *Verifier) fail(format string, args ...any) {
	if v.report.Valid {
		v.report.Valid = false
		v.report.Issue = fmt.Sprintf(format, args...)
	}
}

func (v *Verifier) Add(event Event) {
	if !v.report.Valid {
		return
	}
	head, known := v.heads[event.Shard]
	if !known || event.Sequence > head.Sequence {
		v.fail("unexpected audit event in shard %d at sequence %d", event.Shard, event.Sequence)
		return
	}
	previous, seen := v.current[event.Shard]
	if !seen {
		previous.Hash = make([]byte, sha256.Size)
	}
	if err := Check(event, previous.Sequence+1, previous.Hash); err != nil {
		v.fail("audit shard %d at sequence %d: %v", event.Shard, event.Sequence, err)
		return
	}
	v.current[event.Shard] = Head{Shard: event.Shard, Sequence: event.Sequence, Hash: event.Hash}
	v.report.Events++
}

func (v *Verifier) Finish() Report {
	if !v.report.Valid {
		return v.report
	}
	for _, head := range v.ordered {
		observed, seen := v.current[head.Shard]
		if !seen {
			observed.Hash = make([]byte, sha256.Size)
		}
		if observed.Sequence != head.Sequence || !bytes.Equal(observed.Hash, head.Hash) {
			v.fail("audit head mismatch in shard %d", head.Shard)
		}
	}
	return v.report
}

// VerifyExport checks the newline-delimited snapshot produced by the exporter.
func VerifyExport(input io.Reader) (Report, error) {
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	var snapshot Snapshot
	if err := decoder.Decode(&snapshot); err != nil {
		return Report{}, err
	}
	verifier := NewVerifier(snapshot)
	for {
		var event Event
		err := decoder.Decode(&event)
		if errors.Is(err, io.EOF) {
			return verifier.Finish(), nil
		}
		if err != nil {
			return Report{}, err
		}
		verifier.Add(event)
	}
}

// Hash commits to the exact payload bytes and the previous digest. Version 1
// uses big-endian 64-bit integers, including the lengths of variable fields.
func Hash(event Event) [sha256.Size]byte {
	preimage := []byte("ledger-audit-v1")
	preimage = binary.BigEndian.AppendUint64(preimage, uint64(event.Shard))
	preimage = binary.BigEndian.AppendUint64(preimage, uint64(event.Sequence))
	preimage = binary.BigEndian.AppendUint64(preimage, uint64(event.OccurredAt.UnixMicro()))
	preimage = appendField(preimage, []byte(event.ID))
	preimage = appendField(preimage, []byte(event.Type))
	preimage = appendField(preimage, []byte(event.TransactionID))
	preimage = appendField(preimage, event.Payload)
	preimage = appendField(preimage, event.PreviousHash)
	return sha256.Sum256(preimage)
}

func appendField(destination, value []byte) []byte {
	destination = binary.BigEndian.AppendUint64(destination, uint64(len(value)))
	return append(destination, value...)
}

// Check verifies one event against its expected position and predecessor. The
// genesis predecessor is a 32-byte zero digest.
func Check(event Event, expectedSequence int64, expectedPrevious []byte) error {
	if event.Shard < 0 || event.ID == "" || event.Type == "" || event.OccurredAt.IsZero() ||
		event.OccurredAt.Nanosecond()%int(time.Microsecond) != 0 {
		return errors.New("invalid audit event metadata")
	}
	if event.Sequence < 1 || event.Sequence != expectedSequence {
		return fmt.Errorf("audit sequence %d, expected %d", event.Sequence, expectedSequence)
	}
	if len(expectedPrevious) != sha256.Size || !bytes.Equal(event.PreviousHash, expectedPrevious) {
		return errors.New("audit predecessor mismatch")
	}
	if !json.Valid(event.Payload) {
		return errors.New("invalid audit payload JSON")
	}
	digest := Hash(event)
	if !bytes.Equal(event.Hash, digest[:]) {
		return errors.New("audit event hash mismatch")
	}
	return nil
}
