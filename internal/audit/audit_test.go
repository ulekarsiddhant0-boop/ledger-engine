package audit_test

import (
	"encoding/hex"
	"testing"
	"time"

	"ledger-engine/internal/audit"
)

func TestCanonicalDigest(t *testing.T) {
	prior := make([]byte, 32)
	for i := range prior {
		prior[i] = byte(i)
	}
	event := audit.Event{
		Shard: 17, Sequence: 0x0102030405,
		ID: "ev-9", Type: "transfer", TransactionID: "tx-41",
		Payload: []byte("{\"memo\": \"caf\u00e9\", \"amount\":1}"), PreviousHash: prior,
		OccurredAt: time.UnixMicro(1700000000123456).In(time.FixedZone("UTC+05:30", 19800)),
	}
	// Produced independently with Python struct.pack and hashlib.sha256.
	const want = "fa95e6118cb8a81264d9522c325d013ac9325909d17e92bb1910f2f3c9a1aa55"
	digest := audit.Hash(event)
	if got := hex.EncodeToString(digest[:]); got != want {
		t.Fatalf("audit SHA-256 = %s, want %s", got, want)
	}
	event.Hash = digest[:]
	if err := audit.Check(event, event.Sequence, prior); err != nil {
		t.Fatal(err)
	}
	event.Payload = append(event.Payload, ' ')
	if err := audit.Check(event, event.Sequence, prior); err == nil {
		t.Fatal("audit check accepted a payload with changed bytes")
	}
}
