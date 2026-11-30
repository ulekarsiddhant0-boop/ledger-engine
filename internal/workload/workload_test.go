package workload

import (
	"math"
	"reflect"
	"testing"

	"ledger-engine/internal/domain"
)

func TestFiniteZipf(t *testing.T) {
	var previousFirst float64
	for _, theta := range []float64{0, 0.9, 1.1} {
		zipf, err := NewZipf(1000, theta)
		if err != nil {
			t.Fatal(err)
		}
		var total float64
		last := 1.0
		for rank := range 1000 {
			p := zipf.Probability(rank)
			if math.IsNaN(p) || p <= 0 || p > last+1e-14 || theta == 0 && math.Abs(p-0.001) > 1e-14 {
				t.Fatalf("theta %f rank %d probability %f", theta, rank, p)
			}
			total += p
			last = p
		}
		if math.Abs(total-1) > 1e-14 || zipf.Probability(0) <= previousFirst {
			t.Fatalf("theta %f total %f first %f", theta, total, zipf.Probability(0))
		}
		previousFirst = zipf.Probability(0)
	}
}

func TestGeneratedOperationMixes(t *testing.T) {
	config := Config{Mix: Mixed, Theta: 0.9, Seed: 100, Wallets: 10, Merchants: 5, Jobs: 1000}
	first, err := Generate(config)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Generate(config)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("same seed generated different jobs (%v)", err)
	}
	counts := make(map[domain.OperationKind]int)
	replays := 0
	for _, job := range first {
		if err := job.First.Validate(); err != nil {
			t.Fatalf("invalid generated operation %+v: %v", job.First, err)
		}
		counts[job.First.Kind]++
		counts[job.Follow]++
		if job.Replay {
			replays++
		}
	}
	for _, kind := range []domain.OperationKind{domain.Move, domain.Deposit, domain.Withdrawal, domain.Journal,
		domain.Reserve, domain.PostPending, domain.VoidPending, domain.Reverse} {
		if counts[kind] == 0 {
			t.Fatalf("missing operation %s", kind)
		}
	}
	if replays == 0 {
		t.Fatal("missing replay workload")
	}

	for _, mix := range []Mix{Transfers, Payouts} {
		config.Mix = mix
		jobs, err := Generate(config)
		if err != nil {
			t.Fatal(err)
		}
		for _, job := range jobs {
			if job.First.Kind != domain.Move || job.Replay || job.Follow != "" {
				t.Fatalf("unexpected %s job: %+v", mix, job)
			}
		}
	}
}
