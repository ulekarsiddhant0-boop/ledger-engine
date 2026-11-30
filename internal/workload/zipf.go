// Package workload builds deterministic workloads independently of storage.
package workload

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
)

// Zipf samples ranks from a finite distribution with weights (rank+1)^(-theta).
type Zipf struct {
	cumulative []float64
}

func NewZipf(size int, theta float64) (Zipf, error) {
	if size < 1 || size > 1_000_000 || math.IsNaN(theta) || theta < 0 || theta > 2 {
		return Zipf{}, fmt.Errorf("invalid Zipf size or exponent")
	}
	weights := make([]float64, size)
	var sum float64
	for rank := range weights {
		sum += math.Pow(float64(rank+1), -theta)
		weights[rank] = sum
	}
	for rank := range weights {
		weights[rank] /= sum
	}
	return Zipf{cumulative: weights}, nil
}

func (z Zipf) Probability(rank int) float64 {
	if rank < 0 || rank >= len(z.cumulative) {
		return 0
	}
	if rank == 0 {
		return z.cumulative[0]
	}
	return z.cumulative[rank] - z.cumulative[rank-1]
}

func (z Zipf) Sample(random *rand.Rand) int {
	p := random.Float64()
	return sort.Search(len(z.cumulative), func(rank int) bool { return z.cumulative[rank] > p })
}
