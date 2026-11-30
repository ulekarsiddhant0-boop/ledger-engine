// Package bench runs reproducible workloads in isolated PostgreSQL schemas.
package bench

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"

	"ledger-engine/internal/storage/postgres"
	"ledger-engine/internal/workload"
)

const Broken = "broken"

type Config struct {
	Version          int     `json:"version"`
	Seed             uint64  `json:"seed"`
	Wallets          int     `json:"wallets"`
	Merchants        int     `json:"merchants"`
	Jobs             int     `json:"jobs"`
	WarmupJobs       int     `json:"warmup_jobs"`
	Repeats          int     `json:"repeats"`
	Connections      int32   `json:"connections"`
	Shards           int     `json:"shards"`
	RequestTimeoutMS int     `json:"request_timeout_ms"`
	Groups           []Group `json:"groups"`
}

type Group struct {
	Workload   workload.Mix `json:"workload"`
	Strategies []string     `json:"strategies"`
	Theta      []float64    `json:"theta"`
	Workers    []int        `json:"workers"`
}

type Case struct {
	ID       string       `json:"case_id"`
	Strategy string       `json:"strategy"`
	Workload workload.Mix `json:"workload"`
	Theta    float64      `json:"theta"`
	Workers  int          `json:"workers"`
	Repeat   int          `json:"repeat"`
}

func ReadConfig(source io.Reader) (Config, error) {
	var config Config
	decoder := json.NewDecoder(source)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return config, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return config, fmt.Errorf("expected one benchmark configuration")
	}
	return config, nil
}

func (c Config) cases(allowBroken bool) ([]Case, error) {
	if c.Version != 1 || c.Wallets < 2 || c.Wallets > workload.MaxAccountsPerKind ||
		c.Merchants < 1 || c.Merchants > workload.MaxAccountsPerKind ||
		c.Jobs < 1 || c.Jobs > 250_000 || c.WarmupJobs < 0 || c.WarmupJobs > 250_000 ||
		c.Repeats < 1 || c.Repeats > 50 || c.Connections < 1 || c.Connections > 256 ||
		c.Shards < 1 || c.Shards > 32 || c.RequestTimeoutMS < 1 || c.RequestTimeoutMS > 300_000 {
		return nil, fmt.Errorf("invalid benchmark configuration dimensions")
	}
	if len(c.Groups) == 0 {
		return nil, fmt.Errorf("benchmark configuration requires at least one group")
	}
	var cases []Case
	seen := make(map[string]bool)
	for _, group := range c.Groups {
		if group.Workload != workload.Transfers && group.Workload != workload.Payouts && group.Workload != workload.Mixed {
			return nil, fmt.Errorf("invalid workload %q", group.Workload)
		}
		if len(group.Strategies) == 0 || len(group.Theta) == 0 || len(group.Workers) == 0 {
			return nil, fmt.Errorf("workload %s requires strategies, theta, and workers", group.Workload)
		}
		for _, theta := range group.Theta {
			if math.IsNaN(theta) || theta < 0 || theta > 2 {
				return nil, fmt.Errorf("invalid Zipf exponent %g", theta)
			}
			for _, workers := range group.Workers {
				if workers < 1 || workers > 512 {
					return nil, fmt.Errorf("invalid worker count %d", workers)
				}
				for _, strategy := range group.Strategies {
					if err := validateStrategy(strategy, group.Workload, allowBroken); err != nil {
						return nil, err
					}
					for repeat := 1; repeat <= c.Repeats; repeat++ {
						id := fmt.Sprintf("%s-%s-t%s-w%d-r%d", group.Workload, strategy, strconv.FormatFloat(theta+0, 'f', -1, 64), workers, repeat)
						if seen[id] || len(cases) >= 4096 {
							return nil, fmt.Errorf("duplicate case or too many benchmark cases: %s", id)
						}
						seen[id] = true
						cases = append(cases, Case{ID: id, Strategy: strategy, Workload: group.Workload, Theta: theta, Workers: workers, Repeat: repeat})
					}
				}
			}
		}
	}
	return cases, nil
}

func validateStrategy(strategy string, mix workload.Mix, allowBroken bool) error {
	switch postgres.Strategy(strategy) {
	case postgres.Ordered, postgres.Serializable, postgres.GroupCommit, postgres.Splitting:
		return nil
	case Broken:
		if allowBroken && mix != workload.Mixed {
			return nil
		}
		return fmt.Errorf("broken strategy requires -allow-broken and transfers or payouts")
	default:
		return fmt.Errorf("invalid strategy %q", strategy)
	}
}
