package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"ledger-engine/internal/bench"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "benchmarks/smoke.json", "path to the JSON benchmark configuration")
	out := flag.String("out", "", "new directory for requests.csv and summary.json")
	allowBroken := flag.Bool("allow-broken", false, "enable the experimental baseline in disposable benchmark schemas")
	timeout := flag.Duration("timeout", time.Hour, "maximum duration for the full run")
	flag.Parse()
	if flag.NArg() != 0 || *out == "" || *timeout <= 0 {
		return fmt.Errorf("usage: bench -config CONFIG -out NEW_DIRECTORY [-allow-broken] [-timeout DURATION]")
	}
	file, err := os.Open(*configPath)
	if err != nil {
		return err
	}
	config, err := bench.ReadConfig(file)
	_ = file.Close()
	if err != nil {
		return fmt.Errorf("read benchmark configuration: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return bench.Run(ctx, os.Getenv("LEDGER_BENCH_DATABASE_URL"), *out, config, *allowBroken, func(result bench.Result) {
		fmt.Printf("%s %d/%d successful %.1f requests/s p99=%s findings=%d reference_mismatches=%d\n", result.ID,
			result.Successes, result.Requests, result.RequestsPerSecond, time.Duration(result.LatencyNS.P99),
			result.Correctness.ReconciliationFindings, result.Correctness.ReferenceMismatches)
	})
}
