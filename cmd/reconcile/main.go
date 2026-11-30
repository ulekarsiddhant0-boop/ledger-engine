package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ledger-engine/internal/reconcile"
	"ledger-engine/internal/storage/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv("DATABASE_URL"), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, connectionURL string, output, diagnostics io.Writer) int {
	flags := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	limit := flags.Int("limit", reconcile.MaxFindings, "maximum detailed findings in the JSON report")
	if err := flags.Parse(args); err == flag.ErrHelp {
		return 0
	} else if err != nil || flags.NArg() != 0 || *limit < 1 || *limit > reconcile.MaxFindings {
		fmt.Fprintf(diagnostics, "Usage: reconcile [-limit 1..%d]\n", reconcile.MaxFindings)
		return 2
	}
	connect, cancel := context.WithTimeout(ctx, 10*time.Second)
	pool, err := postgres.OpenPool(connect, connectionURL)
	cancel()
	if err != nil {
		fmt.Fprintln(diagnostics, "Could not connect to PostgreSQL using DATABASE_URL")
		return 2
	}
	defer pool.Close()
	report, err := reconcile.Run(ctx, pool, *limit)
	if err != nil {
		fmt.Fprintln(diagnostics, "Could not reconcile the ledger")
		return 2
	}
	if err := json.NewEncoder(output).Encode(report); err != nil {
		fmt.Fprintln(diagnostics, "Could not write the reconciliation report")
		return 2
	}
	if !report.Clean {
		return 1
	}
	return 0
}
