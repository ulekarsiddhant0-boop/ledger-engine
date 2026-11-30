package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ledger-engine/internal/outbox"
	"ledger-engine/internal/storage/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv("DATABASE_URL"), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, dsn string, output, diagnostics io.Writer) int {
	flags := flag.NewFlagSet("outbox", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	once := flags.Bool("once", false, "process one batch and exit")
	batchSize := flags.Int("batch", 50, "maximum deliveries per batch")
	if err := flags.Parse(args); err == flag.ErrHelp {
		return 0
	} else if err != nil {
		return 2
	}
	if flags.NArg() != 0 || *batchSize < 1 || *batchSize > 1000 {
		fmt.Fprintln(diagnostics, "Supply a batch size between 1 and 1000 and no positional arguments.")
		return 2
	}
	connect, cancel := context.WithTimeout(ctx, 10*time.Second)
	pool, err := postgres.OpenPool(connect, dsn)
	cancel()
	if err != nil {
		fmt.Fprintln(diagnostics, "Could not connect to PostgreSQL using DATABASE_URL")
		return 1
	}
	defer pool.Close()
	queue, err := outbox.New(pool, outbox.Options{})
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	for ctx.Err() == nil {
		batchContext, cancel := context.WithTimeout(ctx, 20*time.Second)
		count, err := queue.RunSampleBatch(batchContext, *batchSize)
		cancel()
		if count > 0 || *once {
			fmt.Fprintf(output, "Acknowledged %d outbox deliveries\n", count)
		}
		if err != nil && ctx.Err() == nil {
			fmt.Fprintf(diagnostics, "Outbox batch failed: %v\n", err)
			if *once {
				return 1
			}
		}
		if *once || ctx.Err() != nil {
			break
		}
		if count == *batchSize {
			continue
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return 0
}
