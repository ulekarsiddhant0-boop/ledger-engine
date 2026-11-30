package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"ledger-engine/internal/audit"
	"ledger-engine/internal/storage/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv("DATABASE_URL"), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, dsn string, out, diagnostics io.Writer) int {
	if len(args) == 2 && args[0] == "verify-file" {
		input, err := os.Open(args[1])
		if err != nil {
			fmt.Fprintln(diagnostics, "Could not open the audit export")
			return 1
		}
		defer input.Close()
		report, err := audit.VerifyExport(input)
		if err != nil {
			fmt.Fprintln(diagnostics, "Could not read the audit export")
			return 1
		}
		return reportStatus(report, out, diagnostics)
	}
	export := (len(args) == 1 || len(args) == 2) && args[0] == "export"
	if !export && (len(args) != 1 || args[0] != "verify") {
		fmt.Fprintln(diagnostics, "Usage: go run ./cmd/audit verify|export [PATH]|verify-file PATH")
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
	store := postgres.New(pool)
	if export {
		if err := exportAudit(ctx, store, args[1:], out); err != nil {
			fmt.Fprintln(diagnostics, "Could not export the audit log")
			return 1
		}
		return 0
	}
	report, err := store.VerifyAudit(ctx)
	if err != nil {
		fmt.Fprintln(diagnostics, "Could not verify the audit log")
		return 1
	}
	return reportStatus(report, out, diagnostics)
}

func exportAudit(ctx context.Context, store *postgres.Store, args []string, output io.Writer) error {
	if len(args) == 0 {
		return store.ExportAudit(ctx, output)
	}
	file, err := os.OpenFile(args[0], os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	exportErr := store.ExportAudit(ctx, file)
	closeErr := file.Close()
	if exportErr != nil {
		return exportErr
	}
	return closeErr
}

func reportStatus(report audit.Report, out, diagnostics io.Writer) int {
	if err := json.NewEncoder(out).Encode(report); err != nil {
		fmt.Fprintln(diagnostics, "Could not write the audit report")
		return 1
	}
	if !report.Valid {
		return 1
	}
	return 0
}
