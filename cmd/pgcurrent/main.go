// Command pgcurrent streams committed Postgres transactions as
// newline-delimited JSON on standard output. Logs go to standard error.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/replication"
)

func main() {
	dbURL := flag.String("db",
		envOr("PGCURRENT_DB", "postgres://pgcurrent:pgcurrent@127.0.0.1:5432/app?sslmode=disable"),
		"Postgres connection URL (replication=database is added automatically)")
	verbose := flag.Bool("v", false, "verbose: also log keepalives and status updates")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	// ctx is cancelled on SIGINT or SIGTERM to trigger a graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, *dbURL); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("pgcurrent stopped", "err", err)
		os.Exit(1)
	}
	logger.Info("bye")
}

// run holds the program logic, separate from main so it can return errors
// and be called from tests. It writes each transaction from Stream to stdout
// as one line of JSON.
func run(ctx context.Context, logger *slog.Logger, dbURL string) error {
	logger.Info("starting")

	// Cancelling ctx stops Stream if run returns before it does.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The buffer lets Stream keep receiving while a write is in progress.
	txs := make(chan *change.Transaction, 64)
	// errCh has room for Stream's result, so the goroutine can always finish
	// even if nobody receives from errCh.
	errCh := make(chan error, 1)
	go func() {
		errCh <- replication.Stream(ctx, logger, replication.Config{DatabaseURL: dbURL}, txs)
	}()

	enc := json.NewEncoder(os.Stdout)
	var writeErr error
	for tx := range txs { // ends when Stream returns and closes txs
		if writeErr != nil {
			continue // drain until Stream has stopped
		}
		if err := enc.Encode(tx); err != nil {
			writeErr = fmt.Errorf("write transaction: %w", err)
			cancel()
		}
	}

	// Stream has returned, so its connection is closed and the temporary
	// slot dropped.
	streamErr := <-errCh
	if writeErr != nil {
		return writeErr
	}
	return streamErr
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
