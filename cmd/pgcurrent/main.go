// Command pgcurrent streams Postgres changes to clients over Server-Sent Events.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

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
// and be called from tests.
func run(ctx context.Context, logger *slog.Logger, dbURL string) error {
	logger.Info("starting")
	return replication.Stream(ctx, logger, replication.Config{DatabaseURL: dbURL})
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
