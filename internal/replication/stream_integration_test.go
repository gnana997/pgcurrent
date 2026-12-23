package replication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// testDBEnv names the environment variable holding the connection string of
// the database used by integration tests. The role must be able to replicate
// and to write to the orders table (the development superuser works).
// Integration tests are skipped when it is unset.
const testDBEnv = "PGCURRENT_TEST_DB"

func testDB(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv(testDBEnv)
	if dsn == "" {
		t.Skipf("%s not set; skipping integration test", testDBEnv)
	}
	return dsn
}

func TestStreamIntegration(t *testing.T) {
	dsn := testDB(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// A unique slot name lets this test run alongside other consumers.
	slot := fmt.Sprintf("pgcurrent_test_%d", time.Now().UnixNano())

	logs := newRecordingHandler()
	logger := slog.New(logs)

	errCh := make(chan error, 1)
	go func() {
		errCh <- Stream(ctx, logger, Config{
			DatabaseURL:    dsn,
			SlotName:       slot,
			StatusInterval: time.Second,
		})
	}()

	logs.waitFor(t, "streaming started", 10*time.Second)

	// Write a row through a regular (non-replication) connection.
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// Cleanups run after the test function returns, in reverse order of
	// registration: the row is deleted first, then the connection is closed.
	// (A defer would close the connection before any cleanup could use it.)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	item := "integration-" + slot
	if _, err := db.Exec(ctx,
		`INSERT INTO orders (user_id, item, amount) VALUES ('test', $1, 1)`, item); err != nil {
		t.Fatalf("insert: %v", err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DELETE FROM orders WHERE item = $1`, item); err != nil {
			t.Errorf("cleanup: delete test row: %v", err)
		}
	})

	// The transaction arrives as BEGIN, (RELATION), INSERT, COMMIT; the
	// INSERT is logged as a change event.
	logs.waitFor(t, "BEGIN", 10*time.Second)
	logs.waitFor(t, "change event", 5*time.Second)
	logs.waitFor(t, "COMMIT", 5*time.Second)

	// With a 1s interval, a status update must follow shortly.
	logs.waitFor(t, "sent status update", 5*time.Second)

	// Cancelling the context stops Stream with context.Canceled.
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Stream returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stream did not return after cancel")
	}

	// The temporary slot is dropped once the connection closes.
	waitUntil(t, 5*time.Second, func() bool {
		var n int
		err := db.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&n)
		return err == nil && n == 0
	}, "temporary slot %q was not dropped", slot)
}

// recordingHandler is a slog.Handler that forwards every record's message to
// a channel, so tests can wait for specific log events.
type recordingHandler struct {
	msgs chan string
}

func newRecordingHandler() *recordingHandler {
	return &recordingHandler{msgs: make(chan string, 1024)}
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	select {
	case h.msgs <- r.Message:
	default: // never block the code under test
	}
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

// waitFor consumes log messages until one equals msg, failing the test if
// none arrives within timeout. Messages consumed along the way are discarded.
func (h *recordingHandler) waitFor(t *testing.T, msg string, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case got := <-h.msgs:
			if got == msg {
				return
			}
		case <-deadline:
			t.Fatalf("timed out after %s waiting for log message %q", timeout, msg)
		}
	}
}

// waitUntil polls cond until it returns true, failing the test on timeout.
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf(format, args...)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
