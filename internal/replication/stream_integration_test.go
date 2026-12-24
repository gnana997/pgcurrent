package replication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

	// Unbuffered, so a transaction counts as delivered only when the test
	// receives it.
	txs := make(chan *change.Transaction)
	errCh := make(chan error, 1)
	go func() {
		errCh <- Stream(ctx, logger, Config{
			DatabaseURL:    dsn,
			SlotName:       slot,
			Temporary:      true,
			StatusInterval: time.Second,
		}, txs)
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

	// Hold the consumer back for a few status intervals. The transaction
	// has been received but not delivered, so it must not be confirmed.
	time.Sleep(3 * time.Second)
	var heldLSN string
	if err := db.QueryRow(ctx,
		`SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`,
		slot).Scan(&heldLSN); err != nil {
		t.Fatalf("read confirmed position: %v", err)
	}

	tx := waitForInsert(t, txs, item, 10*time.Second)
	var early bool
	if err := db.QueryRow(ctx, `SELECT $1::pg_lsn >= $2::pg_lsn`, heldLSN, tx.LSN.String()).Scan(&early); err != nil {
		t.Fatalf("compare positions: %v", err)
	}
	if early {
		t.Errorf("slot confirmed %s before the transaction at %s was delivered", heldLSN, tx.LSN)
	}
	if len(tx.Events) != 1 {
		t.Errorf("transaction has %d events, want 1", len(tx.Events))
	}
	if tx.XID == 0 || tx.LSN == 0 || tx.CommitTime.IsZero() {
		t.Errorf("transaction is missing commit details: xid=%d lsn=%q commit_time=%s",
			tx.XID, tx.LSN, tx.CommitTime)
	}

	// Once delivered, the transaction is confirmed to the server with the
	// next status update (at most 1s later).
	waitUntil(t, 5*time.Second, func() bool {
		var confirmed bool
		err := db.QueryRow(context.Background(),
			`SELECT confirmed_flush_lsn >= $1::pg_lsn FROM pg_replication_slots WHERE slot_name = $2`,
			tx.LSN.String(), slot).Scan(&confirmed)
		return err == nil && confirmed
	}, "slot %q did not confirm the delivered transaction at %s", slot, tx.LSN)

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

	waitClosed(t, txs, 5*time.Second)

	// The temporary slot is dropped once the connection closes.
	waitUntil(t, 5*time.Second, func() bool {
		var n int
		err := db.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&n)
		return err == nil && n == 0
	}, "temporary slot %q was not dropped", slot)
}

// TestStreamConfirmsUnpublishedWALIntegration checks that the slot's
// confirmed position keeps up with WAL written only to tables outside the
// publication, for which the server sends no transactions at all.
func TestStreamConfirmsUnpublishedWALIntegration(t *testing.T) {
	dsn := testDB(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	suffix := time.Now().UnixNano()
	slot := fmt.Sprintf("pgcurrent_test_%d", suffix)
	table := fmt.Sprintf("pgcurrent_test_unpublished_%d", suffix)
	if _, err := db.Exec(ctx, "CREATE TABLE "+table+" (n int)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), "DROP TABLE "+table); err != nil {
			t.Errorf("cleanup: drop %s: %v", table, err)
		}
	})

	logs := newRecordingHandler()
	txs := make(chan *change.Transaction)
	errCh := make(chan error, 1)
	go func() {
		errCh <- Stream(ctx, slog.New(logs), Config{
			DatabaseURL:    dsn,
			SlotName:       slot,
			Temporary:      true,
			StatusInterval: time.Second,
		}, txs)
	}()
	// Other activity on the database may still produce transactions; keep
	// receiving so Stream never waits on this test. The loop ends when
	// Stream closes txs. Positions must only increase, starting with a
	// progress mark.
	var mu sync.Mutex
	var first change.LSN
	marks := map[change.LSN]bool{}
	go func() {
		var last *change.Transaction
		for tx := range txs {
			if last == nil && !tx.Progress() {
				t.Errorf("first value is transaction %d, want a progress mark", tx.XID)
			}
			if last != nil && tx.LSN <= last.LSN {
				t.Errorf("position %s after %s, want increasing positions", tx.LSN, last.LSN)
			}
			last = tx
			if tx.Progress() {
				mu.Lock()
				if first == 0 {
					first = tx.LSN
				}
				marks[tx.LSN] = true
				mu.Unlock()
			}
		}
	}()
	logs.waitFor(t, "streaming started", 10*time.Second)
	// The stream starts with a mark, before anything is written.
	waitUntil(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return first != 0
	}, "no progress mark when streaming started")

	if _, err := db.Exec(ctx, "INSERT INTO "+table+" SELECT generate_series(1, 1000)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	var written string
	if err := db.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&written); err != nil {
		t.Fatalf("read WAL position: %v", err)
	}

	// Both reported positions must move: the slot's confirmed position
	// (from the flush position) and the write position.
	waitUntil(t, 10*time.Second, func() bool {
		var confirmed bool
		err := db.QueryRow(context.Background(), `
			SELECT s.confirmed_flush_lsn >= $1::pg_lsn AND r.write_lsn >= $1::pg_lsn
			FROM pg_replication_slots s JOIN pg_stat_replication r ON r.pid = s.active_pid
			WHERE s.slot_name = $2`,
			written, slot).Scan(&confirmed)
		return err == nil && confirmed
	}, "slot %q did not confirm unpublished WAL up to %s", slot, written)

	// So that clients can tell they missed nothing, the stream also
	// reports this progress, with a mark just before the confirmed position.
	var want change.LSN
	if err := want.UnmarshalText([]byte(written)); err != nil {
		t.Fatal(err)
	}
	// Exactly before: a transaction could commit at the confirmed position.
	// Marks are sent as the position moves, and it is confirmed with the
	// next status update, so with other activity on the server the latest
	// mark may stay ahead of it: one sent earlier is just before it.
	waitUntil(t, 10*time.Second, func() bool {
		var confirmed string
		if err := db.QueryRow(context.Background(),
			"SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&confirmed); err != nil {
			return false
		}
		var c change.LSN
		if err := c.UnmarshalText([]byte(confirmed)); err != nil {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		return c-1 >= want-1 && marks[c-1]
	}, "no progress mark at %s or later, just before the confirmed position", want-1)

	cancel()
	select {
	case <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("Stream did not return after cancel")
	}
}

// TestStreamResumesFromSlotIntegration checks that a permanent slot
// outlives Stream, and that the next Stream starts where the last stopped:
// it delivers what was committed in between, and nothing from before.
func TestStreamResumesFromSlotIntegration(t *testing.T) {
	dsn := testDB(t)
	db, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	slot := fmt.Sprintf("pgcurrent_test_%d", time.Now().UnixNano())
	t.Cleanup(func() { dropSlot(t, db, slot) })
	item := func(name string) string { return name + "-" + slot }
	insert := func(name string) {
		t.Helper()
		if _, err := db.Exec(t.Context(),
			`INSERT INTO orders (user_id, item, amount) VALUES ('test', $1, 1)`, item(name)); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DELETE FROM orders WHERE item LIKE $1`, "%-"+slot); err != nil {
			t.Errorf("cleanup: delete test rows: %v", err)
		}
	})

	first := startStream(t, dsn, slot)
	if v := first.next(t); !v.Progress() {
		t.Fatalf("first value is transaction %d, want a progress mark", v.XID)
	}
	insert("before")
	waitForInsert(t, first.txs, item("before"), 10*time.Second)

	// Stopping records the position in the slot, and passes it on as a
	// last mark, just before it.
	first.cancel()
	var last *change.Transaction
	for tx := range first.txs {
		last = tx
	}
	if err := <-first.err; !errors.Is(err, context.Canceled) {
		t.Fatalf("Stream returned %v, want context.Canceled", err)
	}
	var confirmed change.LSN
	waitUntil(t, 5*time.Second, func() bool {
		var text string
		var active bool
		err := db.QueryRow(context.Background(),
			`SELECT confirmed_flush_lsn::text, active FROM pg_replication_slots WHERE slot_name = $1`,
			slot).Scan(&text, &active)
		return err == nil && !active && confirmed.UnmarshalText([]byte(text)) == nil
	}, "slot %q is gone or still active after Stream returned", slot)
	if last == nil || !last.Progress() || last.LSN != confirmed-1 {
		t.Fatalf("last value %+v, want a progress mark at %s, just before the confirmed position", last, confirmed-1)
	}

	insert("between")

	// A temporary slot cannot take the permanent one's name.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = Stream(ctx, slog.New(slog.DiscardHandler), Config{DatabaseURL: dsn, SlotName: slot, Temporary: true}, make(chan *change.Transaction))
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Errorf("Stream with a temporary slot of the same name returned %v, want it to exist already", err)
	}

	second := startStream(t, dsn, slot)
	second.logs.waitFor(t, "resuming from slot", 10*time.Second)
	if v := second.next(t); !v.Progress() || v.LSN != confirmed-1 {
		t.Fatalf("first value %+v, want a progress mark at %s, where the last Stream stopped", v, confirmed-1)
	}
	// waitForInsert skips other transactions, so check that "before" is
	// not among them.
	for deadline := time.After(10 * time.Second); ; {
		var tx *change.Transaction
		select {
		case tx = <-second.txs:
			if tx == nil {
				t.Fatal("Stream stopped before the row inserted between the Streams arrived")
			}
		case <-deadline:
			t.Fatal("the row inserted between the Streams did not arrive within 10s")
		}
		if hasItem(tx, item("before")) {
			t.Fatalf("transaction %d from before the last Stream stopped was sent again", tx.XID)
		}
		if hasItem(tx, item("between")) {
			break
		}
	}

	// Only one Stream at a time can use the slot: another waits, then
	// gives up.
	defer func(wait time.Duration) { slotReleaseWait = wait }(slotReleaseWait)
	slotReleaseWait = time.Second
	third := startStream(t, dsn, slot)
	select {
	case err := <-third.err:
		if err == nil || !strings.Contains(err.Error(), "in use by server process") {
			t.Errorf("a second Stream on the slot returned %v, want it in use", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a second Stream on the slot did not return")
	}
	second.cancel()
	waitClosed(t, second.txs, 5*time.Second)
}

// testStream is a Stream running in the background.
type testStream struct {
	txs    chan *change.Transaction
	err    chan error
	logs   *recordingHandler
	cancel context.CancelFunc
}

// startStream starts a Stream from the permanent slot called slot. Its
// channel is unbuffered, so that a value is delivered only once the test
// receives it.
func startStream(t *testing.T, dsn, slot string) *testStream {
	t.Helper()
	return startStreamWith(t, Config{DatabaseURL: dsn, SlotName: slot, StatusInterval: time.Second})
}

// startStreamWith starts a Stream with cfg.
func startStreamWith(t *testing.T, cfg Config) *testStream {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	s := &testStream{txs: make(chan *change.Transaction), err: make(chan error, 1), logs: newRecordingHandler(), cancel: cancel}
	go func() {
		s.err <- Stream(ctx, slog.New(s.logs), cfg, s.txs)
	}()
	return s
}

// next receives the next value.
func (s *testStream) next(t *testing.T) *change.Transaction {
	t.Helper()
	select {
	case tx, ok := <-s.txs:
		if !ok {
			t.Fatalf("Stream stopped: %v", <-s.err)
		}
		return tx
	case <-time.After(10 * time.Second):
		t.Fatal("no value within 10s")
		return nil
	}
}

// dropSlot drops the slot called slot, once no process streams from it.
func dropSlot(t *testing.T, db *pgx.Conn, slot string) {
	t.Helper()
	waitUntil(t, 10*time.Second, func() bool {
		_, err := db.Exec(context.Background(),
			`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active`, slot)
		if err != nil {
			return false
		}
		var n int
		err = db.QueryRow(context.Background(), `SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&n)
		return err == nil && n == 0
	}, "cannot drop slot %q", slot)
}

// TestSessionSettingsIntegration checks that the server applies the pinned
// settings to the replication session, where pgoutput formats values.
func TestSessionSettingsIntegration(t *testing.T) {
	dsn := testDB(t)

	cfg, err := replicationConnConfig(dsn)
	if err != nil {
		t.Fatalf("replicationConnConfig: %v", err)
	}
	conn, err := pgconn.ConnectConfig(t.Context(), cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	for name, want := range sessionSettings {
		results, err := conn.Exec(t.Context(), "SHOW "+name).ReadAll()
		if err != nil {
			t.Fatalf("SHOW %s: %v", name, err)
		}
		got := string(results[0].Rows[0][0])
		// DateStyle also reports the field order, e.g. "ISO, MDY".
		if got != want && !strings.HasPrefix(got, want+",") {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

// waitForInsert receives transactions from txs until one inserts an order
// with the given item, and returns it. Transactions from other activity on
// the database are skipped.
func waitForInsert(t *testing.T, txs <-chan *change.Transaction, item string, timeout time.Duration) *change.Transaction {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case tx, ok := <-txs:
			if !ok {
				t.Fatal("transaction channel closed before the insert arrived")
			}
			for _, ev := range tx.Events {
				if ev.Op == change.Insert && ev.Table == "orders" && ev.New["item"] == item {
					return tx
				}
			}
		case <-deadline:
			t.Fatalf("timed out after %s waiting for the insert of %q", timeout, item)
		}
	}
}

// hasItem reports whether tx inserts an order with the given item.
func hasItem(tx *change.Transaction, item string) bool {
	for _, ev := range tx.Events {
		if ev.Op == change.Insert && ev.Table == "orders" && ev.New["item"] == item {
			return true
		}
	}
	return false
}

// waitClosed drains txs until it is closed, failing the test if that does
// not happen within timeout. Transactions from other database activity may
// still be buffered.
func waitClosed(t *testing.T, txs <-chan *change.Transaction, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case _, ok := <-txs:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatalf("transaction channel still open %s after Stream returned", timeout)
		}
	}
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
