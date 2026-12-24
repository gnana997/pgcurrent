package replication

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pgx/v5"
)

// TestStreamReconnectsIntegration checks that Stream reconnects when its
// connection is lost, and continues where it got: rows written before,
// while and after the connection is lost each arrive exactly once.
func TestStreamReconnectsIntegration(t *testing.T) {
	dsn := testDB(t)
	db, slot, insert := reconnectFixture(t, dsn)

	s := startStreamWith(t, Config{DatabaseURL: dsn, SlotName: slot, StatusInterval: time.Second,
		ReconnectMin: 10 * time.Millisecond, ReconnectMax: 50 * time.Millisecond})
	if v := s.next(t); !v.Progress() {
		t.Fatalf("first value is transaction %d, want a progress mark", v.XID)
	}
	seen := collectItems(s.txs)

	const losses = 5
	var want []string
	for i := range losses {
		before, during := fmt.Sprintf("before-%d", i), fmt.Sprintf("during-%d", i)
		insert(before)
		want = append(want, before)
		seen.waitFor(t, slot, before)
		terminateSlotProcess(t, db, slot)
		insert(during) // while Stream reconnects, or once it has
		want = append(want, during)
		s.logs.waitFor(t, "streaming resumed", 15*time.Second)
	}
	insert("after")
	want = append(want, "after")
	seen.waitFor(t, slot, "after")

	for _, item := range want {
		if n := seen.count(item + "-" + slot); n != 1 {
			t.Errorf("row %q arrived %d times, want once", item, n)
		}
	}
}

// TestStreamStopsWhenSlotGoneIntegration checks that Stream gives up,
// rather than reconnecting, when the slot it streamed from is dropped while
// it is disconnected: what was committed meanwhile is lost to it.
func TestStreamStopsWhenSlotGoneIntegration(t *testing.T) {
	dsn := testDB(t)
	db, slot, _ := reconnectFixture(t, dsn)

	// Long enough to drop the slot before Stream reconnects.
	s := startStreamWith(t, Config{DatabaseURL: dsn, SlotName: slot, StatusInterval: time.Second,
		ReconnectMin: 4 * time.Second, ReconnectMax: 4 * time.Second})
	s.next(t)
	go func() {
		for range s.txs { // keep Stream from waiting on its consumer
		}
	}()
	terminateSlotProcess(t, db, slot)
	waitUntil(t, 5*time.Second, func() bool {
		_, err := db.Exec(context.Background(),
			`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1 AND NOT active`, slot)
		var n int
		return err == nil && db.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&n) == nil && n == 0
	}, "slot %q not dropped", slot)

	select {
	case err := <-s.err:
		if err == nil || !strings.Contains(err.Error(), "no longer exists") {
			t.Errorf("Stream returned %v, want the slot no longer exists", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Stream did not return")
	}
}

// TestStreamReconnectsAfterSilenceIntegration checks that Stream takes a
// connection on which nothing arrives any more, as when the network fails
// without closing it, as lost, and reconnects.
func TestStreamReconnectsAfterSilenceIntegration(t *testing.T) {
	dsn := testDB(t)
	defer func(wait time.Duration) { slotReleaseWait = wait }(slotReleaseWait)
	slotReleaseWait = 200 * time.Millisecond
	db, slot, insert := reconnectFixture(t, dsn)

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	p := startProxy(t, u.Host)
	u.Host = p.addr()
	s := startStreamWith(t, Config{DatabaseURL: u.String(), SlotName: slot, StatusInterval: time.Second,
		ReconnectMin: 10 * time.Millisecond, ReconnectMax: 50 * time.Millisecond})
	s.next(t)
	seen := collectItems(s.txs)
	insert("before")
	seen.waitFor(t, slot, "before")

	var pid int
	if err := db.QueryRow(context.Background(),
		`SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	p.freeze()
	insert("frozen")
	s.logs.waitFor(t, "replication connection lost: reconnecting", 15*time.Second)
	// The server has yet to notice that the frozen connection is gone (it
	// would, after wal_sender_timeout), so its process still holds the
	// slot: end it, as the server eventually would.
	if _, err := db.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
	s.logs.waitFor(t, "streaming resumed", 30*time.Second)
	seen.waitFor(t, slot, "frozen")
	if n := seen.count("frozen-" + slot); n != 1 {
		t.Errorf("row committed while the connection was silent arrived %d times, want once", n)
	}
}

// TestStreamStaysConnectedWhenIdleIntegration checks that an idle
// connection, on which the server has nothing to send, is not taken as
// lost: Stream asks the server to reply to its status updates.
func TestStreamStaysConnectedWhenIdleIntegration(t *testing.T) {
	dsn := testDB(t)
	_, slot, _ := reconnectFixture(t, dsn)
	s := startStream(t, dsn, slot)
	s.next(t)
	go func() {
		for range s.txs {
		}
	}()
	// Longer than silenceLimit status intervals, with nothing written.
	deadline := time.After(time.Duration(silenceLimit+2) * time.Second)
	for {
		select {
		case msg := <-s.logs.msgs:
			if strings.Contains(msg, "connection lost") {
				t.Fatalf("an idle connection was taken as lost: %s", msg)
			}
		case <-deadline:
			return
		}
	}
}

// reconnectFixture returns a connection to the test database, a new slot
// name, dropped at the end of the test, and a function that inserts an
// order with an item name ending with the slot name.
func reconnectFixture(t *testing.T, dsn string) (*pgx.Conn, string, func(string)) {
	t.Helper()
	db, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	slot := fmt.Sprintf("pgcurrent_test_%d", time.Now().UnixNano())
	t.Cleanup(func() { dropSlot(t, db, slot) })
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DELETE FROM orders WHERE item LIKE $1`, "%-"+slot); err != nil {
			t.Errorf("cleanup: delete test rows: %v", err)
		}
	})
	insert := func(name string) {
		t.Helper()
		if _, err := db.Exec(t.Context(),
			`INSERT INTO orders (user_id, item, amount) VALUES ('test', $1, 1)`, name+"-"+slot); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	return db, slot, insert
}

// terminateSlotProcess ends the server process streaming from slot, once
// there is one.
func terminateSlotProcess(t *testing.T, db *pgx.Conn, slot string) {
	t.Helper()
	waitUntil(t, 10*time.Second, func() bool {
		var ended bool
		err := db.QueryRow(context.Background(),
			`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active`,
			slot).Scan(&ended)
		return err == nil && ended
	}, "no server process streams from slot %q", slot)
}

// items counts the orders inserted, by item, in the transactions received.
type items struct {
	mu     sync.Mutex
	counts map[string]int
	closed bool
}

// collectItems receives from txs until it is closed, counting items.
func collectItems(txs <-chan *change.Transaction) *items {
	it := &items{counts: map[string]int{}}
	go func() {
		for tx := range txs {
			it.mu.Lock()
			for _, ev := range tx.Events {
				if ev.Op == change.Insert && ev.Table == "orders" {
					if item, ok := ev.New["item"].(string); ok {
						it.counts[item]++
					}
				}
			}
			it.mu.Unlock()
		}
		it.mu.Lock()
		it.closed = true
		it.mu.Unlock()
	}()
	return it
}

func (it *items) count(item string) int {
	it.mu.Lock()
	defer it.mu.Unlock()
	return it.counts[item]
}

// waitFor waits until the item named name, for slot, has arrived.
func (it *items) waitFor(t *testing.T, slot, name string) {
	t.Helper()
	item := name + "-" + slot
	waitUntil(t, 15*time.Second, func() bool {
		it.mu.Lock()
		defer it.mu.Unlock()
		if it.closed {
			t.Fatalf("Stream stopped before %q arrived", name)
		}
		return it.counts[item] > 0
	}, "%q did not arrive within 15s", name)
}

// proxy forwards TCP connections to a server. Once frozen, the
// connections it forwards carry nothing more, but stay open, as when a
// network fails without closing them; it forwards new ones as before.
type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	frozen chan struct{} // closed when the current connections freeze
	conns  []net.Conn
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, target: target, frozen: make(chan struct{})}
	t.Cleanup(func() {
		_ = ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, c := range p.conns {
			_ = c.Close()
		}
	})
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, server)
			frozen := p.frozen
			p.mu.Unlock()
			go pump(server, client, frozen)
			go pump(client, server, frozen)
		}
	}()
	return p
}

func (p *proxy) addr() string { return p.ln.Addr().String() }

// freeze stops the current connections carrying anything.
func (p *proxy) freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	close(p.frozen)
	p.frozen = make(chan struct{})
}

// pump copies from src to dst until either fails, then closes both, as a
// network passes on the end of a connection. Once frozen is closed, it
// holds what it read, reads no more and closes nothing.
func pump(dst, src net.Conn, frozen <-chan struct{}) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		select {
		case <-frozen:
			return
		default:
		}
		if err == nil {
			_, err = dst.Write(buf[:n])
		}
		if err != nil {
			_ = src.Close()
			_ = dst.Close()
			return
		}
	}
}
