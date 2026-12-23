package sse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/snapshot"
)

// gatedWriter is a ResponseWriter whose writes block while its gate is
// shut, as a client that stops reading makes them block. What is written
// arrives on lines, one line at a time.
type gatedWriter struct {
	header  http.Header
	mu      sync.Mutex
	opened  *sync.Cond
	shut    bool
	partial string // the start of a line not yet ended
	lines   chan string
}

func newGatedWriter() *gatedWriter {
	g := &gatedWriter{header: http.Header{}, lines: make(chan string, 10000)}
	g.opened = sync.NewCond(&g.mu)
	return g
}

func (g *gatedWriter) Header() http.Header { return g.header }
func (g *gatedWriter) WriteHeader(int)     {}
func (g *gatedWriter) Flush()              {}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.shut {
		g.opened.Wait()
	}
	parts := strings.Split(g.partial+string(p), "\n")
	g.partial = parts[len(parts)-1]
	for _, line := range parts[:len(parts)-1] {
		g.lines <- line
	}
	return len(p), nil
}

// gate shuts or opens the gate.
func (g *gatedWriter) gate(shut bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.shut = shut
	g.opened.Broadcast()
}

// serveGated calls the handler for channels, writing to a gatedWriter
// whose gate starts shut if shut is set. The client is subscribed when it
// returns.
func (f *fixture) serveGated(t *testing.T, channels string, shut bool) (*gatedWriter, *clientStream) {
	t.Helper()
	g := newGatedWriter()
	g.shut = shut
	ctx, cancel := context.WithCancel(t.Context())
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/events?channels="+channels, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.events.ServeHTTP(g, r)
		close(g.lines) // the response has ended
	}()
	t.Cleanup(func() {
		cancel()
		g.gate(false)
		<-done
	})
	// The handler subscribes before it writes anything.
	for deadline := time.Now().Add(2 * time.Second); f.hub.Len() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("handler did not subscribe within 2s")
		}
	}
	return g, &clientStream{lines: g.lines, cancel: cancel}
}

// fallBehind has the client blocked in writing the transaction at 0/100
// while the hub sends it txs: the hub's buffer holds 8, so the ninth drops
// it. It then lets the client go on.
func (f *fixture) fallBehind(t *testing.T, g *gatedWriter, txs ...*change.Transaction) {
	t.Helper()
	g.gate(true)
	f.send(t, insertID(0x100, "orders", "1"))
	for _, tx := range txs {
		f.send(t, tx)
	}
	f.mark(t, txs[len(txs)-1].LSN+1) // once the hub takes it, it has sent the rest
	if f.hub.Len() != 0 {
		t.Fatal("the hub did not drop the client")
	}
	g.gate(false)
}

// TestHandlerCatchesUp checks that a client the hub dropped for falling
// behind gets the transactions it missed in the same stream, without a
// gap or a repeat.
func TestHandlerCatchesUp(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100})
	f.mark(t, 0x10)
	g, s := f.serveGated(t, "orders", false)
	if got, want := s.events(t, 1), []string{"0/10"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}

	var txs []*change.Transaction
	var want []string
	for i := range 12 {
		lsn := change.LSN(0x200 + 0x100*i)
		txs = append(txs, insertID(lsn, "orders", lsn.String()))
		want = append(want, lsn.String()+":0 insert orders/"+lsn.String())
	}
	f.fallBehind(t, g, txs...)
	f.send(t, insertID(0x2000, "orders", "live"))
	want = append([]string{"0/100:0 insert orders/1"}, want...)
	want = append(want, "0/2000:0 insert orders/live")
	if got := s.events(t, len(want)); !slices.Equal(got, want) {
		t.Fatalf("events\n%q\nwant\n%q", got, want)
	}
	if n := f.hub.Len(); n != 1 {
		t.Errorf("%d subscribers, want the client again", n)
	}
}

// TestHandlerCatchUpStartsOver checks that a client that fell behind
// further than the transactions the hub kept starts over in the same
// stream: resets, a snapshot, then the changes it does not contain.
func TestHandlerCatchUpStartsOver(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll, orderRows)
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 2})
	f.mark(t, 0x10)
	g, s := f.serveGated(t, "orders", false)
	s.resets(t, "orders")
	if got, want := s.events(t, 3), []string{"- snapshot orders/<nil>", "- snapshot-end orders/<nil>", "0/10"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}

	// The next snapshot ends at 0/1000, and sees every transaction but 2.
	snap.cut = snapshot.Cut{Snapshot: snapshot.Snapshot{Xmin: 1, Xmax: 1000, Xip: []uint64{2}}, LSN: 0x1000}

	// The hub keeps only the last 2 of the 12 the client misses; the
	// snapshot does not see the last.
	var txs []*change.Transaction
	for i := range 12 {
		lsn := change.LSN(0x200 + 0x100*i)
		txs = append(txs, insertID(lsn, "orders", lsn.String()))
	}
	txs[11].XID = 2
	f.fallBehind(t, g, txs...)
	f.send(t, insertID(0x2000, "orders", "live"))

	// The transaction it was writing and the 8 on its channel, then it
	// starts over. The snapshot contains the transactions kept: they are not
	// sent again.
	sent := []string{"0/100:0 insert orders/1"}
	for _, tx := range txs[:8] {
		sent = append(sent, tx.LSN.String()+":0 insert orders/"+tx.LSN.String())
	}
	if got := s.events(t, len(sent)); !slices.Equal(got, sent) {
		t.Fatalf("events\n%q\nwant\n%q", got, sent)
	}
	s.resets(t, "orders")
	// The kept transaction the snapshot does not see comes after it,
	// without an ID: the client is not yet past the cut.
	want := []string{"- snapshot orders/<nil>", "- snapshot-end orders/<nil>", "- insert orders/0/D00", "0/2000:0 insert orders/live"}
	if got := s.events(t, len(want)); !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	if n := len(snap.reqs); n != 2 {
		t.Errorf("read %d snapshots, want 2", n)
	}
}

// TestHandlerFallsBehindDuringSnapshot checks that a client that falls
// behind further than the transactions kept while its snapshot is read
// cannot keep up: its stream ends.
func TestHandlerFallsBehindDuringSnapshot(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll, orderRows) // released by the test
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 2})
	f.mark(t, 0x10)
	// Blocked in writing the resets that start its snapshot, the client
	// is dropped.
	g, s := f.serveGated(t, "orders", true)
	for i := range 12 {
		lsn := change.LSN(0x200 + 0x100*i)
		f.send(t, insertID(lsn, "orders", lsn.String()))
	}
	f.mark(t, 0x2000)
	if f.hub.Len() != 0 {
		t.Fatal("the hub did not drop the client")
	}
	g.gate(false)
	s.resets(t, "orders")
	s.wantEnd(t)
	close(snap.release)
}
