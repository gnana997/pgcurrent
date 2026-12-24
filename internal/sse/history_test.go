package sse

import (
	"slices"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
)

// inEpoch returns tx, of epoch.
func inEpoch(tx *change.Transaction, epoch uint64) *change.Transaction {
	tx.Epoch = epoch
	return tx
}

// newHistory sends the hub a progress mark at lsn of epoch, which begins
// a new history.
func (f *fixture) newHistory(t *testing.T, lsn change.LSN, epoch uint64) {
	t.Helper()
	f.feed(t, &channel.Batch{LSN: lsn, Epoch: epoch})
}

// TestHandlerStartsOverInNewHistory checks that when the history changes,
// as after a failover, a client starts over in the new one, in the same
// stream: with resets and a new snapshot, and IDs that are the new
// history's. Its positions may even be behind the old one's.
func TestHandlerStartsOverInNewHistory(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll, orderRows)
	close(snap.release)
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 100})
	f.mark(t, 0x10)
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	if got, want := s.events(t, 3), []string{"- snapshot orders/<nil>", "- snapshot-end orders/<nil>", "0/10"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	f.send(t, insertID(0x500, "orders", "1"))
	before := s.nextEvent(t)
	if got, want := before.summary(), "0/500:0 insert orders/1"; got != want {
		t.Fatalf("event %q, want %q", got, want)
	}

	// Behind the old history, as a replica that had not caught up when it
	// was promoted.
	f.newHistory(t, 0x100, 1)
	s.resets(t, "orders")
	if got, want := s.events(t, 3), []string{"- snapshot orders/<nil>", "- snapshot-end orders/<nil>", "0/100"}; !slices.Equal(got, want) {
		t.Fatalf("events after the history changed %q, want %q", got, want)
	}
	f.send(t, inEpoch(insertID(0x200, "orders", "2"), 1))
	after := s.nextEvent(t)
	if got, want := after.summary(), "0/200:0 insert orders/2"; got != want {
		t.Fatalf("event %q, want %q", got, want)
	}
	if after.fingerprint == before.fingerprint {
		t.Errorf("IDs of both histories end with %q: one from the old history could resume in the new", after.fingerprint)
	}
	if n := len(snap.reqs); n != 2 {
		t.Errorf("read %d snapshots, want 2", n)
	}
}

// TestHandlerResumesOnlyInItsHistory checks that an ID resumes only in the
// history it is from, even at a position the new history has kept.
func TestHandlerResumesOnlyInItsHistory(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100})
	f.mark(t, 0x10)
	f.send(t, insertID(0x100, "orders", "1"))
	old := fingerprintOf(t, f, "orders")
	f.newHistory(t, 0x10, 1)
	f.send(t, inEpoch(insertID(0x100, "orders", "2"), 1))
	f.newHistory(t, 0x200, 1) // a mark, in the same history

	s := f.openFrom(t, "orders", "0/10."+old)
	s.resets(t, "orders")
	if got, want := s.events(t, 1), []string{"0/200"}; !slices.Equal(got, want) {
		t.Errorf("events after the resets %q, want only the position: the client starts over", got)
	}
	s.cancel()

	req, err := f.channels.Request(nil, map[string][]string{"channels": {"orders"}})
	if err != nil {
		t.Fatal(err)
	}
	s = f.openFrom(t, "orders", "0/10."+req.Fingerprint(1))
	if got, want := s.events(t, 2), []string{"0/100:0 insert orders/2", "0/200"}; !slices.Equal(got, want) {
		t.Errorf("events %q, want %q: the client resumes in its history", got, want)
	}
}

// TestHandlerNewHistoryDuringSnapshot checks that a client whose snapshot
// is read when the history changes reads it again, in the new history:
// the first may be of the old one.
func TestHandlerNewHistoryDuringSnapshot(t *testing.T) {
	t.Parallel()

	snap := newFakeSnapshot(seesAll, orderRows) // released by the test
	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, snapshots: snap.read, retain: 100})
	f.mark(t, 0x10)
	s := f.openChannels(t, "orders")
	s.resets(t, "orders")
	if got := s.nextEvent(t).summary(); got != "- snapshot orders/<nil>" {
		t.Fatalf("event %q, want the snapshot's rows", got)
	}

	f.newHistory(t, 0x100, 1)
	select {
	case <-snap.canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("the first snapshot was not stopped")
	}
	s.resets(t, "orders")
	close(snap.release)
	if got, want := s.events(t, 3), []string{"- snapshot orders/<nil>", "- snapshot-end orders/<nil>", "0/100"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	if n := len(snap.reqs); n != 2 {
		t.Errorf("read %d snapshots, want 2", n)
	}
}

// TestHandlerNewHistoryWithoutSnapshots checks that without snapshots, a
// client is told to discard its rows when the history changes, and goes
// on with the new history's changes.
func TestHandlerNewHistoryWithoutSnapshots(t *testing.T) {
	t.Parallel()

	f := newFixtureWith(t, fixtureConfig{heartbeat: time.Minute, retain: 100})
	f.mark(t, 0x10)
	s := f.openChannels(t, "orders")
	if got, want := s.events(t, 1), []string{"0/10"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
	f.newHistory(t, 0x100, 1)
	s.resets(t, "orders")
	f.send(t, inEpoch(insertID(0x200, "orders", "2"), 1))
	if got, want := s.events(t, 1), []string{"0/200:0 insert orders/2"}; !slices.Equal(got, want) {
		t.Fatalf("events %q, want %q", got, want)
	}
}
