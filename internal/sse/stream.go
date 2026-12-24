package sse

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/hub"
	"github.com/gnana997/pgcurrent/internal/snapshot"
)

// stream is one client's stream: what it has been sent, and what it waits
// for. Its methods report whether the stream can go on.
type stream struct {
	log         *slog.Logger
	hub         *hub.Hub[*channel.Batch, channel.Request]
	channels    *channel.Set
	snapshots   Snapshotter // nil: clients start with the next change
	req         channel.Request
	names       []string // req's channels, sorted
	fingerprint string   // req's in sub's history, in event IDs
	limit       limits
	heartbeat   time.Duration
	w           http.ResponseWriter
	rc          *http.ResponseController
	ticker      *time.Ticker    // for pings, reset by every write
	ctx         context.Context // ends when the client disconnects

	sub *hub.Subscription[*channel.Batch]
	// at is the position of the latest transaction taken from sub: every
	// transaction for the client up to there has been handled, that is,
	// sent, skipped as already in its rows, or held. The hub drops a
	// subscriber only when its channel is full, so one that falls behind
	// has taken a transaction since it subscribed, and catches up from at.
	at uint64

	// While a snapshot is read: its rows, then its outcome, and the
	// transactions held meanwhile, as the client receives them. held
	// counts those that arrived while it was read, which limit.backlog
	// bounds.
	stopSnapshot context.CancelFunc
	rows         <-chan snapshot.Rows
	read         <-chan snapshotResult
	pending      []*channel.Batch
	held         int
	// cut is the snapshot's cut, while transactions may be in its rows.
	cut *snapshot.Cut

	// ids reports whether events carry IDs: whether the client's rows are
	// those of a position in the stream, with every change at or before it
	// and none after. That is not so from the start of a snapshot until the
	// client is past its cut. last is the latest position whose changes the
	// client has all received, as its ID says.
	ids  bool
	last uint64
}

// join subscribes the client: from position from, in history, if
// resuming and the hub kept every transaction since, and otherwise to
// start over. It returns the transactions to pass to replay, or to
// startOver, and whether the client resumes.
func (s *stream) join(history uint64, from position, resuming bool) (missed []*channel.Batch, resumed bool) {
	if resuming {
		sub, missed, covered := s.hub.SubscribeAfter(s.req, history, from.after())
		if covered {
			s.use(sub)
			s.last, s.ids = from.after(), true
			return missed, true
		}
		s.hub.Unsubscribe(sub)
	}
	return s.joinOver(), false
}

// use makes sub the client's subscription.
func (s *stream) use(sub *hub.Subscription[*channel.Batch]) {
	s.sub = sub
	s.fingerprint = s.req.Fingerprint(sub.History())
}

// joinOver subscribes the client to start over. With snapshots, it returns
// every transaction the hub kept: Postgres can stream a transaction before
// snapshots see it, so the snapshot may not contain them.
func (s *stream) joinOver() []*channel.Batch {
	s.at = 0 // no transaction taken yet, in what may be a new history
	if s.snapshots == nil {
		s.use(s.hub.Subscribe(s.req))
		return nil
	}
	// Subscribe before the snapshot is read: every transaction the
	// snapshot misses is then among those kept, or delivered, or held until
	// it has been read. All are wanted, so whether they cover a position
	// does not matter.
	sub, kept, _ := s.hub.SubscribeAfter(s.req, 0, 0)
	s.use(sub)
	return kept
}

// startOver starts the client over, after joinOver: resets, which clear
// its rows and its event ID, then a new snapshot, with kept, the
// transactions joinOver returned, held until it has been read. Without
// snapshots, the client starts with the next change, after resets only if
// it may hold rows.
func (s *stream) startOver(kept []*channel.Batch, holdsRows bool) bool {
	s.last = 0
	if s.snapshots == nil {
		s.ids = true
		return !holdsRows || s.send(func(w io.Writer) error { return writeChannelEvents(w, "reset", s.names, true) })
	}
	// The client may hold rows from an earlier stream, even part of a
	// snapshot; the resets clear its ID, so that it cannot resume from one
	// until it is past this snapshot's cut.
	s.ids = false
	for _, b := range kept {
		if m := s.channels.Match(b, s.req); m != nil {
			s.pending = append(s.pending, m)
		}
	}
	if !s.send(func(w io.Writer) error { return writeChannelEvents(w, "reset", s.names, true) }) {
		return false
	}
	ctx, cancel := context.WithCancel(s.ctx)
	s.stopSnapshot = cancel
	s.rows, s.read = startSnapshot(ctx, s.snapshots, s.req)
	return true
}

// replay passes on the transactions the client missed after from, as the
// hub kept them.
func (s *stream) replay(missed []*channel.Batch, from position) bool {
	for _, b := range missed {
		m := s.channels.Match(b, s.req)
		if m == nil {
			continue // nothing for the client
		}
		if from.partial && b.LSN == from.lsn {
			// Of the transaction the client was in, what it did not get:
			// it receives the transaction as m again, so the numbers match.
			if !s.send(func(w io.Writer) error { return s.write(w, m, from.index) }) {
				return false
			}
			continue
		}
		if !s.handle(m) {
			return false
		}
	}
	return true
}

// catchUp continues the stream of a client the hub dropped for falling
// behind: with the transactions it missed, if the hub kept them all, or
// else by starting over. A client that falls behind that far while its
// snapshot is read cannot keep up, and its stream ends.
func (s *stream) catchUp() bool {
	sub, missed, covered := s.hub.SubscribeAfter(s.req, s.sub.History(), s.at)
	if covered {
		s.use(sub)
		s.log.Debug("client fell behind: catching up", "transactions", len(missed))
		return s.replay(missed, position{})
	}
	s.hub.Unsubscribe(sub)
	if s.read != nil {
		s.log.Warn("client fell behind while its snapshot was read")
		return false
	}
	s.log.Info("client fell behind further than the transactions kept: starting over")
	return s.startOver(s.joinOver(), true)
}

// restart starts the client over in the history that broke its
// subscription off, even while its snapshot is read: the snapshot may be
// of the history before.
func (s *stream) restart() bool {
	s.log.Debug("the stream's history changed: the client starts over")
	if s.read != nil {
		s.stopSnapshot()
		s.rows, s.read, s.pending, s.held = nil, nil, nil, 0
	}
	s.cut = nil
	return s.startOver(s.joinOver(), true)
}

// handle passes on batch, a transaction for the client.
func (s *stream) handle(batch *channel.Batch) bool {
	s.at = batch.Position()
	switch {
	case s.read != nil: // the snapshot is still being read
		if s.held == s.limit.backlog {
			s.log.Warn("client fell behind while its snapshot was read", "transactions", s.held)
			return false
		}
		s.held++
		s.pending = append(s.pending, batch)
		return true
	case s.deliver(batch):
		// All of a transaction's events, then one flush.
		return s.send(func(w io.Writer) error { return s.write(w, batch, -1) })
	default:
		return true // already in the snapshot's rows
	}
}

// deliver reports whether batch is a change the snapshot's rows do not
// contain. Transactions arrive in commit order, so once one is past the
// cut, every later one is.
func (s *stream) deliver(batch *channel.Batch) bool {
	if s.cut == nil {
		return true
	}
	if batch.LSN >= s.cut.LSN {
		s.cut, s.ids = nil, true
		return true
	}
	return !s.cut.Contains(batch.XID, batch.LSN)
}

// snapshotRead sends what follows the snapshot's rows, once res, its
// outcome, is known: the transactions held meanwhile that they do not
// contain.
func (s *stream) snapshotRead(res snapshotResult) bool {
	s.rows, s.read = nil, nil
	s.stopSnapshot()
	if res.err != nil {
		var tooMany *snapshot.TooManyRowsError
		switch {
		case errors.As(res.err, &tooMany):
			// Reconnecting will not help: the client needs fewer rows, or
			// the limit raised. It has been sent none.
			s.log.Warn("client refused: too many rows", "channel", tooMany.Channel, "limit", tooMany.Limit)
			s.send(func(w io.Writer) error { return writeTooManyRows(w, tooMany) })
		case s.ctx.Err() == nil:
			s.log.Warn("cannot read snapshot", "err", res.err)
		}
		return false
	}
	s.cut = &res.cut
	held := s.pending
	s.pending, s.held = nil, 0
	s.log.Debug("snapshot read", "snapshot", s.cut.Snapshot.String(), "lsn", s.cut.LSN.String(), "held", len(held))
	return s.send(func(w io.Writer) error {
		if err := writeChannelEvents(w, "snapshot-end", s.names, false); err != nil {
			return err
		}
		for _, batch := range held {
			if s.deliver(batch) {
				if err := s.write(w, batch, -1); err != nil {
					return err
				}
			}
		}
		return nil
	}) && s.progress()
}

// progress gives the client the ID of the hub's position, once its rows
// are those of it, so that it can resume from there even if it receives no
// change for a while.
func (s *stream) progress() bool {
	if s.read != nil {
		return true
	}
	// Not while transactions wait: the client would not have them.
	pos, ok := s.hub.Position(s.sub)
	if !ok {
		return true
	}
	if s.cut != nil && pos+1 >= uint64(s.cut.LSN) {
		s.cut, s.ids = nil, true // every transaction before the cut is done
	}
	if !s.ids || pos <= s.last {
		return true
	}
	s.last = pos
	return s.send(func(w io.Writer) error { return writeID(w, change.LSN(pos), s.fingerprint) })
}

// write writes batch's changes after number index (-1 for all), with IDs
// if the client can resume from them.
func (s *stream) write(w io.Writer, batch *channel.Batch, index int) error {
	if !s.ids {
		return writeEvents(w, batch, index, "")
	}
	s.last = max(s.last, batch.Position())
	return writeEvents(w, batch, index, s.fingerprint)
}

// send writes with write and flushes.
func (s *stream) send(write func(io.Writer) error) bool {
	setWriteDeadline(s.rc, s.limit.writeTimeout)
	err := write(s.w)
	if err == nil {
		err = s.rc.Flush()
	}
	clearWriteDeadline(s.rc)
	if errors.Is(err, errEncode) {
		s.log.Error("cannot send event", "err", err) // a bug, not the client
		return false
	}
	if err != nil {
		s.log.Debug("write failed", "err", err) // usually the client went away
		return false
	}
	// Any write keeps the connection busy; a ping is only needed after
	// heartbeat without one.
	s.ticker.Reset(s.heartbeat)
	return true
}

// run streams until the client disconnects or cannot keep up, the hub
// stops, or expired fires.
func (s *stream) run(expired <-chan time.Time) {
	for {
		var ok bool
		select {
		case rs := <-s.rows:
			ok = s.send(func(w io.Writer) error { return writeSnapshot(w, rs) })
		case res := <-s.read:
			ok = s.snapshotRead(res)
		case batch, open := <-s.sub.C():
			switch {
			case open:
				ok = s.handle(batch)
			case s.sub.Dropped():
				ok = s.catchUp()
			case s.sub.Broken():
				ok = s.restart()
			default:
				// The hub stopped. The client may resume from its last
				// position, from this server's successor.
				s.progress()
				return
			}
		case <-s.ticker.C:
			ok = s.progress() && s.send(func(w io.Writer) error {
				_, err := io.WriteString(w, ": ping\n\n")
				return err
			})
		case <-s.ctx.Done():
			return // the client disconnected
		case <-expired:
			s.log.Debug("client's token expired")
			return
		}
		if !ok {
			return
		}
	}
}
