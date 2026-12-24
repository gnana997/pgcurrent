// Package sse serves channel changes to browsers as Server-Sent Events.
//
// A client chooses channels, and values for their filters, with query
// parameters. It first receives a reset event for each channel, then the
// rows it may see, as snapshot events, then a snapshot-end event for each
// channel, then every later change. Each change is one event, named after
// what happened (insert, update, delete or reset), with JSON data. A
// transaction's events are sent together. Browsers receive them with
// EventSource, which reconnects by itself when a stream ends.
//
// Event IDs give the client's position in the stream (see position). A
// client that reconnects with one resumes from there, if the hub has kept
// every transaction since; otherwise it starts over.
package sse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/hub"
	"github.com/gnana997/pgcurrent/internal/snapshot"
)

// clientWriteTimeout bounds each write to a client. A client that stops
// reading without disconnecting would otherwise block its handler forever,
// since a blocked write never returns to notice that the hub dropped the
// client.
const clientWriteTimeout = 10 * time.Second

// snapshotBacklog is how many transactions a client may receive while its
// snapshot is read, which are sent once it has been. A client that receives
// more is disconnected, as is one that falls behind live changes.
const snapshotBacklog = 4096

// A Snapshotter reads the rows each of req's channels holds for a client,
// all as of one snapshot, and returns the snapshot's cut. It passes the rows
// to emit in chunks, and stops if emit returns an error.
type Snapshotter func(ctx context.Context, req channel.Request, emit func(snapshot.Rows) error) (snapshot.Cut, error)

// An Authenticator returns the verified claims of the client making r, and
// when they expire, or an error if it cannot verify them. The zero time
// means the claims do not expire.
type Authenticator func(r *http.Request) (claims channel.Claims, expires time.Time, err error)

// Handler returns an http.Handler that streams the changes from h to the
// client, until the client disconnects, the client falls too far behind,
// h stops, or the client's claims expire. The client chooses channels with
// query parameters (see channel.Set.Request), within what the claims
// authenticate returns allow; with a nil authenticate, every client has no
// claims. Every heartbeat without an event, it sends a comment so idle
// connections are not closed by proxies.
//
// A client that reconnects with the ID of an event it received resumes
// from there, if h kept every transaction since. Otherwise, the stream
// starts with a reset event for each channel and the rows snapshots reads,
// then sends exactly the changes those rows do not already contain. The
// resets are for a client that reconnects: the rows replace whatever it
// holds, however much of an earlier stream it received, and clear its
// event ID, which it receives again once its rows are those of a position
// in the stream. With a nil snapshots, the stream starts with the next
// change, after resets only for a client that reconnects with an ID.
func Handler(logger *slog.Logger, h *hub.Hub[*channel.Batch, channel.Request], channels *channel.Set,
	authenticate Authenticator, snapshots Snapshotter, heartbeat time.Duration) http.Handler {
	return handler(logger, h, channels, authenticate, snapshots, heartbeat,
		limits{writeTimeout: clientWriteTimeout, backlog: snapshotBacklog})
}

// limits bounds what a client may cost.
type limits struct {
	writeTimeout time.Duration // see clientWriteTimeout
	backlog      int           // see snapshotBacklog
}

// handler is Handler with configurable limits.
func handler(logger *slog.Logger, h *hub.Hub[*channel.Batch, channel.Request], channels *channel.Set,
	authenticate Authenticator, snapshots Snapshotter, heartbeat time.Duration, limit limits) http.Handler {
	// http.HandlerFunc is a function type with a ServeHTTP method; this
	// conversion turns the closure into an http.Handler.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log := logger.With("remote", r.RemoteAddr)

		var claims channel.Claims
		var expires time.Time
		if authenticate != nil {
			var err error
			if claims, expires, err = authenticate(r); err != nil {
				log.Debug("client not authenticated", "err", err)
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "not authenticated", http.StatusUnauthorized)
				return
			}
		}
		req, err := channels.Request(claims, r.URL.Query())
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, channel.ErrNotAllowed) {
				status = http.StatusForbidden
			}
			http.Error(w, err.Error(), status)
			return
		}

		header := w.Header()
		header.Set("Content-Type", "text/event-stream")
		header.Set("Cache-Control", "no-cache")
		header.Set("X-Accel-Buffering", "no") // stop nginx from buffering the stream
		// A GET route also serves HEAD, whose response has no body: the
		// headers are the whole answer.
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}

		ctx, cancel := context.WithCancel(r.Context())
		defer cancel() // stops the snapshot, if it is still being read
		// rc reaches features of the underlying connection that the
		// ResponseWriter interface does not expose, such as flushing.
		rc := http.NewResponseController(w)
		s := &stream{
			log: log, hub: h, channels: channels, snapshots: snapshots,
			req: req, names: slices.Sorted(maps.Keys(req)),
			limit: limit, heartbeat: heartbeat, w: w, rc: rc, ctx: ctx,
		}

		// Until the hub has a position, as when the server has just
		// started, it cannot tell what a reconnecting client missed, and a
		// snapshot read now could miss transactions committed before the
		// hub's first.
		select {
		case <-h.Ready():
		case <-ctx.Done():
			return
		}

		// A client that reconnects sends the ID of the last event it
		// received. If the hub still has every transaction since, the
		// client resumes from there; otherwise it starts over. It is
		// subscribed before its headers are sent, so it receives every
		// transaction from the moment it sees the stream open.
		// Its ID is of the history it was in: one from another history,
		// as before a failover, does not match.
		lastID := r.Header.Get("Last-Event-ID")
		history := h.History()
		from, resuming := parseEventID(lastID, req.Fingerprint(history))
		missed, resumed := s.join(history, from, resuming)
		defer func() { h.Unsubscribe(s.sub) }() // s.sub changes when the client falls behind

		log.Debug("client connected", "clients", h.Len(), "channels", len(req), "resumed", resumed)
		defer log.Debug("client disconnected")

		w.WriteHeader(http.StatusOK)
		// Send the headers now: the client's EventSource reports the stream
		// open without waiting for the first transaction. Within the write
		// timeout, as every write: a client that takes nothing would
		// otherwise hold the handler for good.
		setWriteDeadline(rc, limit.writeTimeout)
		err = rc.Flush()
		clearWriteDeadline(rc)
		switch {
		case errors.Is(err, http.ErrNotSupported):
			log.Warn("response cannot be streamed", "err", err)
			return
		case err != nil:
			log.Debug("write failed", "err", err) // usually the client went away
			return
		}

		s.ticker = time.NewTicker(heartbeat)
		defer s.ticker.Stop()

		// The stream ends when the claims expire: the client must reconnect,
		// with a fresh token, to keep receiving changes. A nil channel
		// never receives, so without an expiry this never fires.
		var expired <-chan time.Time
		if !expires.IsZero() {
			timer := time.NewTimer(time.Until(expires))
			defer timer.Stop()
			expired = timer.C
		}

		var ok bool
		if resumed {
			ok = s.replay(missed, from)
		} else {
			ok = s.startOver(missed, lastID != "")
		}
		// A client that resumed, or starts with the next change, can
		// resume from the hub's position at once.
		if ok && s.progress() {
			s.run(expired)
		}
	})
}

// snapshotResult is the outcome of reading a snapshot.
type snapshotResult struct {
	cut snapshot.Cut
	err error
}

// startSnapshot reads req's snapshot with snapshots in a new goroutine. It
// returns the rows, in the order read, and then, once every row has been
// received, the outcome. Canceling ctx stops the read.
func startSnapshot(ctx context.Context, snapshots Snapshotter, req channel.Request) (<-chan snapshot.Rows, <-chan snapshotResult) {
	// Unbuffered, so the outcome cannot overtake the last rows.
	rows := make(chan snapshot.Rows)
	read := make(chan snapshotResult, 1) // never blocks, so the goroutine always ends
	go func() {
		cut, err := snapshots(ctx, req, func(rs snapshot.Rows) error {
			select {
			case rows <- rs:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		read <- snapshotResult{cut, err}
	}()
	return rows, read
}

// setWriteDeadline limits how long the next write and flush may block.
// Writers that cannot set deadlines stream without one.
func setWriteDeadline(rc *http.ResponseController, timeout time.Duration) {
	_ = rc.SetWriteDeadline(time.Now().Add(timeout))
}

// clearWriteDeadline removes the deadline once a write is done. A deadline
// left in place would end the stream while it waits for the next event: on
// HTTP/2 it is a timer that resets the stream when it fires, even between
// writes, and on HTTP/1.1 it fails the final write that ends the response.
func clearWriteDeadline(rc *http.ResponseController) {
	_ = rc.SetWriteDeadline(time.Time{})
}

// eventNames maps each operation to its event name. A truncate removes
// every row, so the client is told to discard the channel's rows: reset.
var eventNames = map[change.Op]string{
	change.Insert:   "insert",
	change.Update:   "update",
	change.Delete:   "delete",
	change.Truncate: "reset",
}

// eventData is the data of one event.
type eventData struct {
	Channel    string         `json:"channel"`
	PK         map[string]any `json:"pk,omitempty"`
	OldPK      map[string]any `json:"old_pk,omitempty"`
	Row        map[string]any `json:"row,omitempty"`
	Unchanged  []string       `json:"unchanged,omitempty"`
	CommitTime time.Time      `json:"commit_time"`
}

// errEncode marks errors from encoding an event, as opposed to writing it
// to the client.
var errEncode = errors.New("encode change")

// writeEvents writes batch's changes after number index (-1 for all) as
// one SSE event each, with IDs for fingerprint, or none if it is empty.
// batch is as the client receives it: a change's number is its place in
// it, so that no two of the client's events share an ID, not even those
// for one row on two channels. They are
// encoded first and written at once, so a change that cannot be encoded
// leaves nothing half-written. JSON encoding never produces a raw newline,
// which would end the data line early.
func writeEvents(w io.Writer, batch *channel.Batch, index int, fingerprint string) error {
	var buf bytes.Buffer
	for i, c := range batch.Changes {
		if i <= index {
			continue
		}
		name, ok := eventNames[c.Op]
		if !ok {
			return fmt.Errorf("%w: unknown operation %q", errEncode, c.Op)
		}
		data, err := json.Marshal(eventData{
			Channel:    c.Channel,
			PK:         c.PK,
			OldPK:      c.OldPK,
			Row:        c.Row,
			Unchanged:  c.Unchanged,
			CommitTime: batch.CommitTime,
		})
		if err != nil {
			return fmt.Errorf("%w: %w", errEncode, err)
		}
		if fingerprint != "" {
			fmt.Fprintf(&buf, "id: %s\n", position{lsn: batch.LSN, index: i, partial: true}.id(fingerprint))
		}
		fmt.Fprintf(&buf, "event: %s\ndata: %s\n\n", name, data)
	}
	_, err := w.Write(buf.Bytes())
	return err
}

// snapshotData is the data of a snapshot event.
type snapshotData struct {
	Channel string         `json:"channel"`
	Rows    []snapshot.Row `json:"rows"`
}

// writeSnapshot writes rows as one snapshot event.
func writeSnapshot(w io.Writer, rows snapshot.Rows) error {
	data, err := json.Marshal(snapshotData{Channel: rows.Channel, Rows: rows.Rows})
	if err != nil {
		return fmt.Errorf("%w: %w", errEncode, err)
	}
	_, err = fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", data)
	return err
}

// channelData is the data of an event about a whole channel.
type channelData struct {
	Channel string `json:"channel"`
}

// writeChannelEvents writes an event named name for each of channels. If
// clearID is set, the events clear the client's last event ID: it then
// reconnects without one.
func writeChannelEvents(w io.Writer, name string, channels []string, clearID bool) error {
	var buf bytes.Buffer
	for _, c := range channels {
		data, err := json.Marshal(channelData{Channel: c})
		if err != nil {
			return fmt.Errorf("%w: %w", errEncode, err)
		}
		if clearID {
			buf.WriteString("id:\n")
		}
		fmt.Fprintf(&buf, "event: %s\ndata: %s\n\n", name, data)
	}
	_, err := w.Write(buf.Bytes())
	return err
}

// writeTooManyRows writes the event that tells a client its stream ends,
// as a channel has more rows for it than a snapshot reads.
func writeTooManyRows(w io.Writer, e *snapshot.TooManyRowsError) error {
	data, err := json.Marshal(struct {
		Channel string `json:"channel"`
		Limit   int    `json:"limit"`
	}{e.Channel, e.Limit})
	if err != nil {
		return fmt.Errorf("%w: %w", errEncode, err)
	}
	_, err = fmt.Fprintf(w, "event: too-many-rows\ndata: %s\n\n", data)
	return err
}

// writeID writes an event with only an ID, of position lsn: EventSource
// takes the ID as the client's last, without dispatching an event.
func writeID(w io.Writer, lsn change.LSN, fingerprint string) error {
	_, err := fmt.Fprintf(w, "id: %s\n\n", position{lsn: lsn}.id(fingerprint))
	return err
}
