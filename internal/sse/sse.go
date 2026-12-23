// Package sse serves channel changes to browsers as Server-Sent Events.
//
// A client chooses channels, and values for their filters, with query
// parameters. It first receives a reset event for each channel, then the
// rows it may see, as snapshot events, then a snapshot-end event for each
// channel, then every later change. Each
// change is one event, named after what happened (insert, update, delete or
// reset), with JSON data and an ID giving its position: the transaction's
// commit LSN and the change's index in it, as in "0/1A2B3C8:2". A
// transaction's events are sent together. Browsers receive them with
// EventSource, which reconnects by itself when a stream ends.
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
// The stream starts with a reset event for each channel and the rows
// snapshots reads, then sends exactly the changes those rows do not already
// contain. The resets are for a client that reconnects: the rows replace
// whatever it holds, however much of an earlier stream it received, and
// snapshot events carry no ID to tell. With a nil snapshots, the stream
// starts with the next change, after resets only for a client that
// reconnects with the ID of an event it received.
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

		// Subscribe before the snapshot is read: every transaction the
		// snapshot misses is then delivered, or held until it has been read.
		sub := h.Subscribe(req)
		defer h.Unsubscribe(sub)

		log.Debug("client connected", "clients", h.Len(), "channels", len(req))
		defer log.Debug("client disconnected")

		// rc reaches features of the underlying connection that the
		// ResponseWriter interface does not expose, such as flushing.
		rc := http.NewResponseController(w)

		header := w.Header()
		header.Set("Content-Type", "text/event-stream")
		header.Set("Cache-Control", "no-cache")
		header.Set("X-Accel-Buffering", "no") // stop nginx from buffering the stream
		w.WriteHeader(http.StatusOK)
		// Send the headers now: the client's EventSource reports the stream
		// open without waiting for the first transaction.
		if err := rc.Flush(); err != nil {
			log.Warn("response cannot be streamed", "err", err)
			return
		}
		// A GET route also serves HEAD, whose response has no body: the
		// headers are the whole answer.
		if r.Method == http.MethodHead {
			return
		}

		ticker := time.NewTicker(heartbeat)
		defer ticker.Stop()

		// The stream ends when the claims expire: the client must reconnect,
		// with a fresh token, to keep receiving changes. A nil channel
		// never receives, so without an expiry this never fires.
		var expired <-chan time.Time
		if !expires.IsZero() {
			timer := time.NewTimer(time.Until(expires))
			defer timer.Stop()
			expired = timer.C
		}

		// send writes with write and flushes, and reports whether the stream
		// can go on.
		send := func(write func(io.Writer) error) bool {
			setWriteDeadline(rc, limit.writeTimeout)
			err := write(w)
			if err == nil {
				err = rc.Flush()
			}
			clearWriteDeadline(rc)
			if errors.Is(err, errEncode) {
				log.Error("cannot send event", "err", err) // a bug, not the client
				return false
			}
			if err != nil {
				log.Debug("write failed", "err", err) // usually the client went away
				return false
			}
			// Any write keeps the connection busy; a ping is only needed
			// after heartbeat without one.
			ticker.Reset(heartbeat)
			return true
		}

		names := slices.Sorted(maps.Keys(req))
		if (snapshots != nil || r.Header.Get("Last-Event-ID") != "") &&
			!send(func(w io.Writer) error { return writeChannelEvents(w, "reset", names) }) {
			return
		}

		ctx, cancel := context.WithCancel(r.Context())
		defer cancel() // stops the snapshot, if it is still being read

		var (
			rows    <-chan snapshot.Rows  // the snapshot's rows, while it is read
			read    <-chan snapshotResult // its cut, once it has been read
			pending []*channel.Batch      // the transactions received meanwhile
			cut     *snapshot.Cut         // while transactions may be in it
		)
		if snapshots != nil {
			rows, read = startSnapshot(ctx, snapshots, req)
		}
		// deliver reports whether batch is a change the snapshot's rows do
		// not contain. Transactions arrive in commit order, so once one is
		// past the cut, every later one is.
		deliver := func(batch *channel.Batch) bool {
			if cut == nil {
				return true
			}
			if batch.LSN >= cut.LSN {
				cut = nil
				return true
			}
			return !cut.Contains(batch.XID, batch.LSN)
		}

		for {
			var ok bool
			select {
			case rs := <-rows:
				ok = send(func(w io.Writer) error { return writeSnapshot(w, rs) })

			case res := <-read:
				rows, read = nil, nil
				if res.err != nil {
					if ctx.Err() == nil {
						log.Warn("cannot read snapshot", "err", res.err)
					}
					return
				}
				cut = &res.cut
				held := pending
				log.Debug("snapshot read", "snapshot", cut.Snapshot.String(), "lsn", cut.LSN.String(), "held", len(held))
				pending = nil
				ok = send(func(w io.Writer) error {
					if err := writeChannelEvents(w, "snapshot-end", names); err != nil {
						return err
					}
					for _, batch := range held {
						if deliver(batch) {
							if err := writeEvents(w, batch); err != nil {
								return err
							}
						}
					}
					return nil
				})

			case batch, open := <-sub.C():
				if !open {
					return // dropped for falling behind, or the hub stopped
				}
				switch {
				case read != nil: // the snapshot is still being read
					if len(pending) == limit.backlog {
						log.Warn("client fell behind while its snapshot was read", "transactions", len(pending))
						return
					}
					pending = append(pending, batch)
					ok = true
				case deliver(batch):
					// All of a transaction's events, then one flush.
					ok = send(func(w io.Writer) error { return writeEvents(w, batch) })
				default:
					ok = true // already in the snapshot's rows
				}

			case <-ticker.C:
				ok = send(func(w io.Writer) error {
					_, err := io.WriteString(w, ": ping\n\n")
					return err
				})
			case <-ctx.Done():
				return // the client disconnected
			case <-expired:
				log.Debug("client's token expired")
				return
			}
			if !ok {
				return
			}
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

// writeEvents writes batch's changes as one SSE event each. They are
// encoded first and written at once, so a change that cannot be encoded
// leaves nothing half-written. JSON encoding never produces a raw newline,
// which would end the data line early.
func writeEvents(w io.Writer, batch *channel.Batch) error {
	var buf bytes.Buffer
	for _, c := range batch.Changes {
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
		fmt.Fprintf(&buf, "id: %s:%d\nevent: %s\ndata: %s\n\n", batch.LSN, c.Index, name, data)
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

// writeChannelEvents writes an event named name for each of channels.
func writeChannelEvents(w io.Writer, name string, channels []string) error {
	var buf bytes.Buffer
	for _, c := range channels {
		data, err := json.Marshal(channelData{Channel: c})
		if err != nil {
			return fmt.Errorf("%w: %w", errEncode, err)
		}
		fmt.Fprintf(&buf, "event: %s\ndata: %s\n\n", name, data)
	}
	_, err := w.Write(buf.Bytes())
	return err
}
