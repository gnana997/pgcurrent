// Package sse serves channel changes to browsers as Server-Sent Events.
//
// A client chooses channels with the channels query parameter. Each change
// is one event, named after what happened (insert, update, delete or
// reset), with JSON data and an ID giving its position: the transaction's
// commit LSN and the change's index in it, as in "0/1A2B3C8:2". A
// transaction's events are sent together. Browsers receive them with
// EventSource, which reconnects by itself when a stream ends.
package sse

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/channel"
	"github.com/gnana997/pgcurrent/internal/hub"
)

// clientWriteTimeout bounds each write to a client. A client that stops
// reading without disconnecting would otherwise block its handler forever,
// since a blocked write never returns to notice that the hub dropped the
// client.
const clientWriteTimeout = 10 * time.Second

// Handler returns an http.Handler that streams the changes from h on the
// requested channels to the client, until the client disconnects, the
// client falls too far behind, or h stops. The channels query parameter
// lists channel names separated by commas; without it, the client receives
// every channel in channels. Every heartbeat without an event, it sends a
// comment so idle connections are not closed by proxies.
func Handler(logger *slog.Logger, h *hub.Hub[*channel.Batch], channels *channel.Set, heartbeat time.Duration) http.Handler {
	return handler(logger, h, channels, heartbeat, clientWriteTimeout)
}

// handler is Handler with a configurable write timeout.
func handler(logger *slog.Logger, h *hub.Hub[*channel.Batch], channels *channel.Set, heartbeat, writeTimeout time.Duration) http.Handler {
	// http.HandlerFunc is a function type with a ServeHTTP method; this
	// conversion turns the closure into an http.Handler.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wanted, err := requested(channels, r.URL.Query()["channels"])
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// Subscribe before the response starts: every transaction committed
		// after the client sees the stream open is delivered.
		sub := h.Subscribe()
		defer h.Unsubscribe(sub)

		log := logger.With("remote", r.RemoteAddr)
		log.Debug("client connected", "clients", h.Len(), "channels", len(wanted))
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

		for {
			var err error
			select {
			case batch, ok := <-sub.C():
				if !ok {
					return // dropped for falling behind, or the hub stopped
				}
				changes := forClient(batch, wanted)
				if len(changes) == 0 {
					continue // nothing on this client's channels
				}
				setWriteDeadline(rc, writeTimeout)
				// All of a transaction's events, then one flush below.
				if err = writeEvents(w, batch, changes); err == nil {
					// Any event keeps the connection busy; a ping is only
					// needed after heartbeat without one.
					ticker.Reset(heartbeat)
				}
			case <-ticker.C:
				setWriteDeadline(rc, writeTimeout)
				_, err = io.WriteString(w, ": ping\n\n")
			case <-r.Context().Done():
				return // the client disconnected
			}
			if err == nil {
				err = rc.Flush()
			}
			clearWriteDeadline(rc)
			if errors.Is(err, errEncode) {
				log.Error("cannot send transaction", "err", err) // a bug, not the client
				return
			}
			if err != nil {
				log.Debug("write failed", "err", err) // usually the client went away
				return
			}
		}
	})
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

// requested returns the set of channel names a client asked for in the
// values of its channels query parameter, each a comma-separated list. With
// no names, the client gets every channel.
func requested(channels *channel.Set, values []string) (map[string]bool, error) {
	wanted := make(map[string]bool)
	for _, v := range values {
		for name := range strings.SplitSeq(v, ",") {
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			if _, ok := channels.Lookup(name); !ok {
				return nil, fmt.Errorf("unknown channel %q", name)
			}
			wanted[name] = true
		}
	}
	if len(wanted) == 0 {
		for _, name := range channels.Names() {
			wanted[name] = true
		}
	}
	return wanted, nil
}

// forClient returns the changes in batch on the client's channels.
func forClient(batch *channel.Batch, wanted map[string]bool) []channel.Change {
	var changes []channel.Change
	for _, c := range batch.Changes {
		if wanted[c.Channel] {
			changes = append(changes, c)
		}
	}
	return changes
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

// errEncode marks errors from encoding a change, as opposed to writing it
// to the client.
var errEncode = errors.New("encode change")

// writeEvents writes changes, from batch, as one SSE event each. They are
// encoded first and written at once, so a change that cannot be encoded
// leaves nothing half-written. JSON encoding never produces a raw newline,
// which would end the data line early.
func writeEvents(w io.Writer, batch *channel.Batch, changes []channel.Change) error {
	var buf bytes.Buffer
	for _, c := range changes {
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
