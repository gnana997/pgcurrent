// Package sse serves transactions to browsers as Server-Sent Events.
//
// Each transaction is sent as one event: its commit LSN as the event ID and
// its JSON encoding as the data. Browsers receive them with EventSource,
// which reconnects by itself when a stream ends.
package sse

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/hub"
)

// writeTimeout bounds each write to a client. A client that stops reading
// without disconnecting would otherwise block its handler forever, since a
// blocked write never returns to notice that the hub dropped the client.
const writeTimeout = 10 * time.Second

// Handler returns an http.Handler that streams every transaction from h to
// the client as one event, until the client disconnects, the client falls
// too far behind, or h stops. Every heartbeat without a transaction, it
// sends a comment so idle connections are not closed by proxies.
func Handler(logger *slog.Logger, h *hub.Hub, heartbeat time.Duration) http.Handler {
	// http.HandlerFunc is a function type with a ServeHTTP method; this
	// conversion turns the closure into an http.Handler.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Subscribe before the response starts: every transaction committed
		// after the client sees the stream open is delivered.
		sub := h.Subscribe()
		defer h.Unsubscribe(sub)

		log := logger.With("remote", r.RemoteAddr)
		log.Debug("client connected", "clients", h.Len())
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
			case tx, ok := <-sub.C():
				if !ok {
					return // dropped for falling behind, or the hub stopped
				}
				setWriteDeadline(rc)
				if err = writeEvent(w, tx); err == nil {
					// Any event keeps the connection busy; a ping is only
					// needed after heartbeat without one.
					ticker.Reset(heartbeat)
				}
			case <-ticker.C:
				setWriteDeadline(rc)
				_, err = io.WriteString(w, ": ping\n\n")
			case <-r.Context().Done():
				return // the client disconnected
			}
			if err == nil {
				err = rc.Flush()
			}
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
// Writers that cannot set deadlines (e.g. in tests) stream without one.
func setWriteDeadline(rc *http.ResponseController) {
	_ = rc.SetWriteDeadline(time.Now().Add(writeTimeout))
}

// errEncode marks errors from encoding a transaction, as opposed to writing
// it to the client.
var errEncode = errors.New("encode transaction")

// writeEvent writes tx as one SSE event: its LSN as the id and its JSON
// encoding as the data. JSON encoding never produces a raw newline, which
// would end the data line early.
func writeEvent(w io.Writer, tx *change.Transaction) error {
	b, err := json.Marshal(tx)
	if err != nil {
		return fmt.Errorf("%w: %w", errEncode, err)
	}
	_, err = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", tx.LSN, b)
	return err
}
