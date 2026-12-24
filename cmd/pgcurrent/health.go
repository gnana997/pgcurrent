package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

// Statuses reported by /healthz.
const (
	statusStarting     = "starting"     // streaming has not started yet
	statusStreaming    = "streaming"    // streaming from PostgreSQL
	statusReconnecting = "reconnecting" // the replication connection was lost
)

// health tracks what /healthz reports: whether pgcurrent is streaming, and
// how far it has got. Its methods are safe for concurrent use.
type health struct {
	started time.Time
	slot    string
	clients func() int // the number of open streams

	mu         sync.Mutex
	status     string
	since      time.Time // when status last changed
	lastLSN    change.LSN
	lastCommit time.Time // zero until a transaction is streamed
}

func newHealth(slot string, clients func() int) *health {
	now := time.Now()
	return &health{started: now, slot: slot, clients: clients, status: statusStarting, since: now}
}

// streaming records that streaming started or resumed, or that the
// replication connection ended.
func (h *health) streaming(on bool) {
	status := statusReconnecting
	if on {
		status = statusStreaming
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if status != h.status {
		h.status, h.since = status, time.Now()
	}
}

// transaction records a transaction streamed; progress marks are not
// transactions, and are ignored.
func (h *health) transaction(tx *change.Transaction) {
	if tx.Progress() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastLSN, h.lastCommit = tx.LSN, tx.CommitTime
}

// healthReport is the body of a /healthz response.
type healthReport struct {
	Status          string           `json:"status"`
	Since           time.Time        `json:"since"`
	Version         string           `json:"version"`
	UptimeSeconds   int64            `json:"uptime_seconds"`
	Clients         int              `json:"clients"`
	Slot            string           `json:"slot"`
	LastTransaction *lastTransaction `json:"last_transaction,omitempty"`
}

type lastTransaction struct {
	LSN        string    `json:"lsn"`
	CommitTime time.Time `json:"commit_time"`
}

// ServeHTTP reports pgcurrent's health as JSON: with 200 OK while it
// streams, and 503 Service Unavailable while it starts or reconnects, when
// it cannot deliver changes.
func (h *health) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	h.mu.Lock()
	report := healthReport{
		Status:        h.status,
		Since:         h.since.UTC(),
		Version:       buildVersion(),
		UptimeSeconds: int64(time.Since(h.started).Seconds()),
		Slot:          h.slot,
	}
	if !h.lastCommit.IsZero() {
		report.LastTransaction = &lastTransaction{LSN: h.lastLSN.String(), CommitTime: h.lastCommit.UTC()}
	}
	h.mu.Unlock()
	report.Clients = h.clients()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if report.Status != statusStreaming {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(report)
}
