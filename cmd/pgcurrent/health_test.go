package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

func TestHealth(t *testing.T) {
	clients := 0
	h := newHealth("my_slot", func() int { return clients })
	get := func() (int, map[string]any) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", ct)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("body %q: %v", rec.Body, err)
		}
		return rec.Code, body
	}

	code, body := get()
	if code != http.StatusServiceUnavailable || body["status"] != statusStarting {
		t.Errorf("before streaming: %d %v, want 503 and status starting", code, body)
	}
	if body["slot"] != "my_slot" || body["version"] == "" || body["clients"] != 0.0 {
		t.Errorf("before streaming: body %v, want slot, version and 0 clients", body)
	}
	if _, ok := body["last_transaction"]; ok {
		t.Errorf("before any transaction: last_transaction = %v, want none", body["last_transaction"])
	}

	h.streaming(true)
	clients = 3
	h.transaction(&change.Transaction{LSN: 0x16B3748, CommitTime: time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC),
		Events: []change.Event{{Op: change.Insert}}})
	h.transaction(&change.Transaction{LSN: 0x16B3800}) // a progress mark: not a transaction
	code, body = get()
	if code != http.StatusOK || body["status"] != statusStreaming || body["clients"] != 3.0 {
		t.Errorf("streaming: %d %v, want 200, status streaming and 3 clients", code, body)
	}
	last, _ := body["last_transaction"].(map[string]any)
	if last["lsn"] != "0/16B3748" || last["commit_time"] != "2026-12-24T10:00:00Z" {
		t.Errorf("last_transaction = %v, want lsn 0/16B3748 at 2026-12-24T10:00:00Z", body["last_transaction"])
	}
	streamingSince := body["since"]

	h.streaming(false)
	code, body = get()
	if code != http.StatusServiceUnavailable || body["status"] != statusReconnecting {
		t.Errorf("connection lost: %d %v, want 503 and status reconnecting", code, body)
	}
	if body["since"] == streamingSince {
		t.Errorf("since = %v after the status changed, want a later time", body["since"])
	}
	if body["last_transaction"] == nil {
		t.Error("connection lost: last_transaction gone, want it kept")
	}
}
