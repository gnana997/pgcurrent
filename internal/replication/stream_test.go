package replication

import (
	"encoding/binary"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pglogrepl"
)

func TestReplicationConnConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		connString   string
		wantHost     string
		wantDatabase string
	}{
		{
			name:         "url with query",
			connString:   "postgres://u:p@db.example.com:5432/app?sslmode=disable",
			wantHost:     "db.example.com",
			wantDatabase: "app",
		},
		{
			name:         "url without query",
			connString:   "postgresql://u:p@localhost/app",
			wantHost:     "localhost",
			wantDatabase: "app",
		},
		{
			name:         "keyword/value",
			connString:   "host=10.0.0.5 user=u password=p dbname=orders sslmode=disable",
			wantHost:     "10.0.0.5",
			wantDatabase: "orders",
		},
		{
			name:         "existing replication parameter is overridden",
			connString:   "postgres://u:p@localhost/app?replication=false",
			wantHost:     "localhost",
			wantDatabase: "app",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := replicationConnConfig(tt.connString)
			if err != nil {
				t.Fatalf("replicationConnConfig(%q) error: %v", tt.connString, err)
			}
			if got := cfg.RuntimeParams["replication"]; got != "database" {
				t.Errorf("replication = %q, want %q", got, "database")
			}
			if cfg.Host != tt.wantHost {
				t.Errorf("host = %q, want %q", cfg.Host, tt.wantHost)
			}
			if cfg.Database != tt.wantDatabase {
				t.Errorf("database = %q, want %q", cfg.Database, tt.wantDatabase)
			}
		})
	}
}

func TestReplicationConnConfigPinsSessionSettings(t *testing.T) {
	t.Parallel()

	// The connection string tries to override two pinned settings, with
	// different capitalization.
	cfg, err := replicationConnConfig(
		"postgres://u:p@localhost/app?DateStyle=SQL&TimeZone=Asia/Kolkata&application_name=app")
	if err != nil {
		t.Fatalf("replicationConnConfig: %v", err)
	}

	want := map[string]string{
		"replication":        "database",
		"datestyle":          "ISO",
		"intervalstyle":      "postgres",
		"timezone":           "UTC",
		"extra_float_digits": "3",
		"application_name":   "app", // other settings are kept
	}
	if !maps.Equal(cfg.RuntimeParams, want) {
		t.Errorf("RuntimeParams = %v, want %v", cfg.RuntimeParams, want)
	}
}

func TestReplicationConnConfigInvalid(t *testing.T) {
	t.Parallel()

	const password = "s3cret-value"
	_, err := replicationConnConfig("postgres://u:" + password + "@localhost:notaport/app")
	if err == nil {
		t.Fatal("expected an error for an invalid port, got nil")
	}
	if strings.Contains(err.Error(), password) {
		t.Errorf("error leaks the password: %v", err)
	}
}

func TestQuoteLiteral(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in, want string
	}{
		{in: "pgcurrent", want: "'pgcurrent'"},
		{in: "", want: "''"},
		{in: "it's", want: "'it''s'"},
		{in: "x', publication_names 'y", want: "'x'', publication_names ''y'"},
	}
	for _, tt := range tests {
		if got := quoteLiteral(tt.in); got != tt.want {
			t.Errorf("quoteLiteral(%q) = %s, want %s", tt.in, got, tt.want)
		}
	}
}

func TestConfigDefaults(t *testing.T) {
	t.Parallel()

	var c Config
	c.setDefaults()

	if c.SlotName != "pgcurrent" {
		t.Errorf("SlotName = %q, want %q", c.SlotName, "pgcurrent")
	}
	if c.Publication != "pgcurrent" {
		t.Errorf("Publication = %q, want %q", c.Publication, "pgcurrent")
	}
	if c.StatusInterval != 10*time.Second {
		t.Errorf("StatusInterval = %s, want 10s", c.StatusInterval)
	}
	if err := c.validate(); err != nil {
		t.Errorf("defaults should be valid, got: %v", err)
	}
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		slot     string
		interval time.Duration
		wantErr  string // substring of the expected error; empty means valid
	}{
		{name: "valid", slot: "pgcurrent_1", interval: time.Second},
		{name: "max length slot", slot: strings.Repeat("a", 63), interval: time.Second},
		{name: "hyphen in slot", slot: "pgcurrent-dev", interval: time.Second, wantErr: "invalid slot name"},
		{name: "upper case slot", slot: "PgCurrent", interval: time.Second, wantErr: "invalid slot name"},
		{name: "slot too long", slot: strings.Repeat("a", 64), interval: time.Second, wantErr: "invalid slot name"},
		{name: "interval too short", slot: "pgcurrent", interval: 500 * time.Millisecond, wantErr: "too short"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := Config{SlotName: tt.slot, StatusInterval: tt.interval}
			err := c.validate()

			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tt.wantErr != "" && err == nil:
				t.Fatalf("expected error containing %q, got nil", tt.wantErr)
			case tt.wantErr != "" && !strings.Contains(err.Error(), tt.wantErr):
				t.Fatalf("error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestStreamClosesOutOnError(t *testing.T) {
	t.Parallel()

	out := make(chan *change.Transaction)
	// An invalid slot name fails before any connection is made.
	err := Stream(t.Context(), slog.New(slog.DiscardHandler), Config{SlotName: "Bad-Name"}, out)
	if err == nil {
		t.Fatal("Stream with an invalid slot name returned nil")
	}
	select {
	case _, ok := <-out:
		if ok {
			t.Error("received a transaction, want out closed")
		}
	case <-time.After(time.Second):
		t.Error("out is still open after Stream returned")
	}
}

// beginData and commitData encode pgoutput BEGIN and COMMIT messages as they
// arrive in the WAL stream. Commit times are zero (2000-01-01).
func beginData(xid uint32, finalLSN pglogrepl.LSN) []byte {
	b := []byte{'B'}
	b = binary.BigEndian.AppendUint64(b, uint64(finalLSN))
	b = binary.BigEndian.AppendUint64(b, 0) // commit time
	return binary.BigEndian.AppendUint32(b, xid)
}

func commitData(commitLSN, endLSN pglogrepl.LSN) []byte {
	b := []byte{'C', 0} // type, flags
	b = binary.BigEndian.AppendUint64(b, uint64(commitLSN))
	b = binary.BigEndian.AppendUint64(b, uint64(endLSN))
	return binary.BigEndian.AppendUint64(b, 0) // commit time
}

func TestHandleMessage(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)
	asm := &assembler{dec: newDecoder()}

	step := func(name string, data []byte) (*change.Transaction, pglogrepl.LSN) {
		t.Helper()
		tx, end, err := handleMessage(logger, asm, data)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return tx, end
	}

	// BEGIN completes nothing and carries no end position.
	if tx, end := step("begin", beginData(1, 0x100)); tx != nil || end != 0 {
		t.Errorf("begin = (%v, %s), want (nil, 0/0)", tx, end)
	}

	// An empty transaction has nothing to deliver, but its end position is
	// still returned so the caller can confirm it.
	if tx, end := step("empty commit", commitData(0x100, 0x130)); tx != nil || end != 0x130 {
		t.Errorf("empty commit = (%v, %s), want (nil, 0/130)", tx, end)
	}

	// A transaction with changes is returned with its end position.
	step("begin", beginData(2, 0x200))
	for _, m := range []pglogrepl.Message{ordersRelation(), insertOrder("7")} {
		if _, err := asm.add(m); err != nil {
			t.Fatalf("add %T: %v", m, err)
		}
	}
	tx, end := step("commit", commitData(0x200, 0x230))
	if tx == nil || tx.XID != 2 || len(tx.Events) != 1 {
		t.Errorf("commit returned transaction %+v, want xid 2 with 1 event", tx)
	}
	if end != 0x230 {
		t.Errorf("commit end = %s, want 0/230", end)
	}

	if _, _, err := handleMessage(logger, asm, []byte{'?'}); err == nil {
		t.Error("unknown message type: got nil error")
	}
}

func TestConfirmedAfterKeepalive(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		delivered     pglogrepl.LSN
		serverWALEnd  pglogrepl.LSN
		inTransaction bool
		want          pglogrepl.LSN
	}{
		{name: "between transactions, server ahead: confirm it", delivered: 0x100, serverWALEnd: 0x200, want: 0x200},
		{name: "inside a transaction: hold", delivered: 0x100, serverWALEnd: 0x200, inTransaction: true, want: 0x100},
		{name: "server not ahead: hold", delivered: 0x200, serverWALEnd: 0x200, want: 0x200},
		{name: "never move backwards", delivered: 0x200, serverWALEnd: 0x100, want: 0x200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := confirmedAfterKeepalive(tt.delivered, tt.serverWALEnd, tt.inTransaction)
			if got != tt.want {
				t.Errorf("confirmedAfterKeepalive(%s, %s, %t) = %s, want %s",
					tt.delivered, tt.serverWALEnd, tt.inTransaction, got, tt.want)
			}
		})
	}
}

func TestSlotInfoCheck(t *testing.T) {
	t.Parallel()

	usable := slotInfo{slotType: "logical", plugin: "pgoutput", database: "app", confirmed: 0x100, walStatus: "reserved"}
	tests := []struct {
		name    string
		change  func(*slotInfo)
		wantErr string
	}{
		{name: "usable", change: func(*slotInfo) {}},
		{name: "extended WAL", change: func(s *slotInfo) { s.walStatus = "extended" }},
		{name: "unreserved WAL", change: func(s *slotInfo) { s.walStatus = "unreserved" }},
		{name: "physical", change: func(s *slotInfo) { s.slotType, s.plugin = "physical", "" }, wantErr: "not a logical slot for pgoutput"},
		{name: "other plugin", change: func(s *slotInfo) { s.plugin = "wal2json" }, wantErr: "not a logical slot for pgoutput"},
		{name: "other database", change: func(s *slotInfo) { s.database = "other" }, wantErr: `for database "other", not "app"`},
		{name: "in use", change: func(s *slotInfo) { s.activePID = 42 }, wantErr: "in use by server process 42"},
		{name: "invalidated", change: func(s *slotInfo) { s.walStatus = "lost" }, wantErr: "SELECT pg_drop_replication_slot('pgcurrent')"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			info := usable
			tt.change(&info)
			err := info.check("pgcurrent", "app")
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("check: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("check = %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}
