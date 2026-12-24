package replication

import (
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestChangedHistory(t *testing.T) {
	s := &streamer{systemID: "7722193693684998178", timeline: 1}
	for _, tt := range []struct {
		name    string
		sys     pglogrepl.IdentifySystemResult
		changed bool
	}{
		{"same", pglogrepl.IdentifySystemResult{SystemID: "7722193693684998178", Timeline: 1}, false},
		{"promoted replica", pglogrepl.IdentifySystemResult{SystemID: "7722193693684998178", Timeline: 2}, true},
		{"other server", pglogrepl.IdentifySystemResult{SystemID: "7722193693684998179", Timeline: 1}, true},
	} {
		if why := s.changedHistory(tt.sys); (why != "") != tt.changed {
			t.Errorf("%s: changedHistory = %q, want changed %t", tt.name, why, tt.changed)
		}
	}
}

// TestEpoch checks that histories that may differ have different epochs,
// and that the same one has the same in another process.
func TestEpoch(t *testing.T) {
	base := epoch("7722193693684998178", 1, 0)
	if again := epoch("7722193693684998178", 1, 0); again != base {
		t.Errorf("epoch of the same history = %x, then %x", base, again)
	}
	for name, e := range map[string]uint64{
		"other server":   epoch("7722193693684998179", 1, 0),
		"other timeline": epoch("7722193693684998178", 2, 0),
		"after a break":  epoch("7722193693684998178", 1, 1),
		// Neither part may run into the next.
		"shifted digits": epoch("772219369368499817", 81, 0),
	} {
		if e == base {
			t.Errorf("%s: epoch = %x, the same as the first history's", name, e)
		}
	}
}

func TestTransientCode(t *testing.T) {
	for code, want := range map[string]bool{
		"08006": true,  // connection_failure
		"57P01": true,  // admin_shutdown
		"57P03": true,  // cannot_connect_now: starting up
		"53300": true,  // too_many_connections
		"58030": true,  // io_error
		"55006": true,  // object_in_use: a slot still held
		"57014": false, // query_canceled
		"28P01": false, // invalid_password
		"3D000": false, // invalid_catalog_name: no such database
		"42704": false, // undefined_object: no such slot or publication
		"55000": false, // object_not_in_prerequisite_state, as wal_level too low
		"":      false,
	} {
		if got := transientCode(code); got != want {
			t.Errorf("transientCode(%q) = %t, want %t", code, got, want)
		}
	}
}

func TestClassifyConnect(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want bool
	}{
		{"refused", errors.New("dial tcp 127.0.0.1:5432: connect: connection refused"), true},
		{"starting up", &pgconn.PgError{Code: "57P03"}, true},
		{"wrong password", &pgconn.PgError{Code: "28P01"}, false},
		{"wrapped", fmt.Errorf("connect: %w", &pgconn.PgError{Code: "3D000"}), false},
	} {
		if got := isTransient(classifyConnect(tt.err)); got != tt.want {
			t.Errorf("%s: transient %t, want %t", tt.name, got, tt.want)
		}
	}
}

func TestClassify(t *testing.T) {
	shutdown := fmt.Errorf("server error: %w", &pgconn.PgError{Code: "57P01"})
	if !isTransient(classify(nil, shutdown)) {
		t.Error("a server shutting down is not transient")
	}
	if isTransient(classify(nil, fmt.Errorf("parse: %w", io.ErrUnexpectedEOF))) {
		t.Error("an error not from the connection is transient")
	}
	marked := transient(errors.New("silent"))
	if got := classify(nil, marked); got != marked {
		t.Errorf("classify changed an error already marked: %v", got)
	}
	if classify(nil, nil) != nil {
		t.Error("classify(nil) is not nil")
	}
	// The mark keeps what it wraps.
	if !errors.Is(transient(io.EOF), io.EOF) {
		t.Error("a transient error does not wrap its cause")
	}
}

func TestBackoff(t *testing.T) {
	for failures, ceiling := range []time.Duration{
		time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second,
	} {
		for range 100 {
			if d := backoff(failures, time.Second, 30*time.Second); d < ceiling/2 || d > ceiling {
				t.Fatalf("backoff(%d) = %s, want between %s and %s", failures, d, ceiling/2, ceiling)
			}
		}
	}
	// No overflow, however many failures.
	if d := backoff(1000, time.Second, 30*time.Second); d < 15*time.Second || d > 30*time.Second {
		t.Errorf("backoff(1000) = %s", d)
	}
}
