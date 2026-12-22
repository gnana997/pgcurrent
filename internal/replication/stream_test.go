package replication

import (
	"strings"
	"testing"
	"time"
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
