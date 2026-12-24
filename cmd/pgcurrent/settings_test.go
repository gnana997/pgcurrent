package main

import (
	"strings"
	"testing"
)

func TestServerSettingsCheck(t *testing.T) {
	tests := []struct {
		name          string
		settings      serverSettings
		temporarySlot bool
		warning       bool
		err           string
	}{
		{"limited", serverSettings{"logical", "10GB"}, false, false, ""},
		{"unlimited", serverSettings{"logical", "-1"}, false, true, ""},
		{"unlimited, temporary slot", serverSettings{"logical", "-1"}, true, false, ""},
		{"no logical replication", serverSettings{"replica", "10GB"}, false, false, `wal_level is "replica"`},
		{"no logical replication, unlimited", serverSettings{"minimal", "-1"}, false, false, `wal_level is "minimal"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			warning, err := tt.settings.check(tt.temporarySlot)
			switch {
			case tt.err == "" && err != nil:
				t.Fatalf("check: %v", err)
			case tt.err != "" && (err == nil || !strings.Contains(err.Error(), tt.err)):
				t.Fatalf("check: error %v, want one containing %q", err, tt.err)
			}
			if got := warning != ""; got != tt.warning {
				t.Errorf("warning %q, want one: %v", warning, tt.warning)
			}
		})
	}
}
