package channel

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

func mustParse(t *testing.T, config string) *Set {
	t.Helper()
	s, err := Parse(strings.NewReader(config))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return s
}

func TestParse(t *testing.T) {
	t.Parallel()

	s := mustParse(t, `
channels:
  orders:
    table: orders
    columns: [status, id]
  audit-log_2:
    table: audit.log
    columns: [id]
`)
	if got := s.Names(); !slices.Equal(got, []string{"audit-log_2", "orders"}) {
		t.Errorf("Names = %v, want them sorted", got)
	}
	orders, ok := s.Lookup("orders")
	if !ok {
		t.Fatal(`Lookup("orders") found nothing`)
	}
	if orders.QualifiedTable() != "public.orders" {
		t.Errorf("table = %s, want public.orders: a table without a schema is in public", orders.QualifiedTable())
	}
	if !slices.Equal(orders.Columns, []string{"status", "id"}) {
		t.Errorf("columns = %v, want the configured order", orders.Columns)
	}
	if c, _ := s.Lookup("audit-log_2"); c.Schema != "audit" || c.Table != "log" {
		t.Errorf("audit-log_2 = %s.%s, want audit.log", c.Schema, c.Table)
	}
	if _, ok := s.Lookup("missing"); ok {
		t.Error(`Lookup("missing") found a channel`)
	}
}

func TestParseErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, config string
		want         []string // substrings of the error
	}{
		{"empty file", ``, []string{"no channels defined"}},
		{"no channels", "channels: {}\n", []string{"no channels defined"}},
		{"misspelled key", "channels:\n  a:\n    table: t\n    colums: [id]\n", []string{"colums", "not found"}},
		{"unknown top-level key", "chanels:\n  a: {}\n", []string{"chanels"}},
		{"name with a space", "channels:\n  \"a b\":\n    table: t\n    columns: [id]\n", []string{`channel "a b": name`}},
		{"name too long", "channels:\n  " + strings.Repeat("x", 65) + ":\n    table: t\n    columns: [id]\n", []string{"name must be 1 to 64"}},
		{"no table", "channels:\n  a:\n    columns: [id]\n", []string{`channel "a": table`}},
		{"empty schema", "channels:\n  a:\n    table: .t\n    columns: [id]\n", []string{`got ".t"`}},
		{"three parts", "channels:\n  a:\n    table: db.s.t\n    columns: [id]\n", []string{`got "db.s.t"`}},
		{"no columns", "channels:\n  a:\n    table: t\n", []string{`channel "a": columns`}},
		{"duplicate column", "channels:\n  a:\n    table: t\n    columns: [id, id]\n", []string{`"id" listed twice`}},
		{"empty column", "channels:\n  a:\n    table: t\n    columns: [id, \"\"]\n", []string{"empty column name"}},
		{
			"every problem reported",
			"channels:\n  a:\n    table: t\n  b:\n    columns: [id]\n",
			[]string{`channel "a": columns`, `channel "b": table`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse(strings.NewReader(tc.config))
			if err == nil {
				t.Fatalf("Parse = %v, want an error", s.Names())
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestLoad(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "pgcurrent.yaml")
	if err := os.WriteFile(path, []byte("channels:\n  a:\n    table: t\n    columns: [id]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !slices.Equal(s.Names(), []string{"a"}) {
		t.Errorf("Names = %v, want [a]", s.Names())
	}

	if _, err := Load(filepath.Join(dir, "missing.yaml")); err == nil || !strings.Contains(err.Error(), "read config") {
		t.Errorf("Load of a missing file = %v, want a read error", err)
	}
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("channels: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil || !strings.Contains(err.Error(), bad) {
		t.Errorf("Load of an invalid file = %v, want an error naming the file", err)
	}
}

const routeConfig = `
channels:
  orders:
    table: public.orders
    columns: [id, status, notes]
  order_ids:
    table: public.orders
    columns: [id]
  users:
    table: public.users
    columns: [id]
`

func TestRoute(t *testing.T) {
	t.Parallel()

	s := mustParse(t, routeConfig)
	commit := time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC)
	tx := &change.Transaction{
		XID: 9, LSN: "0/100", CommitTime: commit,
		Events: []change.Event{
			{Op: change.Insert, Schema: "public", Table: "invoices", New: map[string]any{"id": "1"}},
			{
				Op: change.Update, Schema: "public", Table: "orders",
				New:       map[string]any{"id": "2", "status": "paid", "secret": "x"},
				Old:       map[string]any{"id": "1"},
				Unchanged: []string{"notes", "big_blob"},
			},
			{Op: change.Truncate, Schema: "public", Table: "users"},
		},
	}

	b := s.Route(tx)
	if b == nil {
		t.Fatal("Route = nil, want the matching changes")
	}
	if b.LSN != "0/100" || !b.CommitTime.Equal(commit) {
		t.Errorf("batch = %s at %v, want the transaction's LSN and commit time", b.LSN, b.CommitTime)
	}

	want := []Change{
		{Channel: "order_ids", Index: 1, Event: change.Event{
			Op: change.Update, Schema: "public", Table: "orders",
			New: map[string]any{"id": "2"}, Old: map[string]any{"id": "1"},
		}},
		{Channel: "orders", Index: 1, Event: change.Event{
			Op: change.Update, Schema: "public", Table: "orders",
			New: map[string]any{"id": "2", "status": "paid"}, Old: map[string]any{"id": "1"},
			Unchanged: []string{"notes"},
		}},
		{Channel: "users", Index: 2, Event: change.Event{Op: change.Truncate, Schema: "public", Table: "users"}},
	}
	if len(b.Changes) != len(want) {
		t.Fatalf("got %d changes, want %d: %+v", len(b.Changes), len(want), b.Changes)
	}
	for i, got := range b.Changes {
		w := want[i]
		if got.Channel != w.Channel || got.Index != w.Index || got.Event.Op != w.Event.Op ||
			got.Event.Schema != w.Event.Schema || got.Event.Table != w.Event.Table ||
			!maps.Equal(got.Event.New, w.Event.New) || !maps.Equal(got.Event.Old, w.Event.Old) ||
			!slices.Equal(got.Event.Unchanged, w.Event.Unchanged) {
			t.Errorf("change %d = %+v\nwant %+v", i, got, w)
		}
	}
}

func TestRouteNoMatch(t *testing.T) {
	t.Parallel()

	s := mustParse(t, routeConfig)
	tx := &change.Transaction{LSN: "0/100", Events: []change.Event{
		{Op: change.Insert, Schema: "public", Table: "invoices", New: map[string]any{"id": "1"}},
		{Op: change.Insert, Schema: "other", Table: "orders", New: map[string]any{"id": "1"}}, // same name, other schema
	}}
	if b := s.Route(tx); b != nil {
		t.Errorf("Route = %+v, want nil when no change is on a channel's table", b)
	}
}

// TestRouteCopiesRows checks that channels never share a row map with each
// other or with the transaction: the hub hands batches to many clients.
func TestRouteCopiesRows(t *testing.T) {
	t.Parallel()

	s := mustParse(t, routeConfig)
	row := map[string]any{"id": "2", "status": "paid"}
	tx := &change.Transaction{LSN: "0/100", Events: []change.Event{
		{Op: change.Insert, Schema: "public", Table: "orders", New: row},
	}}
	b := s.Route(tx)
	b.Changes[0].Event.New["id"] = "changed"

	if b.Changes[1].Event.New["id"] != "2" {
		t.Error("changing one channel's row changed another channel's")
	}
	if row["id"] != "2" {
		t.Error("changing a channel's row changed the transaction's")
	}
}
