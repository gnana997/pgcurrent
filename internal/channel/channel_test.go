package channel

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
)

func mustParse(t testing.TB, config string) *Set {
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

// withFilter returns a channel definition with a filter on user_id.
func withFilter(filter string) string {
	return "channels:\n  a:\n    table: t\n    columns: [id]\n    filter:\n      user_id: " + filter + "\n"
}

func TestParseFilters(t *testing.T) {
	t.Parallel()

	s := mustParse(t, `
channels:
  store_orders:
    table: orders
    columns: [id]
    filter:
      user_id: { claim: sub }
      store_id: { param: store, allowed_claim: stores }
  orders:
    table: orders
    columns: [id]
`)
	c, _ := s.Lookup("store_orders")
	want := []Filter{ // sorted by column
		{Column: "store_id", Param: "store", AllowedClaim: "stores"},
		{Column: "user_id", Claim: "sub"},
	}
	if !slices.Equal(c.Filters, want) {
		t.Errorf("filters = %+v, want %+v", c.Filters, want)
	}
	if c, _ := s.Lookup("orders"); c.Filters != nil {
		t.Errorf("orders filters = %+v, want none", c.Filters)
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
		{"filter with claim and param", withFilter("{ claim: sub, param: p, allowed_claim: c }"), []string{`channel "a": filter "user_id": set either claim, or param and allowed_claim`}},
		{"filter param without allowed claim", withFilter("{ param: p }"), []string{`filter "user_id": set either claim`}},
		{"filter allowed claim without param", withFilter("{ allowed_claim: c }"), []string{`filter "user_id": set either claim`}},
		{"empty filter", withFilter("{}"), []string{`filter "user_id": set either claim`}},
		{"filter param named channels", withFilter("{ param: channels, allowed_claim: c }"), []string{`param must be`}},
		{"filter param with a space", withFilter(`{ param: "a b", allowed_claim: c }`), []string{`param must be`}},
		{"misspelled filter key", withFilter("{ clam: sub }"), []string{"clam"}},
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
    columns: [org, id, name]
`

// table returns a Table with replica identity "default", and columns given
// as "name:type".
func table(pk []string, columns ...string) Table {
	t := Table{PK: pk, ReplicaIdentity: "default", Types: make(map[string]string)}
	for _, c := range columns {
		name, typ, _ := strings.Cut(c, ":")
		t.Types[name] = typ
	}
	return t
}

// outOfLine returns t with columns marked as possibly stored out of line.
func outOfLine(t Table, columns ...string) Table {
	t.OutOfLine = make(map[string]bool)
	for _, c := range columns {
		t.OutOfLine[c] = true
	}
	return t
}

// full returns t with replica identity "full".
func full(t Table) Table {
	t.ReplicaIdentity = "full"
	return t
}

// routeSet is routeConfig with tables: orders keyed by id, users by (org, id).
func routeSet(t *testing.T) *Set {
	t.Helper()
	s, err := mustParse(t, routeConfig).WithTables(map[string]Table{
		"public.orders": table([]string{"id"}, "id:int8", "status:text", "notes:text"),
		"public.users":  table([]string{"org", "id"}, "org:text", "id:int8", "name:text"),
	})
	if err != nil {
		t.Fatalf("WithTables: %v", err)
	}
	return s
}

func TestWithTables(t *testing.T) {
	t.Parallel()

	parsed := mustParse(t, routeConfig)
	s := mustWithTables(t, parsed, map[string]Table{
		"public.orders": table([]string{"id"}, "id:int8"),
		"public.users":  table([]string{"org", "id"}, "org:text", "id:int8"),
	})
	if c, _ := s.Lookup("users"); !slices.Equal(c.PK, []string{"org", "id"}) {
		t.Errorf("users PK = %v, want [org id]", c.PK)
	}
	if c, _ := parsed.Lookup("users"); c.PK != nil {
		t.Errorf("WithTables changed the original set: users PK = %v", c.PK)
	}
	if !slices.Equal(s.Names(), parsed.Names()) {
		t.Errorf("Names = %v, want %v", s.Names(), parsed.Names())
	}
}

func mustWithTables(t testing.TB, s *Set, tables map[string]Table) *Set {
	t.Helper()
	out, err := s.WithTables(tables)
	if err != nil {
		t.Fatalf("WithTables: %v", err)
	}
	return out
}

func TestWithTablesFilters(t *testing.T) {
	t.Parallel()

	parsed := mustParse(t, `
channels:
  mine:
    table: orders
    columns: [id, user_id]
    filter:
      user_id: { claim: sub }
`)
	ordersFull := full(table([]string{"id"}, "id:int8", "user_id:text"))
	s := mustWithTables(t, parsed, map[string]Table{"public.orders": ordersFull})
	c, _ := s.Lookup("mine")
	if c.Filters[0].kind != kindText {
		t.Errorf("filter kind = %v, want kindText", c.Filters[0].kind)
	}
	if p, _ := parsed.Lookup("mine"); p.Filters[0].kind != kindNone {
		t.Error("WithTables changed the original set's filters")
	}

	// With the default replica identity, a filter column must be in the key.
	keyed := table([]string{"user_id", "id"}, "id:int8", "user_id:text")
	mustWithTables(t, parsed, map[string]Table{"public.orders": keyed})
}

// TestWithTablesOutOfLine checks when columns stored out of line are
// allowed: in a channel without a filter, in the key, or with REPLICA
// IDENTITY FULL.
func TestWithTablesOutOfLine(t *testing.T) {
	t.Parallel()

	filtered := "channels:\n  a:\n    table: t\n    columns: [owner, id, body]\n    filter:\n      owner: { claim: sub }\n"
	keyed := outOfLine(table([]string{"owner", "id"}, "owner:text", "id:int8", "body:text"), "owner")
	for name, tc := range map[string]struct {
		config string
		table  Table
	}{
		"in the key":      {filtered, keyed},
		"full":            {filtered, full(outOfLine(keyed, "owner", "body"))},
		"without filters": {"channels:\n  a:\n    table: t\n    columns: [owner, id, body]\n", outOfLine(keyed, "owner", "body")},
	} {
		if _, err := mustParse(t, tc.config).WithTables(map[string]Table{"public.t": tc.table}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestWithTablesErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		config string
		table  Table
		want   []string
	}{
		{
			name:   "no primary key",
			config: "channels:\n  a:\n    table: t\n    columns: [id]\n",
			table:  table(nil, "id:int8"),
			want:   []string{`channel "a": table public.t has no primary key`},
		},
		{
			name:   "key not in the columns",
			config: "channels:\n  a:\n    table: t\n    columns: [name]\n",
			table:  table([]string{"id"}, "id:int8", "name:text"),
			want:   []string{`channel "a": columns must include the primary key column "id"`},
		},
		{
			name:   "replica identity nothing",
			config: "channels:\n  a:\n    table: t\n    columns: [id]\n",
			table:  Table{PK: []string{"id"}, ReplicaIdentity: "nothing"},
			want:   []string{"REPLICA IDENTITY nothing, so deletes would not carry the primary key"},
		},
		{
			name:   "replica identity index",
			config: "channels:\n  a:\n    table: t\n    columns: [id]\n",
			table:  Table{PK: []string{"id"}, ReplicaIdentity: "index"},
			want:   []string{"REPLICA IDENTITY index"},
		},
		{
			name:   "filter column missing",
			config: "channels:\n  a:\n    table: t\n    columns: [id]\n    filter:\n      user_id: { claim: sub }\n",
			table:  full(table([]string{"id"}, "id:int8")),
			want:   []string{`filter column "user_id" of public.t does not exist`},
		},
		{
			name:   "filter column of another type",
			config: "channels:\n  a:\n    table: t\n    columns: [id]\n    filter:\n      amount: { claim: sub }\n",
			table:  full(table([]string{"id"}, "id:int8", "amount:numeric")),
			want:   []string{`cannot filter on column "amount" of type numeric`},
		},
		{
			name:   "filter column outside the key",
			config: "channels:\n  a:\n    table: t\n    columns: [id]\n    filter:\n      user_id: { claim: sub }\n",
			table:  table([]string{"id"}, "id:int8", "user_id:text"),
			want:   []string{`filter column "user_id" is not in the primary key of public.t`, "REPLICA IDENTITY FULL"},
		},
		{
			name:   "out-of-line column of a filtered channel",
			config: "channels:\n  a:\n    table: t\n    columns: [owner, id, body]\n    filter:\n      owner: { claim: sub }\n",
			table:  outOfLine(table([]string{"owner", "id"}, "owner:text", "id:int8", "body:text"), "owner", "body"),
			want:   []string{`column "body" of public.t may be stored out of line`, "REPLICA IDENTITY FULL"},
		},
		{
			name:   "every problem reported",
			config: "channels:\n  a:\n    table: t\n    columns: [name]\n    filter:\n      amount: { claim: sub }\n",
			table:  table(nil, "name:text", "amount:float8"),
			want:   []string{"has no primary key", `"amount" of type float8`, `"amount" is not in the primary key`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := mustParse(t, tc.config).WithTables(map[string]Table{"public.t": tc.table})
			if err == nil {
				t.Fatal("WithTables = nil, want an error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}

	if _, err := mustParse(t, routeConfig).WithTables(nil); err == nil || !strings.Contains(err.Error(), "table public.orders not found") {
		t.Errorf("WithTables(nil) = %v, want tables not found", err)
	}
}

func TestRoute(t *testing.T) {
	t.Parallel()

	commit := time.Date(2026, 12, 23, 4, 5, 40, 0, time.UTC)
	tx := &change.Transaction{
		XID: 9, LSN: 0x100, CommitTime: commit,
		Events: []change.Event{
			{Op: change.Insert, Schema: "public", Table: "invoices", New: map[string]any{"id": "1"}},
			{Op: change.Insert, Schema: "public", Table: "users", New: map[string]any{"org": "a", "id": "1", "name": "Ann", "secret": "x"}},
			{
				// The key changed: PostgreSQL sends the old key.
				Op: change.Update, Schema: "public", Table: "orders",
				New:       map[string]any{"id": "2", "status": "paid", "secret": "x"},
				Old:       map[string]any{"id": "1"},
				Unchanged: []string{"notes", "big_blob"},
			},
			{
				// REPLICA IDENTITY FULL: the old row is sent, with the same key.
				Op: change.Update, Schema: "public", Table: "users",
				New: map[string]any{"org": "a", "id": "1", "name": "Anne"},
				Old: map[string]any{"org": "a", "id": "1", "name": "Ann"},
			},
			{Op: change.Delete, Schema: "public", Table: "users", Old: map[string]any{"org": "a", "id": "1"}},
			{Op: change.Truncate, Schema: "public", Table: "users"},
		},
	}

	b := routeSet(t).Route(tx)
	if b == nil {
		t.Fatal("Route = nil, want the matching changes")
	}
	if b.XID != 9 || b.LSN != 0x100 || !b.CommitTime.Equal(commit) {
		t.Errorf("batch = transaction %d at %s, %v; want the transaction's ID, LSN and commit time", b.XID, b.LSN, b.CommitTime)
	}

	want := []Change{
		{Channel: "users", Index: 1, Op: change.Insert,
			PK: map[string]any{"org": "a", "id": "1"}, Row: map[string]any{"org": "a", "id": "1", "name": "Ann"}},
		{Channel: "order_ids", Index: 2, Op: change.Update,
			PK: map[string]any{"id": "2"}, OldPK: map[string]any{"id": "1"}, Row: map[string]any{"id": "2"}},
		{Channel: "orders", Index: 2, Op: change.Update,
			PK: map[string]any{"id": "2"}, OldPK: map[string]any{"id": "1"},
			Row: map[string]any{"id": "2", "status": "paid"}, Unchanged: []string{"notes"}},
		{Channel: "users", Index: 3, Op: change.Update,
			PK: map[string]any{"org": "a", "id": "1"}, Row: map[string]any{"org": "a", "id": "1", "name": "Anne"}},
		{Channel: "users", Index: 4, Op: change.Delete, PK: map[string]any{"org": "a", "id": "1"}},
		{Channel: "users", Index: 5, Op: change.Truncate},
	}
	if len(b.Changes) != len(want) {
		t.Fatalf("got %d changes, want %d: %+v", len(b.Changes), len(want), b.Changes)
	}
	for i, got := range b.Changes {
		w := want[i]
		if got.Channel != w.Channel || got.Index != w.Index || got.Op != w.Op ||
			!maps.Equal(got.PK, w.PK) || !maps.Equal(got.OldPK, w.OldPK) ||
			!maps.Equal(got.Row, w.Row) || !slices.Equal(got.Unchanged, w.Unchanged) {
			t.Errorf("change %d = %+v\nwant %+v", i, got, w)
		}
		if (got.OldPK == nil) != (w.OldPK == nil) {
			t.Errorf("change %d: old_pk = %v, want %v", i, got.OldPK, w.OldPK)
		}
	}
}

func TestRouteNoMatch(t *testing.T) {
	t.Parallel()

	tx := &change.Transaction{LSN: 0x100, Events: []change.Event{
		{Op: change.Insert, Schema: "public", Table: "invoices", New: map[string]any{"id": "1"}},
		{Op: change.Insert, Schema: "other", Table: "orders", New: map[string]any{"id": "1"}}, // same name, other schema
	}}
	if b := routeSet(t).Route(tx); b != nil {
		t.Errorf("Route = %+v, want nil when no change is on a channel's table", b)
	}
}

// TestRouteIncompleteKey checks that a row missing part of its key gets no
// key rather than part of one, which would name a different row.
func TestRouteIncompleteKey(t *testing.T) {
	t.Parallel()

	tx := &change.Transaction{LSN: 0x100, Events: []change.Event{
		{Op: change.Delete, Schema: "public", Table: "users", Old: map[string]any{"id": "1"}}, // no org
	}}
	b := routeSet(t).Route(tx)
	if b == nil || len(b.Changes) != 1 {
		t.Fatalf("Route = %+v, want one change", b)
	}
	if pk := b.Changes[0].PK; pk != nil {
		t.Errorf("PK = %v, want nil for an incomplete key", pk)
	}
}

// TestRouteCopiesRows checks that channels never share a map with each other
// or with the transaction: the hub hands batches to many clients.
func TestRouteCopiesRows(t *testing.T) {
	t.Parallel()

	row := map[string]any{"id": "2", "status": "paid"}
	tx := &change.Transaction{LSN: 0x100, Events: []change.Event{
		{Op: change.Insert, Schema: "public", Table: "orders", New: row},
	}}
	b := routeSet(t).Route(tx)
	b.Changes[0].Row["id"] = "changed"
	b.Changes[0].PK["id"] = "changed"

	if b.Changes[1].Row["id"] != "2" || b.Changes[1].PK["id"] != "2" {
		t.Error("changing one channel's change changed another channel's")
	}
	if row["id"] != "2" {
		t.Error("changing a channel's change changed the transaction's row")
	}
}
