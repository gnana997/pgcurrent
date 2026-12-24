package channel

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestCheckIntegration checks channels against the development database's
// publication, and against a publication with a column list. It is skipped
// unless PGCURRENT_TEST_DB is set.
func TestCheckIntegration(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	// A publication of only some of orders' columns (PostgreSQL 15+). Of
	// inserts only: while a publication of updates or deletes leaves out
	// part of the replica identity, PostgreSQL refuses them, and other tests
	// change orders meanwhile.
	narrow := fmt.Sprintf("pgcurrent_check_test_%d", time.Now().UnixNano())
	if _, err := conn.Exec(t.Context(),
		"CREATE PUBLICATION "+narrow+" FOR TABLE orders (id, status) WITH (publish = 'insert')"); err != nil {
		t.Fatalf("create publication: %v", err)
	}
	t.Cleanup(func() {
		if _, err := conn.Exec(context.Background(), "DROP PUBLICATION "+narrow); err != nil {
			t.Errorf("drop publication: %v", err)
		}
	})

	// Tables with a composite key, no key, REPLICA IDENTITY NOTHING and
	// REPLICA IDENTITY FULL, each published under its own name.
	suffix := time.Now().UnixNano()
	keyed := fmt.Sprintf("check_keyed_%d", suffix)
	nokey := fmt.Sprintf("check_nokey_%d", suffix)
	nothing := fmt.Sprintf("check_nothing_%d", suffix)
	full := fmt.Sprintf("check_full_%d", suffix)
	for _, stmt := range []string{
		"CREATE TABLE " + keyed + " (a int, b int, note text, price numeric, PRIMARY KEY (b, a))",
		"CREATE TABLE " + nokey + " (a int)",
		"CREATE TABLE " + nothing + " (a int PRIMARY KEY)",
		"ALTER TABLE " + nothing + " REPLICA IDENTITY NOTHING",
		"CREATE TABLE " + full + " (id int PRIMARY KEY, owner text)",
		"ALTER TABLE " + full + " REPLICA IDENTITY FULL",
		"CREATE PUBLICATION " + keyed + " FOR TABLE " + keyed,
		"CREATE PUBLICATION " + full + " FOR TABLE " + full,
		"CREATE PUBLICATION " + nokey + " FOR TABLE " + nokey + " WITH (publish = 'insert')",
		"CREATE PUBLICATION " + nothing + " FOR TABLE " + nothing + " WITH (publish = 'insert')",
	} {
		if _, err := conn.Exec(t.Context(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		for _, name := range []string{keyed, nokey, nothing, full} {
			for _, stmt := range []string{"DROP PUBLICATION IF EXISTS " + name, "DROP TABLE IF EXISTS " + name} {
				if _, err := conn.Exec(context.Background(), stmt); err != nil {
					t.Errorf("%s: %v", stmt, err)
				}
			}
		}
	})

	// A table in a schema of its own, and roles that may use neither, only
	// the schema, or both, to check as with SET ROLE.
	private := fmt.Sprintf("check_private_%d", suffix)
	nobody := fmt.Sprintf("check_nobody_%d", suffix)
	user := fmt.Sprintf("check_user_%d", suffix)
	reader := fmt.Sprintf("check_reader_%d", suffix)
	for _, stmt := range []string{
		"CREATE SCHEMA " + private,
		"CREATE TABLE " + private + ".items (id int PRIMARY KEY)",
		"CREATE PUBLICATION " + private + " FOR TABLE " + private + ".items WITH (publish = 'insert')",
		"CREATE ROLE " + nobody + " NOLOGIN",
		"CREATE ROLE " + user + " NOLOGIN",
		"CREATE ROLE " + reader + " NOLOGIN",
		"GRANT USAGE ON SCHEMA " + private + " TO " + user + ", " + reader,
		"GRANT SELECT ON " + private + ".items TO " + reader,
	} {
		if _, err := conn.Exec(t.Context(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		for _, stmt := range []string{
			"DROP PUBLICATION IF EXISTS " + private,
			"DROP SCHEMA IF EXISTS " + private + " CASCADE",
			"DROP ROLE IF EXISTS " + nobody,
			"DROP ROLE IF EXISTS " + user,
			"DROP ROLE IF EXISTS " + reader,
		} {
			if _, err := conn.Exec(context.Background(), stmt); err != nil {
				t.Errorf("%s: %v", stmt, err)
			}
		}
	})
	items := "channels:\n  a:\n    table: " + private + ".items\n    columns: [id]\n"

	for _, tc := range []struct {
		name, publication, config string
		role                      string   // to check as, if not the connection's
		want                      []string // substrings of the error; none means no error
		wantPK                    []string // when there is no error
	}{
		{
			name: "valid", publication: "pgcurrent",
			config: "channels:\n  a:\n    table: orders\n    columns: [id, status, meta]\n",
			wantPK: []string{"id"},
		},
		{
			name: "composite key in key order", publication: keyed,
			config: "channels:\n  a:\n    table: " + keyed + "\n    columns: [note, b, a]\n",
			wantPK: []string{"b", "a"},
		},
		{
			name: "key not in the columns", publication: "pgcurrent",
			config: "channels:\n  a:\n    table: orders\n    columns: [status]\n",
			want:   []string{`channel "a": columns must include the primary key column "id"`},
		},
		{
			name: "no primary key", publication: nokey,
			config: "channels:\n  a:\n    table: " + nokey + "\n    columns: [a]\n",
			want:   []string{"has no primary key"},
		},
		{
			name: "replica identity nothing", publication: nothing,
			config: "channels:\n  a:\n    table: " + nothing + "\n    columns: [a]\n",
			want:   []string{"REPLICA IDENTITY nothing, so deletes would not carry the primary key"},
		},
		{
			name: "filter on a key column", publication: keyed,
			config: "channels:\n  a:\n    table: " + keyed + "\n    columns: [a, b]\n    filter:\n      a: { claim: sub }\n",
			wantPK: []string{"b", "a"},
		},
		{
			// note is text, which may be stored out of line; price, numeric, too.
			name: "filtered channel with a column stored out of line", publication: keyed,
			config: "channels:\n  a:\n    table: " + keyed + "\n    columns: [a, b, note]\n    filter:\n      a: { claim: sub }\n",
			want:   []string{`column "note" of public.` + keyed + ` may be stored out of line`},
		},
		{
			name: "filtered channel with a column stored out of line, full", publication: full,
			config: "channels:\n  a:\n    table: " + full + "\n    columns: [id, owner]\n    filter:\n      id: { claim: sub }\n",
			wantPK: []string{"id"},
		},
		{
			name: "filter outside the key", publication: keyed,
			config: "channels:\n  a:\n    table: " + keyed + "\n    columns: [a, b]\n    filter:\n      note: { claim: sub }\n",
			want:   []string{`filter column "note" is not in the primary key of public.` + keyed},
		},
		{
			name: "filter outside the key of a full table", publication: full,
			config: "channels:\n  a:\n    table: " + full + "\n    columns: [id]\n    filter:\n      owner: { claim: sub }\n",
			wantPK: []string{"id"},
		},
		{
			name: "filter column of another type", publication: keyed,
			config: "channels:\n  a:\n    table: " + keyed + "\n    columns: [a, b]\n    filter:\n      price: { claim: sub }\n",
			want:   []string{`cannot filter on column "price" of type numeric`},
		},
		{
			name: "filter column not published", publication: narrow,
			config: "channels:\n  a:\n    table: orders\n    columns: [id]\n    filter:\n      user_id: { claim: sub }\n",
			want:   []string{`filter column "user_id" of public.orders does not exist or is not published`},
		},
		{
			name: "missing publication", publication: "no_such_publication",
			config: "channels:\n  a:\n    table: orders\n    columns: [id]\n",
			want:   []string{`publication "no_such_publication" does not exist`},
		},
		{
			name: "table not published", publication: "pgcurrent",
			config: "channels:\n  a:\n    table: pg_catalog.pg_class\n    columns: [oid]\n",
			want:   []string{`channel "a": table pg_catalog.pg_class is not in publication "pgcurrent"`},
		},
		{
			name: "every problem reported", publication: "pgcurrent",
			config: "channels:\n  a:\n    table: orders\n    columns: [id, nope]\n  b:\n    table: other.orders\n    columns: [id]\n",
			want: []string{
				`channel "a": column "nope" of public.orders does not exist`,
				`channel "b": table other.orders is not in publication`,
			},
		},
		{
			name: "role without the schema or the table", publication: private, config: items, role: nobody,
			want: []string{
				fmt.Sprintf(`channel "a": role %q cannot use schema %q of %s.items; grant it with GRANT USAGE ON SCHEMA "%s" TO "%s"`, nobody, private, private, private, nobody),
				fmt.Sprintf(`channel "a": role %q cannot read %s.items; grant it with GRANT SELECT ON "%s"."items" TO "%s"`, nobody, private, private, nobody),
			},
		},
		{
			name: "role without the table", publication: private, config: items, role: user,
			want: []string{fmt.Sprintf(`role %q cannot read %s.items`, user, private)},
		},
		{
			name: "role that may read the table", publication: private, config: items, role: reader,
			wantPK: []string{"id"},
		},
		{
			name: "column outside the publication's column list", publication: narrow,
			config: "channels:\n  a:\n    table: orders\n    columns: [id, status, item]\n",
			want:   []string{`column "item" of public.orders does not exist or is not published`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse(strings.NewReader(tc.config))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if tc.role != "" {
				if _, err := conn.Exec(t.Context(), "SET ROLE "+tc.role); err != nil {
					t.Fatalf("set role: %v", err)
				}
				defer func() {
					if _, err := conn.Exec(context.Background(), "RESET ROLE"); err != nil {
						t.Errorf("reset role: %v", err)
					}
				}()
			}
			checked, err := Check(t.Context(), conn, tc.publication, s)
			if len(tc.want) == 0 {
				if err != nil {
					t.Fatalf("Check: %v", err)
				}
				for _, c := range checked.Channels() {
					if !slices.Equal(c.PK, tc.wantPK) {
						t.Errorf("channel %q: PK = %v, want %v", c.Name, c.PK, tc.wantPK)
					}
				}
				return
			}
			if err == nil {
				t.Fatal("Check = nil, want an error")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}
