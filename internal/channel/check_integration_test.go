package channel

import (
	"context"
	"fmt"
	"os"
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

	// A publication of only some of orders' columns (PostgreSQL 15+).
	narrow := fmt.Sprintf("pgcurrent_check_test_%d", time.Now().UnixNano())
	if _, err := conn.Exec(t.Context(), "CREATE PUBLICATION "+narrow+" FOR TABLE orders (id, status)"); err != nil {
		t.Fatalf("create publication: %v", err)
	}
	t.Cleanup(func() {
		if _, err := conn.Exec(context.Background(), "DROP PUBLICATION "+narrow); err != nil {
			t.Errorf("drop publication: %v", err)
		}
	})

	for _, tc := range []struct {
		name, publication, config string
		want                      []string // substrings of the error; none means no error
	}{
		{
			name: "valid", publication: "pgcurrent",
			config: "channels:\n  a:\n    table: orders\n    columns: [id, status, meta]\n",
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
			err = Check(t.Context(), conn, tc.publication, s)
			if len(tc.want) == 0 {
				if err != nil {
					t.Errorf("Check: %v", err)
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
