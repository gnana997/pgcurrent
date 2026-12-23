package channel

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// arrayTypes are the SQL array types a filter column's allowed values are
// passed as, by kind. The values travel as text and are cast, so that the
// comparison is the column's own and can use its indexes.
var arrayTypes = map[valueKind]string{
	kindInt:  "::text[]::int8[]",
	kindText: "::text[]",
	kindUUID: "::text[]::uuid[]",
}

// Query returns the SQL, and its arguments, that reads the rows of c's
// table that a client allowed allowed receives: c's columns of the rows
// with an allowed value in every filter column, ordered by primary key.
func (c *Channel) Query(allowed Allowed) (string, []any) {
	cols := make([]string, len(c.Columns))
	for i, col := range c.Columns {
		cols[i] = quote(col)
	}
	key := make([]string, len(c.PK))
	for i, col := range c.PK {
		key[i] = quote(col)
	}

	var where []string
	var args []any
	for _, f := range c.Filters {
		values := slices.Sorted(maps.Keys(allowed[f.Column]))
		args = append(args, values)
		where = append(where, fmt.Sprintf("%s = ANY($%d%s)", quote(f.Column), len(args), arrayTypes[f.kind]))
	}

	var sql strings.Builder
	fmt.Fprintf(&sql, "SELECT %s FROM %s", strings.Join(cols, ", "), pgx.Identifier{c.Schema, c.Table}.Sanitize())
	if len(where) > 0 {
		fmt.Fprintf(&sql, " WHERE %s", strings.Join(where, " AND "))
	}
	fmt.Fprintf(&sql, " ORDER BY %s", strings.Join(key, ", "))
	return sql.String(), args
}

// quote returns name as a quoted SQL identifier.
func quote(name string) string {
	return pgx.Identifier{name}.Sanitize()
}
