package channel

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// publishedTable is what Check needs to know about a published table.
type publishedTable struct {
	columns []string // published columns
	pk      []string // primary key columns, in key order
	// replicaIdentity is pg_class.relreplident: 'd' (default: the primary
	// key), 'f' (full: every column), 'i' (an index) or 'n' (nothing).
	replicaIdentity string
}

// Check verifies the channels against the database and returns a copy of s
// with each table's primary key (see Set.WithKeys). Each channel's table
// must be in the publication with a primary key and a replica identity that
// includes it, and each of the channel's columns must be published. Every
// problem found is reported, not only the first.
func Check(ctx context.Context, conn *pgx.Conn, publication string, s *Set) (*Set, error) {
	var exists bool
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, publication).Scan(&exists)
	if err != nil {
		return nil, fmt.Errorf("check publication: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("publication %q does not exist; create it with CREATE PUBLICATION", publication)
	}

	tables, err := publishedTables(ctx, conn, publication)
	if err != nil {
		return nil, fmt.Errorf("check publication tables: %w", err)
	}

	var errs []error
	keys := make(map[string][]string)
	for _, c := range s.Channels() {
		t, ok := tables[c.QualifiedTable()]
		if !ok {
			errs = append(errs, fmt.Errorf("channel %q: table %s is not in publication %q", c.Name, c.QualifiedTable(), publication))
			continue
		}
		for _, col := range c.Columns {
			if !slices.Contains(t.columns, col) {
				errs = append(errs, fmt.Errorf("channel %q: column %q of %s does not exist or is not published", c.Name, col, c.QualifiedTable()))
			}
		}
		// A delete carries only the replica identity's columns, so they
		// must include the primary key.
		switch t.replicaIdentity {
		case "n", "i":
			errs = append(errs, fmt.Errorf("channel %q: table %s has REPLICA IDENTITY %s, so deletes would not carry the primary key; use DEFAULT or FULL",
				c.Name, c.QualifiedTable(), map[string]string{"n": "NOTHING", "i": "USING INDEX"}[t.replicaIdentity]))
		}
		keys[c.QualifiedTable()] = t.pk
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return s.WithKeys(keys)
}

// publishedTables returns the publication's tables by schema.table.
func publishedTables(ctx context.Context, conn *pgx.Conn, publication string) (map[string]publishedTable, error) {
	// attnames lists the published columns: all of the table's columns, or
	// those in the publication's column list. The primary key's columns
	// come from its index, in key order.
	rows, err := conn.Query(ctx, `
		SELECT pt.schemaname, pt.tablename, pt.attnames, c.relreplident::text,
		       ARRAY(SELECT a.attname
		             FROM pg_index i
		             CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n)
		             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		             WHERE i.indrelid = c.oid AND i.indisprimary
		             ORDER BY k.n)
		FROM pg_publication_tables pt
		JOIN pg_namespace ns ON ns.nspname = pt.schemaname
		JOIN pg_class c ON c.relnamespace = ns.oid AND c.relname = pt.tablename
		WHERE pt.pubname = $1`, publication)
	if err != nil {
		return nil, err
	}
	tables := make(map[string]publishedTable)
	var schema, table, identity string
	var columns, pk []string
	_, err = pgx.ForEachRow(rows, []any{&schema, &table, &columns, &identity, &pk}, func() error {
		tables[schema+"."+table] = publishedTable{
			columns:         slices.Clone(columns),
			pk:              slices.Clone(pk),
			replicaIdentity: identity,
		}
		return nil
	})
	return tables, err
}
