package channel

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// publishedTable is what Check finds out about a published table.
type publishedTable struct {
	columns []string // published columns
	// usable and readable are whether the role connected may use the
	// table's schema and select from the table, as reading a new client's
	// first rows needs.
	usable, readable bool
	Table
}

// replicaIdentities names the values of pg_class.relreplident.
var replicaIdentities = map[string]string{"d": "default", "f": "full", "i": "index", "n": "nothing"}

// Check verifies the channels against the database, and returns a copy of
// s completed with what the database says about their tables (see
// Set.WithTables). Each channel's table must be in the publication and
// readable by the role conn is connected as, and each of its columns and
// filter columns must be published. Every problem found is reported, not
// only the first.
func Check(ctx context.Context, conn *pgx.Conn, publication string, s *Set) (*Set, error) {
	var exists bool
	var role string
	err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1), current_user`, publication).Scan(&exists, &role)
	if err != nil {
		return nil, fmt.Errorf("check publication: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("publication %q does not exist; create it with CREATE PUBLICATION", publication)
	}

	published, err := publishedTables(ctx, conn, publication)
	if err != nil {
		return nil, fmt.Errorf("check publication tables: %w", err)
	}

	var errs []error
	tables := make(map[string]Table)
	for _, c := range s.Channels() {
		t, ok := published[c.QualifiedTable()]
		if !ok {
			errs = append(errs, fmt.Errorf("channel %q: table %s is not in publication %q", c.Name, c.QualifiedTable(), publication))
			continue
		}
		if !t.usable {
			errs = append(errs, fmt.Errorf("channel %q: role %q cannot use schema %q of %s; grant it with GRANT USAGE ON SCHEMA %s TO %s",
				c.Name, role, c.Schema, c.QualifiedTable(), pgx.Identifier{c.Schema}.Sanitize(), pgx.Identifier{role}.Sanitize()))
		}
		if !t.readable {
			errs = append(errs, fmt.Errorf("channel %q: role %q cannot read %s; grant it with GRANT SELECT ON %s TO %s",
				c.Name, role, c.QualifiedTable(), pgx.Identifier{c.Schema, c.Table}.Sanitize(), pgx.Identifier{role}.Sanitize()))
		}
		for _, col := range c.Columns {
			if !slices.Contains(t.columns, col) {
				errs = append(errs, fmt.Errorf("channel %q: column %q of %s does not exist or is not published", c.Name, col, c.QualifiedTable()))
			}
		}
		for _, f := range c.Filters {
			if !slices.Contains(t.columns, f.Column) {
				errs = append(errs, fmt.Errorf("channel %q: filter column %q of %s does not exist or is not published", c.Name, f.Column, c.QualifiedTable()))
			}
		}
		tables[c.QualifiedTable()] = t.Table
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return s.WithTables(tables)
}

// publishedTables returns the publication's tables by schema.table.
func publishedTables(ctx context.Context, conn *pgx.Conn, publication string) (map[string]publishedTable, error) {
	// attnames lists the published columns: all of the table's columns, or
	// those in the publication's column list. The primary key's columns
	// come from its index, in key order. Column names, types and whether
	// values may be stored out of line are arrays in the same order.
	rows, err := conn.Query(ctx, `
		SELECT pt.schemaname, pt.tablename, pt.attnames, c.relreplident::text,
		       has_schema_privilege(ns.oid, 'USAGE'), has_table_privilege(c.oid, 'SELECT'),
		       ARRAY(SELECT a.attname
		             FROM pg_index i
		             CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n)
		             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		             WHERE i.indrelid = c.oid AND i.indisprimary
		             ORDER BY k.n),
		       ARRAY(SELECT a.attname FROM pg_attribute a
		             WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		             ORDER BY a.attnum),
		       ARRAY(SELECT t.typname::text FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
		             WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		             ORDER BY a.attnum),
		       ARRAY(SELECT a.attstorage <> 'p' FROM pg_attribute a
		             WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		             ORDER BY a.attnum)
		FROM pg_publication_tables pt
		JOIN pg_namespace ns ON ns.nspname = pt.schemaname
		JOIN pg_class c ON c.relnamespace = ns.oid AND c.relname = pt.tablename
		WHERE pt.pubname = $1`, publication)
	if err != nil {
		return nil, err
	}
	tables := make(map[string]publishedTable)
	var schema, table, identity string
	var usable, readable bool
	var published, pk, names, types []string
	var outOfLine []bool
	_, err = pgx.ForEachRow(rows, []any{&schema, &table, &published, &identity, &usable, &readable, &pk, &names, &types, &outOfLine}, func() error {
		if len(names) != len(types) || len(names) != len(outOfLine) {
			return fmt.Errorf("table %s.%s: %d column names, %d types, %d storage modes", schema, table, len(names), len(types), len(outOfLine))
		}
		t := publishedTable{
			columns:  slices.Clone(published),
			usable:   usable,
			readable: readable,
			Table: Table{
				PK:              slices.Clone(pk),
				ReplicaIdentity: replicaIdentities[identity],
				Types:           make(map[string]string, len(names)),
				OutOfLine:       make(map[string]bool),
			},
		}
		for i, name := range names {
			t.Types[name] = types[i]
			if outOfLine[i] {
				t.OutOfLine[name] = true
			}
		}
		tables[schema+"."+table] = t
		return nil
	})
	return tables, err
}
