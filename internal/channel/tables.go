package channel

import (
	"errors"
	"fmt"
	"slices"
)

// Table is what the database says about a channel's table.
type Table struct {
	PK []string // primary key columns, in key order
	// ReplicaIdentity is the table's replica identity, which decides the
	// old values PostgreSQL sends for updates and deletes: "default" (the
	// primary key), "full" (every column), "index" or "nothing".
	ReplicaIdentity string
	Types           map[string]string // column type names by column, as in pg_type.typname
	// OutOfLine holds the columns whose values PostgreSQL may store out of
	// line (TOAST): those with a storage mode other than plain.
	OutOfLine map[string]bool
}

// filterKinds are the column types filters support, and how their values
// compare.
var filterKinds = map[string]valueKind{
	"int2":    kindInt,
	"int4":    kindInt,
	"int8":    kindInt,
	"text":    kindText,
	"varchar": kindText,
	"uuid":    kindUUID,
}

// WithTables returns a copy of s completed with what the database says
// about each channel's table, given in tables by schema.table. s is not
// modified.
//
// Events identify rows by their primary key, so each table needs one, its
// replica identity must send it for deletes, and each channel's columns
// must include it. A filter column must be of a type in filterKinds and,
// unless the replica identity is "full", part of the primary key: an update
// that moves a row out of a client's filter is only seen if PostgreSQL
// sends the column's old value.
//
// PostgreSQL leaves a value stored out of line out of an update that does
// not change it. A client keeps the value it has, but a client the update
// moves the row to has none, so a filtered channel's columns outside the
// key must not be stored out of line, unless the replica identity is
// "full": the old row then holds the value. Every problem found is
// reported, not only the first.
func (s *Set) WithTables(tables map[string]Table) (*Set, error) {
	out := &Set{
		byName:  make(map[string]*Channel, len(s.byName)),
		byTable: make(map[string][]*Channel, len(s.byTable)),
		names:   s.names,
	}
	var errs []error
	for _, name := range s.names {
		c := *s.byName[name] // a copy: s is left unchanged
		c.Filters = slices.Clone(c.Filters)
		t, ok := tables[c.QualifiedTable()]
		if !ok {
			errs = append(errs, fmt.Errorf("channel %q: table %s not found", name, c.QualifiedTable()))
			continue
		}
		errs = append(errs, c.setTable(t)...)
		out.byName[name] = &c
		out.byTable[c.QualifiedTable()] = append(out.byTable[c.QualifiedTable()], &c)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return out, nil
}

// setTable completes c with t, and returns the problems found.
func (c *Channel) setTable(t Table) []error {
	var errs []error
	switch t.ReplicaIdentity {
	case "default", "full":
	default:
		errs = append(errs, fmt.Errorf("channel %q: table %s has REPLICA IDENTITY %s, so deletes would not carry the primary key; use DEFAULT or FULL",
			c.Name, c.QualifiedTable(), t.ReplicaIdentity))
	}

	c.PK = t.PK
	if len(c.PK) == 0 {
		errs = append(errs, fmt.Errorf("channel %q: table %s has no primary key; events identify rows by it", c.Name, c.QualifiedTable()))
	}
	for _, col := range c.PK {
		if !c.columns[col] {
			errs = append(errs, fmt.Errorf("channel %q: columns must include the primary key column %q", c.Name, col))
		}
	}

	for i := range c.Filters {
		f := &c.Filters[i]
		typ, ok := t.Types[f.Column]
		if !ok {
			errs = append(errs, fmt.Errorf("channel %q: filter column %q of %s does not exist", c.Name, f.Column, c.QualifiedTable()))
			continue
		}
		if f.kind, ok = filterKinds[typ]; !ok {
			errs = append(errs, fmt.Errorf("channel %q: cannot filter on column %q of type %s; filter columns must be int2, int4, int8, text, varchar or uuid",
				c.Name, f.Column, typ))
		}
		if t.ReplicaIdentity == "default" && !slices.Contains(c.PK, f.Column) {
			errs = append(errs, fmt.Errorf("channel %q: filter column %q is not in the primary key of %s, so updates moving rows out of the filter would go unseen; filter on a key column, or use REPLICA IDENTITY FULL",
				c.Name, f.Column, c.QualifiedTable()))
		}
	}
	if len(c.Filters) > 0 && t.ReplicaIdentity == "default" {
		for _, col := range c.Columns {
			if t.OutOfLine[col] && !slices.Contains(c.PK, col) {
				errs = append(errs, fmt.Errorf("channel %q: column %q of %s may be stored out of line (TOAST), and an update moving a row into a client's filter would then not carry it; use REPLICA IDENTITY FULL, leave the column out, or ALTER COLUMN ... SET STORAGE PLAIN",
					c.Name, col, c.QualifiedTable()))
			}
		}
	}
	return errs
}
