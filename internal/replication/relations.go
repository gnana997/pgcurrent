package replication

import (
	"fmt"

	"github.com/jackc/pglogrepl"
)

// relationCache holds the table definitions (Relation messages) received on
// a single replication connection, keyed by relation OID.
//
// The server sends a Relation message before the first change to a table in
// a replication session and again whenever the table's definition changes.
// The cache must therefore live exactly as long as the connection: a new
// connection starts with an empty cache.
//
// Messages returned by pglogrepl.Parse own their memory, so storing them is
// safe. The raw WAL data they are parsed from points into a pgx read buffer
// that is reused by the next receive and must never be retained.
type relationCache map[uint32]*pglogrepl.RelationMessage

// newRelationCache returns an empty cache.
func newRelationCache() relationCache {
	return make(relationCache)
}

// put stores rel, replacing any previous definition with the same ID.
func (c relationCache) put(rel *pglogrepl.RelationMessage) {
	c[rel.RelationID] = rel
}

// relation returns the definition for id. It fails if no Relation message
// for id has been received on this connection, which indicates a protocol
// error.
func (c relationCache) relation(id uint32) (*pglogrepl.RelationMessage, error) {
	rel, ok := c[id]
	if !ok {
		return nil, fmt.Errorf("unknown relation %d: no Relation message received", id)
	}
	return rel, nil
}

// tableName returns the schema-qualified name of rel, e.g. "public.orders".
func tableName(rel *pglogrepl.RelationMessage) string {
	return rel.Namespace + "." + rel.RelationName
}

// unchangedToast marks a column whose value was not sent because it is a
// TOASTed (large, out-of-line) value that the change did not modify.
type unchangedToast struct{}

func (unchangedToast) String() string { return "<unchanged>" }

// unchanged is the value columnValues reports for unchanged TOAST columns.
var unchanged = unchangedToast{}

// columnValues maps each column of rel to its value in tuple:
//
//   - nil for SQL NULL
//   - unchanged for an unchanged TOAST value
//   - the value's text representation otherwise
//
// A nil tuple (e.g. an UPDATE without an old row) yields a nil map.
func columnValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (map[string]any, error) {
	if tuple == nil {
		return nil, nil
	}
	if len(tuple.Columns) != len(rel.Columns) {
		return nil, fmt.Errorf("%s: tuple has %d columns, relation has %d",
			tableName(rel), len(tuple.Columns), len(rel.Columns))
	}

	values := make(map[string]any, len(rel.Columns))
	for i, col := range rel.Columns {
		data := tuple.Columns[i]
		switch data.DataType {
		case pglogrepl.TupleDataTypeNull:
			values[col.Name] = nil
		case pglogrepl.TupleDataTypeToast:
			values[col.Name] = unchanged
		case pglogrepl.TupleDataTypeText:
			values[col.Name] = string(data.Data)
		default:
			// Binary format is only sent when requested with the "binary"
			// plugin option, which pgcurrent does not use.
			return nil, fmt.Errorf("%s.%s: unsupported tuple data type %q",
				tableName(rel), col.Name, data.DataType)
		}
	}
	return values, nil
}

// keyTupleType is the old-row tuple type ('K') sent for UPDATE and DELETE
// when the table's replica identity is DEFAULT or USING INDEX.
const keyTupleType = pglogrepl.UpdateMessageTupleTypeKey // == DeleteMessageTupleTypeKey

// columnFlagKey marks a Relation column as part of the replica identity key.
const columnFlagKey = 1

// oldValues decodes the old-row tuple of an UPDATE or DELETE.
//
// For a key tuple ('K'), only replica identity columns carry data; the other
// columns are sent as NULL placeholders rather than real NULLs, so they are
// omitted. For a full old row ('O', REPLICA IDENTITY FULL) every column is
// returned.
func oldValues(rel *pglogrepl.RelationMessage, tupleType uint8, tuple *pglogrepl.TupleData) (map[string]any, error) {
	values, err := columnValues(rel, tuple)
	if err != nil || values == nil || tupleType != keyTupleType {
		return values, err
	}
	for _, col := range rel.Columns {
		if col.Flags&columnFlagKey == 0 {
			delete(values, col.Name)
		}
	}
	return values, nil
}
