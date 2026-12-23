package replication

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

// decoder turns the row data of pgoutput change messages into Go values.
//
// It holds per-connection state: the table definitions received on the
// connection and a pgtype.Map, which caches internally and is not safe for
// concurrent use. Create one decoder per replication connection and use it
// only from the goroutine that reads that connection.
type decoder struct {
	relations relationCache
	types     *pgtype.Map
}

// newDecoder returns a decoder with an empty relation cache and its own
// type map. The type map is created here, not passed in, so that it can never
// be shared between connections.
func newDecoder() *decoder {
	return &decoder{
		relations: newRelationCache(),
		types:     pgtype.NewMap(),
	}
}

// decodeValue converts a column value in text format to a Go value based on
// the column's type OID, e.g. int8 to int64, numeric to pgtype.Numeric and
// arrays to []any.
//
// json and jsonb values are returned unparsed as json.RawMessage, so their
// numbers and key order reach clients exactly as Postgres sent them.
//
// Two results are normalized so that output does not depend on the host:
//
//   - time.Time values are converted to UTC (pgtype returns local time)
//   - UUIDs are returned in their canonical text form instead of [16]byte
//
// Types unknown to pgtype, such as enums, domains and extension types whose
// OIDs are assigned at runtime, are returned as their text representation.
//
// TODO: elements of arrays (e.g. timestamptz[], uuid[], jsonb[]) are not
// normalized.
func (d *decoder) decodeValue(oid uint32, data []byte) (any, error) {
	switch oid {
	case pgtype.JSONOID, pgtype.JSONBOID:
		// The text is already valid JSON. Decoding it would turn numbers into
		// float64 (losing precision) and reorder keys. data is copied because
		// the result outlives the caller's buffer.
		return json.RawMessage(bytes.Clone(data)), nil
	}

	typ, ok := d.types.TypeForOID(oid)
	if !ok {
		return string(data), nil
	}

	val, err := typ.Codec.DecodeValue(d.types, oid, pgtype.TextFormatCode, data)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", typ.Name, err)
	}

	switch v := val.(type) {
	case time.Time:
		val = v.UTC()
	case [16]byte:
		val = pgtype.UUID{Bytes: v, Valid: true}.String()
	}
	return val, nil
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
//   - the decoded Go value otherwise (see decodeValue)
//
// A nil tuple (e.g. an UPDATE without an old row) yields a nil map.
func (d *decoder) columnValues(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (map[string]any, error) {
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
			val, err := d.decodeValue(col.DataType, data.Data)
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", tableName(rel), col.Name, err)
			}
			values[col.Name] = val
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
func (d *decoder) oldValues(rel *pglogrepl.RelationMessage, tupleType uint8, tuple *pglogrepl.TupleData) (map[string]any, error) {
	values, err := d.columnValues(rel, tuple)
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
