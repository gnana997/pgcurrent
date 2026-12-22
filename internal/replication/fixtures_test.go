package replication

import "github.com/jackc/pglogrepl"

// Builders for pgoutput messages used across this package's tests.

// enumOID stands in for the OID of a user-defined type (enum, domain,
// extension type). Such OIDs are assigned at runtime and are unknown to
// pgtype, so values of these types are decoded as text.
const enumOID = 99999

// col builds a Relation column with the given name and type OID.
func col(name string, oid uint32) *pglogrepl.RelationMessageColumn {
	return &pglogrepl.RelationMessageColumn{Name: name, DataType: oid}
}

// testRelation builds a Relation message for public.<table>. The first column
// is marked as the replica identity key, like a primary key.
func testRelation(id uint32, table string, cols ...*pglogrepl.RelationMessageColumn) *pglogrepl.RelationMessage {
	if len(cols) > 0 {
		cols[0].Flags = columnFlagKey
	}
	return &pglogrepl.RelationMessage{
		RelationID:   id,
		Namespace:    "public",
		RelationName: table,
		ColumnNum:    uint16(len(cols)),
		Columns:      cols,
	}
}

// Tuple column builders, one per wire data type.

func text(s string) *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Data: []byte(s)}
}

func null() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
}

func toast() *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}
}

func tuple(cols ...*pglogrepl.TupleDataColumn) *pglogrepl.TupleData {
	return &pglogrepl.TupleData{ColumnNum: uint16(len(cols)), Columns: cols}
}
