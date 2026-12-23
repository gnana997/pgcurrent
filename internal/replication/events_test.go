package replication

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

// usersRelation is a second table, for messages that span several relations.
func usersRelation() *pglogrepl.RelationMessage {
	return testRelation(2, "users", col("id", pgtype.Int8OID))
}

// Expected events are compared as JSON, the form clients receive. Struct
// fields are encoded in declaration order and map keys sorted, so the output
// is deterministic. Comparing JSON also treats nil and empty slices and maps
// the same way the output does, which reflect.DeepEqual does not.
func TestEvents(t *testing.T) {
	t.Parallel()

	// Old-row placeholder for a key tuple: only the key (id) carries data.
	keyTuple := tuple(text("7"), null(), null(), null())

	tests := []struct {
		name    string
		msg     pglogrepl.Message
		want    []string // one JSON document per event
		wantErr string
	}{
		{
			name: "relation produces no events",
			msg:  ordersRelation(),
		},
		{
			name: "begin produces no events",
			msg:  &pglogrepl.BeginMessage{Xid: 1},
		},
		{
			name: "insert",
			msg: &pglogrepl.InsertMessage{RelationID: 1,
				Tuple: tuple(text("7"), text("book"), text("pending"), null())},
			want: []string{`{"op":"insert","schema":"public","table":"orders","new":{"id":"7","item":"book","note":null,"status":"pending"}}`},
		},
		{
			name: "update without old row",
			msg: &pglogrepl.UpdateMessage{RelationID: 1,
				NewTuple: tuple(text("7"), text("book"), text("shipped"), null())},
			want: []string{`{"op":"update","schema":"public","table":"orders","new":{"id":"7","item":"book","note":null,"status":"shipped"}}`},
		},
		{
			name: "update with unchanged TOAST column",
			msg: &pglogrepl.UpdateMessage{RelationID: 1,
				NewTuple: tuple(text("7"), text("book"), text("shipped"), toast())},
			want: []string{`{"op":"update","schema":"public","table":"orders","new":{"id":"7","item":"book","status":"shipped"},"unchanged":["note"]}`},
		},
		{
			name: "unchanged columns are listed in column order",
			msg: &pglogrepl.UpdateMessage{RelationID: 1,
				NewTuple: tuple(text("7"), toast(), text("shipped"), toast())},
			want: []string{`{"op":"update","schema":"public","table":"orders","new":{"id":"7","status":"shipped"},"unchanged":["item","note"]}`},
		},
		{
			name: "update of key columns has old key only",
			msg: &pglogrepl.UpdateMessage{RelationID: 1,
				OldTupleType: pglogrepl.UpdateMessageTupleTypeKey, OldTuple: keyTuple,
				NewTuple: tuple(text("8"), text("book"), text("shipped"), null())},
			want: []string{`{"op":"update","schema":"public","table":"orders","new":{"id":"8","item":"book","note":null,"status":"shipped"},"old":{"id":"7"}}`},
		},
		{
			name: "update with replica identity full has whole old row",
			msg: &pglogrepl.UpdateMessage{RelationID: 1,
				OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
				OldTuple:     tuple(text("7"), text("book"), text("pending"), null()),
				NewTuple:     tuple(text("7"), text("book"), text("shipped"), null())},
			want: []string{`{"op":"update","schema":"public","table":"orders","new":{"id":"7","item":"book","note":null,"status":"shipped"},"old":{"id":"7","item":"book","note":null,"status":"pending"}}`},
		},
		{
			name: "delete has old key only",
			msg: &pglogrepl.DeleteMessage{RelationID: 1,
				OldTupleType: pglogrepl.DeleteMessageTupleTypeKey, OldTuple: keyTuple},
			want: []string{`{"op":"delete","schema":"public","table":"orders","old":{"id":"7"}}`},
		},
		{
			name: "delete with replica identity full has whole old row",
			msg: &pglogrepl.DeleteMessage{RelationID: 1,
				OldTupleType: pglogrepl.DeleteMessageTupleTypeOld,
				OldTuple:     tuple(text("7"), text("book"), text("pending"), null())},
			want: []string{`{"op":"delete","schema":"public","table":"orders","old":{"id":"7","item":"book","note":null,"status":"pending"}}`},
		},
		{
			name: "truncate produces one event per table in message order",
			msg:  &pglogrepl.TruncateMessage{RelationNum: 2, RelationIDs: []uint32{2, 1}},
			want: []string{
				`{"op":"truncate","schema":"public","table":"users"}`,
				`{"op":"truncate","schema":"public","table":"orders"}`,
			},
		},
		{
			name:    "insert into unknown relation",
			msg:     &pglogrepl.InsertMessage{RelationID: 99, Tuple: tuple(text("7"))},
			wantErr: "insert: unknown relation 99",
		},
		{
			name:    "truncate with an unknown relation returns no partial events",
			msg:     &pglogrepl.TruncateMessage{RelationNum: 2, RelationIDs: []uint32{1, 99}},
			wantErr: "truncate: unknown relation 99",
		},
		{
			name: "invalid value",
			msg: &pglogrepl.InsertMessage{RelationID: 1,
				Tuple: tuple(text("not-a-number"), text("book"), text("pending"), null())},
			wantErr: "insert: public.orders.id: decode int8",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Relations are stored through events itself, so a broken
			// Relation case fails every test.
			dec := newDecoder()
			for _, rel := range []*pglogrepl.RelationMessage{ordersRelation(), usersRelation()} {
				if _, err := dec.events(rel); err != nil {
					t.Fatalf("store relation: %v", err)
				}
			}

			events, err := dec.events(tt.msg)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("events() error = %v, want it to contain %q", err, tt.wantErr)
				}
				if events != nil {
					t.Errorf("events() returned %d events alongside an error, want none", len(events))
				}
				return
			}
			if err != nil {
				t.Fatalf("events() error = %v", err)
			}

			got := eventsJSON(t, events)
			if !slices.Equal(got, tt.want) {
				t.Errorf("events() =\n  %s\nwant\n  %s",
					strings.Join(got, "\n  "), strings.Join(tt.want, "\n  "))
			}
		})
	}
}

// eventsJSON encodes each event as clients receive it.
func eventsJSON(t *testing.T, events []change.Event) []string {
	t.Helper()

	var out []string
	for _, ev := range events {
		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("encode event: %v", err)
		}
		out = append(out, string(b))
	}
	return out
}
