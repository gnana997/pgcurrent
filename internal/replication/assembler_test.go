package replication

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/jackc/pglogrepl"
)

// commitTime is in a non-UTC zone so the tests can check that the assembler
// normalizes it.
var commitTime = time.Date(2026, 12, 23, 9, 35, 40, 987721000, time.FixedZone("IST", 5*60*60+30*60))

// commitTimeJSON is commitTime as it must appear in the output: in UTC.
const commitTimeJSON = "2026-12-23T04:05:40.987721Z"

func begin(xid uint32, lsn pglogrepl.LSN) *pglogrepl.BeginMessage {
	return &pglogrepl.BeginMessage{Xid: xid, FinalLSN: lsn, CommitTime: commitTime}
}

func commit(lsn pglogrepl.LSN) *pglogrepl.CommitMessage {
	return &pglogrepl.CommitMessage{CommitLSN: lsn, TransactionEndLSN: lsn + 0x30, CommitTime: commitTime}
}

func insertOrder(id string) *pglogrepl.InsertMessage {
	return &pglogrepl.InsertMessage{RelationID: 1,
		Tuple: tuple(text(id), text("book"), text("pending"), null())}
}

// insertOrderJSON is the event produced by insertOrder.
func insertOrderJSON(id string) string {
	return `{"op":"insert","schema":"public","table":"orders","new":{"id":"` + id +
		`","item":"book","note":null,"status":"pending"}}`
}

// txJSON is the expected encoding of a transaction holding the given events.
func txJSON(xid, lsn string, events ...string) string {
	return `{"xid":` + xid + `,"lsn":"` + lsn + `","commit_time":"` + commitTimeJSON +
		`","events":[` + strings.Join(events, ",") + `]}`
}

func TestAssembler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		msgs    []pglogrepl.Message
		want    []string // JSON of each completed transaction, in order
		wantErr string
	}{
		{
			name: "changes are returned together on commit",
			msgs: []pglogrepl.Message{
				ordersRelation(),
				begin(758, 0x1A2B3C8),
				insertOrder("7"),
				insertOrder("8"),
				commit(0x1A2B3C8),
			},
			want: []string{txJSON("758", "0/1A2B3C8", insertOrderJSON("7"), insertOrderJSON("8"))},
		},
		{
			name: "consecutive transactions are separate",
			msgs: []pglogrepl.Message{
				ordersRelation(),
				begin(1, 0x100),
				insertOrder("7"),
				commit(0x100),
				begin(2, 0x200),
				insertOrder("8"),
				commit(0x200),
			},
			want: []string{
				txJSON("1", "0/100", insertOrderJSON("7")),
				txJSON("2", "0/200", insertOrderJSON("8")),
			},
		},
		{
			name: "relation inside a transaction",
			msgs: []pglogrepl.Message{
				begin(758, 0x100),
				ordersRelation(),
				insertOrder("7"),
				commit(0x100),
			},
			want: []string{txJSON("758", "0/100", insertOrderJSON("7"))},
		},
		{
			name: "truncate events belong to the transaction",
			msgs: []pglogrepl.Message{
				ordersRelation(),
				usersRelation(),
				begin(758, 0x100),
				&pglogrepl.TruncateMessage{RelationNum: 2, RelationIDs: []uint32{1, 2}},
				commit(0x100),
			},
			want: []string{txJSON("758", "0/100",
				`{"op":"truncate","schema":"public","table":"orders"}`,
				`{"op":"truncate","schema":"public","table":"users"}`)},
		},
		{
			name: "empty transaction is dropped",
			msgs: []pglogrepl.Message{
				begin(758, 0x100),
				commit(0x100),
			},
		},
		{
			name:    "commit without begin",
			msgs:    []pglogrepl.Message{commit(0x100)},
			wantErr: "COMMIT outside a transaction",
		},
		{
			name: "begin inside a transaction",
			msgs: []pglogrepl.Message{
				begin(1, 0x100),
				begin(2, 0x200),
			},
			wantErr: "BEGIN inside a transaction",
		},
		{
			name: "change outside a transaction",
			msgs: []pglogrepl.Message{
				ordersRelation(),
				insertOrder("7"),
			},
			wantErr: "change outside a transaction",
		},
		{
			name: "decode errors are returned",
			msgs: []pglogrepl.Message{
				begin(758, 0x100),
				insertOrder("7"), // no Relation message for orders
			},
			wantErr: "insert: unknown relation 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asm := &assembler{dec: newDecoder()}
			var txs []*change.Transaction
			var err error
			for _, msg := range tt.msgs {
				var tx *change.Transaction
				tx, err = asm.add(msg)
				if err != nil {
					break
				}
				if tx == nil {
					continue
				}
				if _, ok := msg.(*pglogrepl.CommitMessage); !ok {
					t.Errorf("transaction returned for %T, want only on COMMIT", msg)
				}
				txs = append(txs, tx)
			}

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("add() error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("add() error = %v", err)
			}

			// Transactions are encoded only after every message has been
			// processed, so a transaction modified after being returned (for
			// example by reusing its Events slice) fails the comparison.
			got := make([]string, 0, len(txs))
			for _, tx := range txs {
				b, err := json.Marshal(tx)
				if err != nil {
					t.Fatalf("encode transaction: %v", err)
				}
				got = append(got, string(b))
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("transactions =\n  %s\nwant\n  %s",
					strings.Join(got, "\n  "), strings.Join(tt.want, "\n  "))
			}
		})
	}
}

func TestAssemblerInTransaction(t *testing.T) {
	t.Parallel()

	asm := &assembler{dec: newDecoder()}
	steps := []struct {
		msg  pglogrepl.Message
		want bool
	}{
		{ordersRelation(), false},
		{begin(1, 0x100), true},
		{insertOrder("7"), true},
		{commit(0x100), false},
		{begin(2, 0x200), true}, // an empty transaction is still open until its COMMIT
		{commit(0x200), false},
	}
	for i, step := range steps {
		if _, err := asm.add(step.msg); err != nil {
			t.Fatalf("step %d (%T): %v", i, step.msg, err)
		}
		if got := asm.inTransaction(); got != step.want {
			t.Errorf("after step %d (%T): inTransaction = %t, want %t", i, step.msg, got, step.want)
		}
	}
}
