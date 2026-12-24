package snapshot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/gnana997/pgcurrent/internal/change"
	"github.com/gnana997/pgcurrent/internal/replication"
)

// TestCutMatchesStream takes snapshots while concurrent writers commit, and
// checks that, for every transaction the replication stream delivers,
// Contains agrees with whether the snapshot's query returned its row. Some
// writers hold their transactions open across snapshots, and some commit
// with synchronous_commit off, so transactions become visible before their
// commit records are written.
func TestCutMatchesStream(t *testing.T) {
	dsn := os.Getenv("PGCURRENT_TEST_DB")
	if dsn == "" {
		t.Skip("PGCURRENT_TEST_DB not set; skipping integration test")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	connect := func() *pgx.Conn {
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}

	// A table and publication of its own.
	name := fmt.Sprintf("cut_test_%d", time.Now().UnixNano())
	admin := connect()
	for _, stmt := range []string{
		"CREATE TABLE " + name + " (id int PRIMARY KEY)",
		"CREATE PUBLICATION " + name + " FOR TABLE " + name,
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP PUBLICATION " + name, "DROP TABLE " + name} {
			if _, err := admin.Exec(context.Background(), stmt); err != nil {
				t.Errorf("%s: %v", stmt, err)
			}
		}
	})

	// Every streamed insert, by row ID.
	type commit struct {
		xid uint32
		lsn change.LSN
	}
	var mu sync.Mutex
	streamed := map[int]commit{}
	txs := make(chan *change.Transaction)
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- replication.Stream(ctx, slog.New(slog.DiscardHandler), replication.Config{
			DatabaseURL: dsn,
			SlotName:    name,
			Temporary:   true,
			Publication: name,
		}, txs)
	}()
	go func() {
		for tx := range txs {
			mu.Lock()
			for _, e := range tx.Events {
				streamed[int(e.New["id"].(int32))] = commit{tx.XID, tx.LSN}
			}
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-streamDone; !errors.Is(err, context.Canceled) {
			t.Errorf("stream: %v", err)
		}
	})

	var nextID atomic.Int64
	insert := func(conn *pgx.Conn) int {
		id := int(nextID.Add(1))
		if _, err := conn.Exec(ctx, "INSERT INTO "+name+" VALUES ($1)", id); err != nil && ctx.Err() == nil {
			t.Errorf("insert: %v", err)
		}
		return id
	}
	// waitStreamed inserts a row and waits until the stream delivers it:
	// then every transaction that committed before it has been delivered.
	waitStreamed := func() {
		conn := connect()
		deadline := time.Now().Add(15 * time.Second)
		for id := insert(conn); ; time.Sleep(20 * time.Millisecond) {
			mu.Lock()
			_, ok := streamed[id]
			mu.Unlock()
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the stream delivered nothing within 15s")
			}
			// Rows committed before the slot existed are never streamed.
			id = insert(conn)
		}
	}
	waitStreamed()

	// Writers: each commits single-row transactions, some held open for a
	// while, until stopped.
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for w := range 6 {
		conn := connect()
		if w%2 == 1 {
			if _, err := conn.Exec(ctx, "SET synchronous_commit = off"); err != nil {
				t.Fatal(err)
			}
		}
		writers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				tx, err := conn.Begin(ctx)
				if err != nil {
					t.Errorf("begin: %v", err)
					return
				}
				id := int(nextID.Add(1))
				if _, err := tx.Exec(ctx, "INSERT INTO "+name+" VALUES ($1)", id); err != nil {
					t.Errorf("insert: %v", err)
					return
				}
				time.Sleep(time.Duration(rand.IntN(15)) * time.Millisecond)
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("commit: %v", err)
					return
				}
			}
		})
	}

	// Snapshots, taken while the writers run.
	type taken struct {
		cut  Cut
		rows map[int]bool
	}
	var cuts []taken
	reader := connect()
	for range 20 {
		time.Sleep(time.Duration(10+rand.IntN(40)) * time.Millisecond)
		tx, cut, err := Begin(ctx, reader, []pgx.Identifier{{name}})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := tx.Query(ctx, "SELECT id FROM "+name)
		if err != nil {
			t.Fatal(err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		got := taken{cut, map[int]bool{}}
		for _, id := range ids {
			got.rows[int(id)] = true
		}
		cuts = append(cuts, got)
	}
	close(stop)
	writers.Wait()
	waitStreamed()

	mu.Lock()
	defer mu.Unlock()
	var skipped, beforeCut, afterCut int
	for _, c := range cuts {
		for id, tx := range streamed {
			contains := c.cut.Contains(tx.xid, tx.lsn)
			if contains != c.rows[id] {
				t.Errorf("cut %s at %s: row %d, committed by transaction %d at %s: Contains = %v, but the snapshot's query returned it: %v",
					c.cut.Snapshot, c.cut.LSN, id, tx.xid, tx.lsn, contains, c.rows[id])
			}
			switch {
			case contains:
				skipped++
			case tx.lsn < c.cut.LSN:
				beforeCut++
			default:
				afterCut++
			}
		}
	}
	t.Logf("%d cuts over %d transactions: %d already in the snapshot, %d not though committed before the cut, %d after the cut",
		len(cuts), len(streamed), skipped, beforeCut, afterCut)
	if skipped == 0 || afterCut == 0 {
		t.Error("the cuts did not divide the stream; the test checked nothing")
	}
}
