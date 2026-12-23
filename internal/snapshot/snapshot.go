// Package snapshot decides which changes a Postgres snapshot already
// contains. A query's snapshot sees exactly the transactions that had
// committed when it was taken, so a change on the replication stream is in
// a snapshot's rows if and only if the snapshot sees its transaction.
package snapshot

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Snapshot is a Postgres snapshot, as pg_current_snapshot() reports it, with
// 64-bit transaction IDs. It sees the committed transactions below Xmax that
// are not in Xip, the transactions still running when it was taken.
type Snapshot struct {
	Xmin uint64   // every transaction below Xmin had finished
	Xmax uint64   // no transaction at or above Xmax had finished
	Xip  []uint64 // the transactions in [Xmin, Xmax) still running, ascending
}

// Parse reads a snapshot in pg_snapshot's text form, "xmin:xmax:xip,...",
// such as "2212:2214:2212", or "2207:2207:" when no listed transaction was
// running.
func Parse(text string) (Snapshot, error) {
	fields := strings.Split(text, ":")
	if len(fields) != 3 {
		return Snapshot{}, fmt.Errorf("snapshot %q: want xmin:xmax:xip", text)
	}
	xmin, err1 := strconv.ParseUint(fields[0], 10, 64)
	xmax, err2 := strconv.ParseUint(fields[1], 10, 64)
	if err := errors.Join(err1, err2); err != nil {
		return Snapshot{}, fmt.Errorf("snapshot %q: %w", text, err)
	}
	if xmin > xmax {
		return Snapshot{}, fmt.Errorf("snapshot %q: xmin is above xmax", text)
	}
	s := Snapshot{Xmin: xmin, Xmax: xmax}
	if fields[2] != "" {
		for f := range strings.SplitSeq(fields[2], ",") {
			xid, err := strconv.ParseUint(f, 10, 64)
			if err != nil {
				return Snapshot{}, fmt.Errorf("snapshot %q: %w", text, err)
			}
			if xid < xmin || xid >= xmax {
				return Snapshot{}, fmt.Errorf("snapshot %q: running transaction %d is outside [xmin, xmax)", text, xid)
			}
			s.Xip = append(s.Xip, xid)
		}
		slices.Sort(s.Xip)
		s.Xip = slices.Compact(s.Xip)
	}
	return s, nil
}

// String returns s in pg_snapshot's text form.
func (s Snapshot) String() string {
	xip := make([]string, len(s.Xip))
	for i, x := range s.Xip {
		xip[i] = strconv.FormatUint(x, 10)
	}
	return fmt.Sprintf("%d:%d:%s", s.Xmin, s.Xmax, strings.Join(xip, ","))
}

// Sees reports whether s sees the changes of transaction xid, which must
// have committed, as every transaction on the replication stream has. If it
// does, a query using s already returned them.
func (s Snapshot) Sees(xid uint64) bool {
	if xid >= s.Xmax {
		return false // committed after s was taken
	}
	if xid < s.Xmin {
		return true
	}
	_, running := slices.BinarySearch(s.Xip, xid)
	return !running
}

// Widen returns the 64-bit ID of the transaction whose 32-bit ID is xid, as
// the replication stream reports it. Postgres counts 32-bit IDs in epochs:
// the 64-bit ID is epoch<<32 | xid. Widen picks the epoch that puts the
// transaction nearest Xmax, which is right for any transaction less than
// 2^31 IDs from it: Postgres never lets a transaction that old still be
// running, and a later one is beyond Xmax either way.
func (s Snapshot) Widen(xid uint32) uint64 {
	// The distance from Xmax's low 32 bits to xid, taken the short way
	// round: negative if xid is just before Xmax, positive if after.
	distance := int64(int32(xid - uint32(s.Xmax)))
	full := int64(s.Xmax) + distance
	if full < 0 {
		// Before the first epoch, so it cannot be an earlier transaction:
		// it is a later one, more than 2^31 IDs after Xmax.
		full += 1 << 32
	}
	return uint64(full)
}
