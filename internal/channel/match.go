package channel

import (
	"encoding/binary"
	"encoding/hex"
	"hash/fnv"
	"maps"
	"slices"

	"github.com/gnana997/pgcurrent/internal/change"
)

// Match returns b as a subscriber with req receives it, the same as from
// an Index, or nil if b has no changes for it. It is for batches the
// subscriber did not receive from an Index, such as those it missed.
func (s *Set) Match(b *Batch, req Request) *Batch {
	var changes []Change
	for _, ch := range b.Changes {
		a, ok := req[ch.Channel]
		if !ok {
			continue
		}
		c := s.byName[ch.Channel]
		// A truncate removes every row, whatever the filter.
		if len(c.Filters) == 0 || ch.Op == change.Truncate {
			changes = append(changes, ch)
			continue
		}
		if out, ok := ch.forAllowed(c.Filters, a); ok {
			changes = append(changes, out)
		}
	}
	if len(changes) == 0 {
		return nil
	}
	return &Batch{XID: b.XID, LSN: b.LSN, CommitTime: b.CommitTime, Changes: changes, Epoch: b.Epoch}
}

// Fingerprint returns a short text that tells requests in a history apart:
// equal requests in the same epoch (see change.Transaction) have the same
// fingerprint, and others almost never do.
func (r Request) Fingerprint(epoch uint64) string {
	h := fnv.New64a()
	h.Write(binary.BigEndian.AppendUint64(nil, epoch))
	write := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0}) // so that "ab","c" and "a","bc" differ
	}
	for _, name := range slices.Sorted(maps.Keys(r)) {
		write(name)
		for _, column := range slices.Sorted(maps.Keys(r[name])) {
			write(column)
			for _, v := range slices.Sorted(maps.Keys(r[name][column])) {
				write(v)
			}
			h.Write([]byte{1}) // ends the column's values
		}
		h.Write([]byte{2}) // ends the channel
	}
	return hex.EncodeToString(h.Sum(nil))
}
