package sse

import (
	"strconv"
	"strings"

	"github.com/gnana997/pgcurrent/internal/change"
)

// position is where a client is in the stream: after every change of the
// transactions committed at or before lsn, or, if partial, part way
// through the transaction committed at lsn, after the change it received
// numbered index, counting from 0.
//
// Event IDs give positions, followed by the fingerprint of the client's
// request, which a client must make again to resume from one:
//
//	0/1A2B3C8:2.5f3e9a01   after change 2 of the transaction at 0/1A2B3C8
//	0/1A2B3C8.5f3e9a01     after every transaction up to 0/1A2B3C8
type position struct {
	lsn     change.LSN
	index   int
	partial bool
}

// id returns the event ID of p, for a request with fingerprint.
func (p position) id(fingerprint string) string {
	if p.partial {
		return p.lsn.String() + ":" + strconv.Itoa(p.index) + "." + fingerprint
	}
	return p.lsn.String() + "." + fingerprint
}

// after returns the position after which the client needs every
// transaction: for a partial position, it needs the rest of the
// transaction at lsn too.
func (p position) after() uint64 {
	if p.partial {
		return uint64(p.lsn) - 1
	}
	return uint64(p.lsn)
}

// parseEventID returns the position of id, an event ID, and whether a
// client with a request of fingerprint can resume from it.
func parseEventID(id, fingerprint string) (position, bool) {
	body, fp, ok := cutLast(id, ".")
	if !ok || fp != fingerprint {
		return position{}, false
	}
	var p position
	lsn, index, partial := strings.Cut(body, ":")
	if err := p.lsn.UnmarshalText([]byte(lsn)); err != nil {
		return position{}, false
	}
	if partial {
		n, err := strconv.Atoi(index)
		if err != nil {
			return position{}, false
		}
		p.index, p.partial = n, true
	}
	return p, true
}

// cutLast is strings.Cut at the last sep.
func cutLast(s, sep string) (before, after string, found bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+len(sep):], true
}
