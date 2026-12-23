package snapshot

import (
	"slices"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		text string
		want Snapshot
		back string // String's result, if not text
	}{
		{"2212:2214:2212", Snapshot{Xmin: 2212, Xmax: 2214, Xip: []uint64{2212}}, ""},
		{"2207:2207:", Snapshot{Xmin: 2207, Xmax: 2207}, ""},
		{"100:110:104,101,104", Snapshot{Xmin: 100, Xmax: 110, Xip: []uint64{101, 104}}, "100:110:101,104"},
		{"4294967298:4294967300:", Snapshot{Xmin: 1<<32 + 2, Xmax: 1<<32 + 4}, ""},
	} {
		got, err := Parse(tc.text)
		if err != nil {
			t.Errorf("Parse(%q): %v", tc.text, err)
			continue
		}
		if got.Xmin != tc.want.Xmin || got.Xmax != tc.want.Xmax || !slices.Equal(got.Xip, tc.want.Xip) {
			t.Errorf("Parse(%q) = %+v, want %+v", tc.text, got, tc.want)
		}
		back := tc.back
		if back == "" {
			back = tc.text
		}
		if got.String() != back {
			t.Errorf("Parse(%q).String() = %q, want %q", tc.text, got.String(), back)
		}
	}
}

func TestParseErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ text, want string }{
		{"", "want xmin:xmax:xip"},
		{"1:2", "want xmin:xmax:xip"},
		{"1:2:3:4", "want xmin:xmax:xip"},
		{"a:2:", "invalid syntax"},
		{"1:-2:", "invalid syntax"},
		{"5:4:", "xmin is above xmax"},
		{"1:5:2,x", "invalid syntax"},
		{"1:5:2,", "invalid syntax"},
		{"2:5:1", "running transaction 1 is outside [xmin, xmax)"},
		{"2:5:5", "running transaction 5 is outside [xmin, xmax)"},
	} {
		_, err := Parse(tc.text)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Parse(%q) error %v, want one containing %q", tc.text, err, tc.want)
		}
	}
}

func TestSees(t *testing.T) {
	t.Parallel()

	s := Snapshot{Xmin: 100, Xmax: 110, Xip: []uint64{100, 104, 107}}
	for xid, want := range map[uint64]bool{
		3:   true,  // long finished
		99:  true,  // finished just before xmin
		100: false, // running: the first of xip
		101: true,  // finished between running ones
		104: false, // running
		105: true,
		107: false, // running: the last of xip
		109: true,  // finished just before xmax
		110: false, // xmax itself had not finished
		111: false,
	} {
		if got := s.Sees(xid); got != want {
			t.Errorf("Sees(%d) = %v, want %v", xid, got, want)
		}
	}

	// With nothing running, everything below xmax is seen.
	empty := Snapshot{Xmin: 2207, Xmax: 2207}
	if !empty.Sees(2206) || empty.Sees(2207) {
		t.Errorf("%s: Sees(2206), Sees(2207) = %v, %v; want true, false", empty, empty.Sees(2206), empty.Sees(2207))
	}
}

func TestWiden(t *testing.T) {
	t.Parallel()

	const epoch = 1 << 32
	for _, tc := range []struct {
		name string
		xmax uint64
		xid  uint32
		want uint64
	}{
		{"first epoch, before", 2214, 2212, 2212},
		{"first epoch, at", 2214, 2214, 2214},
		{"first epoch, after", 2214, 2300, 2300},
		{"later epoch", 3*epoch + 5000, 4000, 3*epoch + 4000},
		{"before xmax, across the epoch boundary", epoch + 5, epoch - 10, epoch - 10},
		{"after xmax, across the epoch boundary", epoch - 5, 10, epoch + 10},
		{"furthest before", 3*epoch + 1<<31, 0, 3 * epoch},
		{"furthest after", 3 * epoch, 1<<31 - 1, 3*epoch + 1<<31 - 1},
		{"before the first epoch is after", 100, epoch - 50, epoch - 50},
	} {
		s := Snapshot{Xmin: tc.xmax / 2, Xmax: tc.xmax} // Widen goes by Xmax alone
		if got := s.Widen(tc.xid); got != tc.want {
			t.Errorf("%s: xmax %d, Widen(%d) = %d, want %d", tc.name, tc.xmax, tc.xid, got, tc.want)
		}
	}
}
