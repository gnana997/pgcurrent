package change

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLSN(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		lsn  LSN
		text string
	}{
		{0, "0/0"},
		{0x1A2B3C8, "0/1A2B3C8"},
		{0x16_0000_00FF, "16/FF"},
		{1<<64 - 1, "FFFFFFFF/FFFFFFFF"},
	} {
		if got := tc.lsn.String(); got != tc.text {
			t.Errorf("LSN(%#x).String() = %q, want %q", uint64(tc.lsn), got, tc.text)
		}
		var back LSN
		if err := back.UnmarshalText([]byte(tc.text)); err != nil || back != tc.lsn {
			t.Errorf("UnmarshalText(%q) = %#x, %v; want %#x", tc.text, uint64(back), err, uint64(tc.lsn))
		}
	}
	// Lowercase, as some tools write it, reads the same.
	var l LSN
	if err := l.UnmarshalText([]byte("16/ff")); err != nil || l != 0x16_0000_00FF {
		t.Errorf(`UnmarshalText("16/ff") = %#x, %v`, uint64(l), err)
	}

	data, err := json.Marshal(Transaction{LSN: 0x1A2B3C8})
	if err != nil || !strings.Contains(string(data), `"lsn":"0/1A2B3C8"`) {
		t.Errorf("JSON %s, %v; want the LSN as a string", data, err)
	}
}

func TestLSNErrors(t *testing.T) {
	t.Parallel()

	for _, text := range []string{"", "1A2B3C8", "0/", "/0", "0/G", "100000000/0", "0/100000000", "-1/0"} {
		var l LSN
		if err := l.UnmarshalText([]byte(text)); err == nil {
			t.Errorf("UnmarshalText(%q) = %s, want an error", text, l)
		}
	}
}
