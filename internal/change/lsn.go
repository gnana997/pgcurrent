package change

import (
	"fmt"
	"strconv"
	"strings"
)

// LSN is a position in the write-ahead log. Positions compare as numbers;
// they encode as Postgres writes them, as in "0/1A2B3C8", in text and JSON.
type LSN uint64

// String returns l as Postgres writes it.
func (l LSN) String() string {
	return fmt.Sprintf("%X/%X", uint32(l>>32), uint32(l))
}

// MarshalText returns l as Postgres writes it.
func (l LSN) MarshalText() ([]byte, error) {
	return []byte(l.String()), nil
}

// UnmarshalText reads an LSN as Postgres writes it.
func (l *LSN) UnmarshalText(text []byte) error {
	hi, lo, ok := strings.Cut(string(text), "/")
	if !ok {
		return fmt.Errorf("LSN %q: want two hexadecimal numbers separated by '/'", text)
	}
	h, err := strconv.ParseUint(hi, 16, 32)
	if err != nil {
		return fmt.Errorf("LSN %q: %w", text, err)
	}
	lw, err := strconv.ParseUint(lo, 16, 32)
	if err != nil {
		return fmt.Errorf("LSN %q: %w", text, err)
	}
	*l = LSN(h<<32 | lw)
	return nil
}
