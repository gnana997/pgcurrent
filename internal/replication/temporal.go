package replication

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

// Formats for timestamps between years 1 and 9999. Values outside that
// range keep PostgreSQL's text form, e.g. "0044-03-15 10:00:00 BC".
const (
	timestampLayout = "2006-01-02T15:04:05.999999" // ISO 8601 without offset
	minYear         = 1
	maxYear         = 9999
)

// formatTimestamp formats a timestamp without time zone. t holds the wall
// clock time; its location (UTC) is meaningless and not included.
func formatTimestamp(t time.Time, text []byte) string {
	if y := t.Year(); y < minYear || y > maxYear {
		return string(text)
	}
	return t.Format(timestampLayout)
}

// normalizeTimestamptz returns t in UTC, which encoding/json writes as
// RFC 3339. Years outside 1..9999 cannot be written that way, so those keep
// PostgreSQL's text form, which is in UTC because the session time zone is.
func normalizeTimestamptz(t time.Time, text []byte) any {
	t = t.UTC()
	if y := t.Year(); y < minYear || y > maxYear {
		return string(text)
	}
	return t
}

// formatInterval formats iv as an ISO 8601 duration exactly as PostgreSQL
// does with IntervalStyle = iso_8601, e.g. "P1Y2M3DT4H5M6.5S". PostgreSQL
// stores months, days and time separately, and each part may have its own
// sign, as in "P1M-2D".
func formatInterval(iv pgtype.Interval) string {
	const (
		usPerSecond = 1_000_000
		usPerMinute = 60 * usPerSecond
		usPerHour   = 60 * usPerMinute
	)

	// Integer division truncates toward zero, so every part keeps the sign
	// of the value it came from, as in PostgreSQL.
	years, months := int64(iv.Months/12), int64(iv.Months%12)
	days := int64(iv.Days)
	us := iv.Microseconds
	hours := us / usPerHour
	us -= hours * usPerHour
	minutes := us / usPerMinute
	us -= minutes * usPerMinute
	seconds, micros := us/usPerSecond, us%usPerSecond

	hasTime := hours != 0 || minutes != 0 || seconds != 0 || micros != 0
	if years == 0 && months == 0 && days == 0 && !hasTime {
		return "PT0S"
	}

	var b strings.Builder
	b.WriteByte('P')
	writePart(&b, years, 'Y')
	writePart(&b, months, 'M')
	writePart(&b, days, 'D')
	if hasTime {
		b.WriteByte('T')
	}
	writePart(&b, hours, 'H')
	writePart(&b, minutes, 'M')
	if seconds != 0 || micros != 0 {
		// Seconds and their fraction share one sign: -0.5s is "-0.5S".
		if seconds < 0 || micros < 0 {
			b.WriteByte('-')
		}
		b.WriteString(strconv.FormatInt(abs(seconds), 10))
		if micros != 0 {
			frac := fmt.Sprintf("%06d", abs(micros)) // 5000 -> "005000"
			b.WriteByte('.')
			b.WriteString(strings.TrimRight(frac, "0"))
		}
		b.WriteByte('S')
	}
	return b.String()
}

// writePart writes n followed by unit, unless n is zero.
func writePart(b *strings.Builder, n int64, unit byte) {
	if n != 0 {
		b.WriteString(strconv.FormatInt(n, 10))
		b.WriteByte(unit)
	}
}

func abs(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}
