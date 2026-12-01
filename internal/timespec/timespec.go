// Package timespec parses the <time> argument of the kubectl-at commands.
//
// A time specification is one of:
//
//   - "now" (any letter case): the reference instant itself.
//   - An RFC3339 timestamp, with optional fractional seconds and a numeric
//     zone offset, for example "2026-11-28T10:15:00Z" or
//     "2026-11-28T10:15:00.5+02:00".
//   - A signed Go duration relative to the reference instant, for example
//     "-15m" (fifteen minutes in the past), "-2h30m" or "+10m" (the
//     future). The sign is mandatory: a bare "15m" is rejected as
//     ambiguous.
//
// Surrounding whitespace is ignored. Results are always in UTC.
package timespec

import (
	"fmt"
	"strings"
	"time"
)

// hint lists the accepted forms. Every error carries it, so a mistyped
// command line explains itself without a trip to the documentation.
const hint = `want RFC3339 like "2026-11-28T10:15:00Z", a signed duration like "-15m", or "now"`

// Parse converts spec into an instant relative to now. now is a parameter,
// not read from the wall clock, so callers and tests control the reference
// exactly; the CLI passes time.Now() once. On error the zero time is
// returned.
func Parse(spec string, now time.Time) (time.Time, error) {
	s := strings.TrimSpace(spec)
	if s == "" {
		return time.Time{}, fmt.Errorf("timespec: empty time specification (%s)", hint)
	}
	if strings.EqualFold(s, "now") {
		return now.UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	if s[0] == '-' || s[0] == '+' {
		d, err := time.ParseDuration(s)
		if err != nil {
			return time.Time{}, fmt.Errorf("timespec: invalid duration %q (%s)", s, hint)
		}
		return now.Add(d).UTC(), nil
	}
	if _, err := time.ParseDuration(s); err == nil {
		return time.Time{}, fmt.Errorf("timespec: relative offset %q needs a sign, for example %q (%s)", s, "-"+s, hint)
	}
	return time.Time{}, fmt.Errorf("timespec: cannot parse %q (%s)", s, hint)
}
