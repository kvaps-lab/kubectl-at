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
	"errors"
	"time"
)

var errNotImplemented = errors.New("timespec: not implemented")

// Parse converts spec into an instant relative to now. now is a parameter,
// not read from the wall clock, so callers and tests control the reference
// exactly; the CLI passes time.Now() once.
func Parse(spec string, now time.Time) (time.Time, error) {
	return time.Time{}, errNotImplemented
}
