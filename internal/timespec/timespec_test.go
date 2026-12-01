package timespec_test

import (
	"strings"
	"testing"
	"time"

	"github.com/kvaps-lab/kubectl-at/internal/timespec"
)

// ref is the fixed reference instant every test parses against. If Parse
// ever read the wall clock instead of its now parameter, these tests would
// fail.
var ref = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func mustParse(t *testing.T, spec string, now time.Time) time.Time {
	t.Helper()
	got, err := timespec.Parse(spec, now)
	if err != nil {
		t.Fatalf("Parse(%q, %s): %v", spec, now, err)
	}
	return got
}

func checkInstant(t *testing.T, spec string, got, want time.Time) {
	t.Helper()
	if !got.Equal(want) {
		t.Errorf("Parse(%q) = %s, want %s", spec, got, want)
	}
	if got.Location() != time.UTC {
		t.Errorf("Parse(%q) location = %v, want UTC", spec, got.Location())
	}
}

func TestParseAbsolute(t *testing.T) {
	cases := []struct {
		spec string
		want time.Time
	}{
		{"2026-11-28T10:15:00Z", time.Date(2026, 11, 28, 10, 15, 0, 0, time.UTC)},
		{"2026-11-28T10:15:00.123456789Z", time.Date(2026, 11, 28, 10, 15, 0, 123456789, time.UTC)},
		{"2026-11-28T10:15:00.5Z", time.Date(2026, 11, 28, 10, 15, 0, 500000000, time.UTC)},
		{"2026-11-28T10:15:00+02:00", time.Date(2026, 11, 28, 8, 15, 0, 0, time.UTC)},
		{"2026-11-28T10:15:00-05:30", time.Date(2026, 11, 28, 15, 45, 0, 0, time.UTC)},
		{"2026-01-01T00:00:00Z", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		{" 2026-11-28T10:15:00Z ", time.Date(2026, 11, 28, 10, 15, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		t.Run(c.spec, func(t *testing.T) {
			checkInstant(t, c.spec, mustParse(t, c.spec, ref), c.want)
		})
	}
}

func TestParseNow(t *testing.T) {
	for _, spec := range []string{"now", "Now", "NOW", "  now  ", "\tnow\n"} {
		t.Run(spec, func(t *testing.T) {
			checkInstant(t, spec, mustParse(t, spec, ref), ref)
		})
	}
}

func TestParseRelative(t *testing.T) {
	cases := []struct {
		spec string
		off  time.Duration
	}{
		{"-15m", -15 * time.Minute},
		{"-2h30m", -(2*time.Hour + 30*time.Minute)},
		{"-90s", -90 * time.Second},
		{"-1.5h", -90 * time.Minute},
		{"-250ms", -250 * time.Millisecond},
		{"-0s", 0},
		{"+10m", 10 * time.Minute},
		{"-10000h", -10000 * time.Hour},
		{" -15m ", -15 * time.Minute},
	}
	for _, c := range cases {
		t.Run(c.spec, func(t *testing.T) {
			checkInstant(t, c.spec, mustParse(t, c.spec, ref), ref.Add(c.off))
		})
	}
}

// The reference instant may arrive in any location; results are always UTC.
func TestParseNormalizesToUTC(t *testing.T) {
	cet := time.FixedZone("CET", 3600)
	now := time.Date(2026, 12, 1, 13, 0, 0, 0, cet) // 12:00 UTC
	cases := []struct {
		spec string
		want time.Time
	}{
		{"now", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)},
		{"-30m", time.Date(2026, 12, 1, 11, 30, 0, 0, time.UTC)},
		{"2026-12-01T13:00:00+01:00", time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		t.Run(c.spec, func(t *testing.T) {
			checkInstant(t, c.spec, mustParse(t, c.spec, now), c.want)
		})
	}
}

func TestParseErrors(t *testing.T) {
	cases := []struct {
		spec     string
		contains string
	}{
		{"", "empty"},
		{"   ", "empty"},
		{"15m", "sign"},
		{"90s", "sign"},
		{"1h30m", "sign"},
		{"yesterday", "RFC3339"},
		{"2026-11-28", "RFC3339"},           // date-only is not RFC3339
		{"2026-11-28 10:15:00Z", "RFC3339"}, // space separator is not RFC3339
		{"2026-11-28T10:15:00", "RFC3339"},  // missing zone offset
		{"2026-13-45T99:99:99Z", "RFC3339"}, // no such month or day
		{"15", "RFC3339"},                   // bare number, no unit
		{"1699999999", "RFC3339"},           // unix timestamps are not accepted
		{"--15m", "duration"},
		{"-15x", "duration"},
		{"-h", "duration"},
		{"-", "duration"},
		{"+", "duration"},
		{"now+1h", "RFC3339"},
	}
	for _, c := range cases {
		t.Run(c.spec, func(t *testing.T) {
			got, err := timespec.Parse(c.spec, ref)
			if err == nil {
				t.Fatalf("Parse(%q) = %s, want error", c.spec, got)
			}
			if !got.IsZero() {
				t.Errorf("Parse(%q) on error = %s, want the zero time", c.spec, got)
			}
			if !strings.Contains(err.Error(), c.contains) {
				t.Errorf("Parse(%q) error %q does not mention %q", c.spec, err, c.contains)
			}
			if trimmed := strings.TrimSpace(c.spec); trimmed != "" && !strings.Contains(err.Error(), trimmed) {
				t.Errorf("Parse(%q) error %q does not quote the input", c.spec, err)
			}
		})
	}
}
