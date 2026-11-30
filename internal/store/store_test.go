package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kvaps-lab/kubectl-at/internal/store"
)

var (
	ctx  = context.Background()
	pods = store.Resource{Resource: "pods"}
	deps = store.Resource{Group: "apps", Resource: "deployments"}
)

func at(s string) time.Time {
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return ts
}

func obj(ns, name, rv string) string {
	return fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":%q,"namespace":%q,"resourceVersion":%q}}`, name, ns, rv)
}

func upsertEvent(res store.Resource, ns, name, rv, ts string) store.Event {
	return store.Event{
		Type:            store.Upsert,
		Time:            at(ts),
		Resource:        res,
		Version:         "v1",
		Namespace:       ns,
		Name:            name,
		ResourceVersion: rv,
		Object:          json.RawMessage(obj(ns, name, rv)),
	}
}

func deleteEvent(res store.Resource, ns, name, rv, ts string) store.Event {
	return store.Event{
		Type:            store.Delete,
		Time:            at(ts),
		Resource:        res,
		Version:         "v1",
		Namespace:       ns,
		Name:            name,
		ResourceVersion: rv,
	}
}

func mustOpen(t *testing.T, dir string) *store.Store {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	return s
}

func closeStore(t *testing.T, s *store.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func mustAppend(t *testing.T, s *store.Store, ev store.Event) {
	t.Helper()
	if err := s.Append(ctx, ev); err != nil {
		t.Fatalf("Append(%s %s/%s rv=%s): %v", ev.Type, ev.Namespace, ev.Name, ev.ResourceVersion, err)
	}
}

func mustGetAt(t *testing.T, s *store.Store, res store.Resource, ns, name string, ts time.Time) store.Event {
	t.Helper()
	ev, err := s.GetAt(ctx, res, ns, name, ts)
	if err != nil {
		t.Fatalf("GetAt(%s %s/%s @ %s): %v", res, ns, name, ts, err)
	}
	return ev
}

func TestOpenCreatesNestedDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	s := mustOpen(t, dir)
	defer closeStore(t, s)
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))

	s2 := mustOpen(t, dir) // reopening an existing store works
	defer closeStore(t, s2)
}

func TestEmptyStore(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	if _, err := s.GetAt(ctx, pods, "web", "p1", at("2026-11-28T10:00:00Z")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAt on empty store: got %v, want ErrNotFound", err)
	}
	list, err := s.ListAt(ctx, pods, "", at("2026-11-28T10:00:00Z"))
	if err != nil {
		t.Fatalf("ListAt on empty store: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("ListAt on empty store: got %d events", len(list))
	}
	if _, _, ok := s.Bookmark(ctx, pods); ok {
		t.Fatal("Bookmark on empty store: ok is true")
	}
	st := s.Stats()
	if st.Events != 0 || st.Keys != 0 || st.SizeBytes != 0 || !st.Horizon.IsZero() {
		t.Fatalf("Stats on empty store: %+v", st)
	}
	cs, err := s.Compact(ctx, store.RetentionPolicy{MaxAge: time.Hour, Now: at("2026-11-30T00:00:00Z")})
	if err != nil {
		t.Fatalf("Compact on empty store: %v", err)
	}
	if cs.DroppedEvents != 0 {
		t.Fatalf("Compact on empty store dropped %d events", cs.DroppedEvents)
	}
}

func TestGetAtPointInTime(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "2", "2026-11-28T11:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "3", "2026-11-28T12:00:00Z"))

	cases := []struct {
		name   string
		at     time.Time
		wantRV string
	}{
		{"at first version", at("2026-11-28T10:00:00Z"), "1"},
		{"between first and second", at("2026-11-28T10:30:00Z"), "1"},
		{"at second version", at("2026-11-28T11:00:00Z"), "2"},
		{"just before third", at("2026-11-28T11:59:59Z"), "2"},
		{"long after last", at("2026-11-29T00:00:00Z"), "3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := mustGetAt(t, s, pods, "web", "p1", tc.at)
			if ev.Type != store.Upsert {
				t.Errorf("Type = %q, want upsert", ev.Type)
			}
			if ev.ResourceVersion != tc.wantRV {
				t.Errorf("ResourceVersion = %q, want %q", ev.ResourceVersion, tc.wantRV)
			}
			if want := obj("web", "p1", tc.wantRV); string(ev.Object) != want {
				t.Errorf("Object = %s, want %s", ev.Object, want)
			}
			if ev.Time.After(tc.at) {
				t.Errorf("version time %s is after query time %s", ev.Time, tc.at)
			}
		})
	}

	if _, err := s.GetAt(ctx, pods, "web", "p1", at("2026-11-28T09:59:59Z")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAt before first version: got %v, want ErrNotFound", err)
	}
	if _, err := s.GetAt(ctx, pods, "web", "nope", at("2026-11-28T12:00:00Z")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAt unknown object: got %v, want ErrNotFound", err)
	}
	if _, err := s.GetAt(ctx, deps, "web", "p1", at("2026-11-28T12:00:00Z")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAt unknown resource: got %v, want ErrNotFound", err)
	}
}

func TestGetAtDeletedAndRecreated(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, deleteEvent(pods, "web", "p1", "2", "2026-11-28T11:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "3", "2026-11-28T12:00:00Z"))

	if ev := mustGetAt(t, s, pods, "web", "p1", at("2026-11-28T10:30:00Z")); ev.ResourceVersion != "1" {
		t.Fatalf("before deletion: rv = %q, want 1", ev.ResourceVersion)
	}
	for _, ts := range []string{"2026-11-28T11:00:00Z", "2026-11-28T11:30:00Z"} {
		if _, err := s.GetAt(ctx, pods, "web", "p1", at(ts)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("GetAt at %s (deleted): got %v, want ErrNotFound", ts, err)
		}
	}
	if ev := mustGetAt(t, s, pods, "web", "p1", at("2026-11-28T12:00:00Z")); ev.ResourceVersion != "3" {
		t.Fatalf("after recreation: rv = %q, want 3", ev.ResourceVersion)
	}
}

func TestListAt(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "default", "p3", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(deps, "web", "api", "1", "2026-11-28T10:30:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p2", "1", "2026-11-28T11:00:00Z"))
	mustAppend(t, s, deleteEvent(pods, "web", "p1", "2", "2026-11-28T12:00:00Z"))

	names := func(events []store.Event) []string {
		out := make([]string, 0, len(events))
		for _, ev := range events {
			out = append(out, ev.Namespace+"/"+ev.Name)
		}
		return out
	}
	equal := func(got, want []string) bool {
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}

	list, err := s.ListAt(ctx, pods, "", at("2026-11-28T11:30:00Z"))
	if err != nil {
		t.Fatalf("ListAt: %v", err)
	}
	if want := []string{"default/p3", "web/p1", "web/p2"}; !equal(names(list), want) {
		t.Fatalf("ListAt all namespaces: got %v, want %v", names(list), want)
	}
	for _, ev := range list {
		if ev.Type != store.Upsert || len(ev.Object) == 0 {
			t.Fatalf("ListAt returned a non-object event: %+v", ev)
		}
	}

	list, err = s.ListAt(ctx, pods, "web", at("2026-11-28T11:30:00Z"))
	if err != nil {
		t.Fatalf("ListAt: %v", err)
	}
	if want := []string{"web/p1", "web/p2"}; !equal(names(list), want) {
		t.Fatalf("ListAt namespace filter: got %v, want %v", names(list), want)
	}

	list, err = s.ListAt(ctx, pods, "", at("2026-11-28T12:30:00Z"))
	if err != nil {
		t.Fatalf("ListAt: %v", err)
	}
	if want := []string{"default/p3", "web/p2"}; !equal(names(list), want) {
		t.Fatalf("ListAt after deletion: got %v, want %v", names(list), want)
	}

	list, err = s.ListAt(ctx, pods, "", at("2026-11-28T09:00:00Z"))
	if err != nil {
		t.Fatalf("ListAt: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("ListAt before anything: got %v", names(list))
	}

	list, err = s.ListAt(ctx, deps, "", at("2026-11-28T11:30:00Z"))
	if err != nil {
		t.Fatalf("ListAt: %v", err)
	}
	if want := []string{"web/api"}; !equal(names(list), want) {
		t.Fatalf("ListAt deployments: got %v, want %v", names(list), want)
	}
}

func TestAppendValidation(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	valid := upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z")
	cases := []struct {
		name   string
		mutate func(*store.Event)
	}{
		{"unknown type", func(e *store.Event) { e.Type = "explode" }},
		{"upsert without object", func(e *store.Event) { e.Object = nil }},
		{"upsert with invalid JSON", func(e *store.Event) { e.Object = json.RawMessage("{") }},
		{"upsert without resourceVersion", func(e *store.Event) { e.ResourceVersion = "" }},
		{"delete with object", func(e *store.Event) { e.Type = store.Delete }},
		{"missing resource", func(e *store.Event) { e.Resource = store.Resource{} }},
		{"missing name", func(e *store.Event) { e.Name = "" }},
		{"zero time", func(e *store.Event) { e.Time = time.Time{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := valid
			tc.mutate(&ev)
			if err := s.Append(ctx, ev); err == nil {
				t.Fatalf("Append(%s): got nil error", tc.name)
			}
		})
	}
	if st := s.Stats(); st.Events != 0 {
		t.Fatalf("invalid appends were recorded: %d events", st.Events)
	}

	// A delete without a resourceVersion is allowed.
	mustAppend(t, s, deleteEvent(pods, "web", "p1", "", "2026-11-28T11:00:00Z"))
}

func TestAppendIdempotentRelist(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	defer closeStore(t, s)

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	if st := s.Stats(); st.Events != 1 {
		t.Fatalf("duplicate upsert recorded: %d events", st.Events)
	}

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "2", "2026-11-28T11:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "2", "2026-11-28T11:00:00Z"))
	if st := s.Stats(); st.Events != 2 {
		t.Fatalf("duplicate upsert recorded: %d events", st.Events)
	}

	mustAppend(t, s, deleteEvent(pods, "web", "p1", "3", "2026-11-28T12:00:00Z"))
	mustAppend(t, s, deleteEvent(pods, "web", "p1", "3", "2026-11-28T12:00:00Z"))
	if st := s.Stats(); st.Events != 3 {
		t.Fatalf("duplicate delete recorded: %d events", st.Events)
	}

	// Deduplication survives a restart: a relist after reopening the store
	// still does not write duplicates.
	closeStore(t, s)
	s = mustOpen(t, dir)
	defer closeStore(t, s)
	mustAppend(t, s, deleteEvent(pods, "web", "p1", "3", "2026-11-28T12:00:00Z"))
	if st := s.Stats(); st.Events != 3 {
		t.Fatalf("duplicate delete recorded after restart: %d events", st.Events)
	}

	// A new resourceVersion is a real change and is recorded.
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "4", "2026-11-28T13:00:00Z"))
	if st := s.Stats(); st.Events != 4 {
		t.Fatalf("real change not recorded: %d events", st.Events)
	}
}

func TestOutOfOrderAppends(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	// A late-recorded event with an earlier timestamp is indexed in time
	// order, not append order.
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "2", "2026-11-28T11:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "3", "2026-11-28T12:00:00Z"))

	for ts, wantRV := range map[string]string{
		"2026-11-28T10:30:00Z": "1",
		"2026-11-28T11:30:00Z": "2",
		"2026-11-28T12:30:00Z": "3",
	} {
		if ev := mustGetAt(t, s, pods, "web", "p1", at(ts)); ev.ResourceVersion != wantRV {
			t.Errorf("GetAt(%s): rv = %q, want %q", ts, ev.ResourceVersion, wantRV)
		}
	}
}

func TestRestartNoGaps(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "2", "2026-11-28T11:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "p2", "1", "2026-11-28T11:30:00Z"))
	if err := s.SetBookmark(ctx, pods, "1027", at("2026-11-28T11:30:00Z")); err != nil {
		t.Fatalf("SetBookmark: %v", err)
	}
	if err := s.Sync(ctx); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	closeStore(t, s)

	s = mustOpen(t, dir)
	defer closeStore(t, s)

	if ev := mustGetAt(t, s, pods, "web", "p1", at("2026-11-28T10:30:00Z")); ev.ResourceVersion != "1" {
		t.Fatalf("p1 before restart: rv = %q, want 1", ev.ResourceVersion)
	}
	if ev := mustGetAt(t, s, pods, "web", "p1", at("2026-11-28T12:00:00Z")); ev.ResourceVersion != "2" {
		t.Fatalf("p1 after restart: rv = %q, want 2", ev.ResourceVersion)
	}
	if ev := mustGetAt(t, s, pods, "web", "p2", at("2026-11-28T12:00:00Z")); ev.ResourceVersion != "1" {
		t.Fatalf("p2 after restart: rv = %q, want 1", ev.ResourceVersion)
	}
	rv, ts, ok := s.Bookmark(ctx, pods)
	if !ok || rv != "1027" || !ts.Equal(at("2026-11-28T11:30:00Z")) {
		t.Fatalf("Bookmark after restart: %q %s %v", rv, ts, ok)
	}
	if _, _, ok := s.Bookmark(ctx, deps); ok {
		t.Fatal("Bookmark for never-bookmarked resource: ok is true")
	}

	// Recording resumes where it stopped, history stays continuous.
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "3", "2026-11-28T13:00:00Z"))
	if ev := mustGetAt(t, s, pods, "web", "p1", at("2026-11-28T13:00:00Z")); ev.ResourceVersion != "3" {
		t.Fatalf("p1 after resume: rv = %q, want 3", ev.ResourceVersion)
	}
	if st := s.Stats(); st.Events != 4 {
		t.Fatalf("Stats after resume: %d events, want 4", st.Events)
	}
}

func TestTornTailAfterCrash(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	if err := s.Sync(ctx); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	closeStore(t, s)

	// Simulate a crash in the middle of an append: a partial line with no
	// trailing newline at the end of the log.
	logPath := filepath.Join(dir, "log.jsonl")
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open log for corruption: %v", err)
	}
	if _, err := f.WriteString(`{"kind":"upsert","time":"2026-11-28T11:00:00Z","resource":"po`); err != nil {
		t.Fatalf("write partial line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close log: %v", err)
	}

	// A read-only open ignores the torn tail.
	ro, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	if ev := mustGetAt(t, ro, pods, "web", "p1", at("2026-11-28T12:00:00Z")); ev.ResourceVersion != "1" {
		t.Fatalf("read-only over torn tail: rv = %q, want 1", ev.ResourceVersion)
	}
	if st := ro.Stats(); st.Events != 1 {
		t.Fatalf("read-only over torn tail: %d events, want 1", st.Events)
	}
	closeStore(t, ro)

	// A read-write open truncates the torn tail; appends continue cleanly.
	s = mustOpen(t, dir)
	defer closeStore(t, s)
	mustAppend(t, s, upsertEvent(pods, "web", "p2", "1", "2026-11-28T12:00:00Z"))
	if ev := mustGetAt(t, s, pods, "web", "p2", at("2026-11-28T12:30:00Z")); ev.ResourceVersion != "1" {
		t.Fatalf("append after torn tail: rv = %q, want 1", ev.ResourceVersion)
	}
	if st := s.Stats(); st.Events != 2 {
		t.Fatalf("after torn tail: %d events, want 2", st.Events)
	}

	// Every line of the resulting log is well-formed.
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	for i, line := range lines {
		var v map[string]any
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatalf("line %d of the log is not valid JSON: %q", i, line)
		}
	}
}

func TestRetentionByAge(t *testing.T) {
	now := at("2026-11-30T00:00:00Z")
	cutoff := now.Add(-24 * time.Hour)

	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	// pA has history on both sides of the cutoff.
	mustAppend(t, s, upsertEvent(pods, "web", "pA", "1", "2026-11-27T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "pA", "2", "2026-11-28T10:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "pA", "3", "2026-11-29T12:00:00Z"))
	mustAppend(t, s, upsertEvent(pods, "web", "pA", "4", "2026-11-29T18:00:00Z"))
	// pB was deleted before the cutoff.
	mustAppend(t, s, upsertEvent(pods, "web", "pB", "10", "2026-11-26T09:00:00Z"))
	mustAppend(t, s, deleteEvent(pods, "web", "pB", "11", "2026-11-27T09:00:00Z"))
	// pC has only a version before the cutoff.
	mustAppend(t, s, upsertEvent(pods, "web", "pC", "20", "2026-11-28T00:00:00Z"))

	before := s.Stats()
	stats, err := s.Compact(ctx, store.RetentionPolicy{MaxAge: 24 * time.Hour, Now: now})
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if stats.DroppedEvents != 3 {
		t.Errorf("DroppedEvents = %d, want 3", stats.DroppedEvents)
	}
	if stats.KeptEvents != 4 {
		t.Errorf("KeptEvents = %d, want 4", stats.KeptEvents)
	}
	if !stats.Horizon.Equal(cutoff) {
		t.Errorf("Horizon = %s, want %s", stats.Horizon, cutoff)
	}
	if stats.SizeAfter >= before.SizeBytes {
		t.Errorf("SizeAfter = %d, want < %d", stats.SizeAfter, before.SizeBytes)
	}
	if st := s.Stats(); st.Events != 4 || st.SizeBytes != stats.SizeAfter || !st.Horizon.Equal(cutoff) {
		t.Errorf("Stats after Compact: %+v", st)
	}

	// At the cutoff the baseline still answers; inside the window queries
	// are exact.
	if ev := mustGetAt(t, s, pods, "web", "pA", cutoff); ev.ResourceVersion != "2" {
		t.Errorf("pA at cutoff: rv = %q, want 2 (baseline)", ev.ResourceVersion)
	}
	if ev := mustGetAt(t, s, pods, "web", "pA", at("2026-11-29T13:00:00Z")); ev.ResourceVersion != "3" {
		t.Errorf("pA inside window: rv = %q, want 3", ev.ResourceVersion)
	}
	if ev := mustGetAt(t, s, pods, "web", "pA", now); ev.ResourceVersion != "4" {
		t.Errorf("pA at now: rv = %q, want 4", ev.ResourceVersion)
	}
	if ev := mustGetAt(t, s, pods, "web", "pC", now); ev.ResourceVersion != "20" {
		t.Errorf("pC at now: rv = %q, want 20 (baseline kept)", ev.ResourceVersion)
	}

	// Before the horizon the store refuses instead of answering from
	// partial history.
	if _, err := s.GetAt(ctx, pods, "web", "pA", cutoff.Add(-time.Second)); !errors.Is(err, store.ErrBeforeHorizon) {
		t.Errorf("GetAt before horizon: got %v, want ErrBeforeHorizon", err)
	}
	if _, err := s.ListAt(ctx, pods, "", cutoff.Add(-time.Hour)); !errors.Is(err, store.ErrBeforeHorizon) {
		t.Errorf("ListAt before horizon: got %v, want ErrBeforeHorizon", err)
	}

	// pB was deleted before the cutoff: absent, and that is a plain
	// NotFound, not a horizon error.
	if _, err := s.GetAt(ctx, pods, "web", "pB", now); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("GetAt pB at now: got %v, want ErrNotFound", err)
	}

	list, err := s.ListAt(ctx, pods, "", now)
	if err != nil {
		t.Fatalf("ListAt: %v", err)
	}
	if len(list) != 2 || list[0].Name != "pA" || list[1].Name != "pC" {
		t.Errorf("ListAt at now: got %v/%v, want [pA pC]", list[0].Name, list[1].Name)
	}
}

func TestRetentionBySize(t *testing.T) {
	base := at("2026-11-29T00:00:00Z")
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	const keys = 40
	const versions = 5
	pad := strings.Repeat("x", 120)
	for i := range keys {
		name := fmt.Sprintf("p%02d", i)
		for j := range versions {
			rv := fmt.Sprintf("%d", j+1)
			ev := store.Event{
				Type: store.Upsert, Time: base.Add(time.Duration(j) * time.Hour),
				Resource: pods, Version: "v1", Namespace: "web", Name: name, ResourceVersion: rv,
				Object: json.RawMessage(fmt.Sprintf(`{"metadata":{"name":%q,"resourceVersion":%q},"pad":%q}`, name, rv, pad)),
			}
			mustAppend(t, s, ev)
		}
	}
	if st := s.Stats(); st.SizeBytes <= 20000 {
		t.Fatalf("test setup: log too small (%d bytes) to exercise size retention", st.SizeBytes)
	}

	stats, err := s.Compact(ctx, store.RetentionPolicy{MaxBytes: 20000, Now: base.Add(10 * time.Hour)})
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if stats.DroppedEvents == 0 {
		t.Error("DroppedEvents = 0, want > 0")
	}
	if stats.SizeAfter > 20000 {
		t.Errorf("SizeAfter = %d, want <= 20000", stats.SizeAfter)
	}
	if stats.Horizon.IsZero() {
		t.Error("Horizon is zero after size-driven drops")
	}
	if st := s.Stats(); st.SizeBytes != stats.SizeAfter {
		t.Errorf("Stats().SizeBytes = %d, want %d", st.SizeBytes, stats.SizeAfter)
	}

	// The newest version of every object survives; the oldest queries are
	// refused.
	for i := range keys {
		name := fmt.Sprintf("p%02d", i)
		ev := mustGetAt(t, s, pods, "web", name, base.Add(4*time.Hour))
		if ev.ResourceVersion != "5" {
			t.Errorf("%s newest kept version: rv = %q, want 5", name, ev.ResourceVersion)
		}
	}
	if _, err := s.GetAt(ctx, pods, "web", "p00", base); !errors.Is(err, store.ErrBeforeHorizon) {
		t.Errorf("GetAt oldest instant: got %v, want ErrBeforeHorizon", err)
	}

	// A second compaction with the same budget changes nothing.
	again, err := s.Compact(ctx, store.RetentionPolicy{MaxBytes: 20000, Now: base.Add(10 * time.Hour)})
	if err != nil {
		t.Fatalf("second Compact: %v", err)
	}
	if again.DroppedEvents != 0 || again.SizeAfter != stats.SizeAfter {
		t.Errorf("second Compact: %+v, want no changes", again)
	}
}

func TestCompactPreservesBookmarks(t *testing.T) {
	now := at("2026-11-30T00:00:00Z")
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-25T00:00:00Z"))
	if err := s.SetBookmark(ctx, pods, "999", at("2026-11-25T00:00:00Z")); err != nil {
		t.Fatalf("SetBookmark: %v", err)
	}
	if _, err := s.Compact(ctx, store.RetentionPolicy{MaxAge: 24 * time.Hour, Now: now}); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	rv, ts, ok := s.Bookmark(ctx, pods)
	if !ok || rv != "999" || !ts.Equal(at("2026-11-25T00:00:00Z")) {
		t.Fatalf("Bookmark after Compact: %q %s %v, want 999 2026-11-25 true", rv, ts, ok)
	}
	if ev := mustGetAt(t, s, pods, "web", "p1", now); ev.ResourceVersion != "1" {
		t.Fatalf("baseline after Compact: rv = %q, want 1", ev.ResourceVersion)
	}
}

func TestReadOnly(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustAppend(t, s, upsertEvent(pods, "web", "p1", "1", "2026-11-28T10:00:00Z"))
	if err := s.SetBookmark(ctx, pods, "7", at("2026-11-28T10:00:00Z")); err != nil {
		t.Fatalf("SetBookmark: %v", err)
	}
	closeStore(t, s)

	ro, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer closeStore(t, ro)

	if ev := mustGetAt(t, ro, pods, "web", "p1", at("2026-11-28T11:00:00Z")); ev.ResourceVersion != "1" {
		t.Fatalf("read-only GetAt: rv = %q, want 1", ev.ResourceVersion)
	}
	list, err := ro.ListAt(ctx, pods, "", at("2026-11-28T11:00:00Z"))
	if err != nil || len(list) != 1 {
		t.Fatalf("read-only ListAt: %v (%d events)", err, len(list))
	}
	if rv, _, ok := ro.Bookmark(ctx, pods); !ok || rv != "7" {
		t.Fatalf("read-only Bookmark: %q %v", rv, ok)
	}
	if st := ro.Stats(); st.Events != 1 {
		t.Fatalf("read-only Stats: %+v", st)
	}
	if err := ro.Sync(ctx); err != nil {
		t.Fatalf("read-only Sync: %v", err)
	}

	if err := ro.Append(ctx, upsertEvent(pods, "web", "p2", "1", "2026-11-28T11:00:00Z")); !errors.Is(err, store.ErrReadOnly) {
		t.Fatalf("read-only Append: got %v, want ErrReadOnly", err)
	}
	if err := ro.SetBookmark(ctx, pods, "8", at("2026-11-28T11:00:00Z")); !errors.Is(err, store.ErrReadOnly) {
		t.Fatalf("read-only SetBookmark: got %v, want ErrReadOnly", err)
	}
	if _, err := ro.Compact(ctx, store.RetentionPolicy{MaxAge: time.Hour, Now: at("2026-11-30T00:00:00Z")}); !errors.Is(err, store.ErrReadOnly) {
		t.Fatalf("read-only Compact: got %v, want ErrReadOnly", err)
	}

	if _, err := store.OpenReadOnly(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("OpenReadOnly on missing store: got %v, want fs.ErrNotExist", err)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer closeStore(t, s)

	base := at("2026-11-30T00:00:00Z")
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 300 {
			name := fmt.Sprintf("p%03d", i)
			ev := upsertEvent(pods, "web", name, fmt.Sprintf("%d", i+1), base.Add(time.Duration(i)*time.Second).Format(time.RFC3339))
			if err := s.Append(ctx, ev); err != nil {
				t.Errorf("Append: %v", err)
				return
			}
			if i%50 == 0 {
				if err := s.SetBookmark(ctx, pods, fmt.Sprintf("%d", i), base.Add(time.Duration(i)*time.Second)); err != nil {
					t.Errorf("SetBookmark: %v", err)
					return
				}
			}
		}
	}()

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				name := fmt.Sprintf("p%03d", j%300)
				ts := base.Add(time.Duration(j) * time.Second)
				if _, err := s.GetAt(ctx, pods, "web", name, ts); err != nil && !errors.Is(err, store.ErrNotFound) {
					t.Errorf("GetAt: %v", err)
					return
				}
				if _, err := s.ListAt(ctx, pods, "", ts); err != nil {
					t.Errorf("ListAt: %v", err)
					return
				}
				_ = s.Stats()
				_, _, _ = s.Bookmark(ctx, pods)
			}
		}()
	}

	wg.Wait()
	if st := s.Stats(); st.Events != 300 {
		t.Fatalf("after concurrency: %d events, want 300", st.Events)
	}
}
