// Package store implements the embedded point-in-time store of kubectl-at.
//
// The store is a single append-only log file (log.jsonl) inside a directory,
// one JSON record per line. Four record kinds exist: "upsert" carries one
// full object version, "delete" is a tombstone, "bookmark" remembers the
// last resourceVersion the recorder saw for a resource, and "compact"
// marks the retention horizon. An in-memory index mapping each object to
// its versions (with file offsets) is rebuilt by scanning the log at open;
// object bytes stay on disk and are read on demand.
//
// Guarantees:
//   - GetAt/ListAt reconstruct the exact state of a resource at any instant
//     inside the retention window.
//   - Appends are idempotent on (ResourceVersion, Type) per object, so a
//     recorder can relist after a restart without writing duplicates.
//   - Bookmarks share the log's ordering with events: after a crash, the
//     last durable bookmark is never ahead of the last durable event, so
//     resuming from it loses nothing.
//   - A torn tail (a partial last line from a crash mid-write) is ignored
//     on read and truncated on open for writing.
//   - Queries older than the retention horizon fail with ErrBeforeHorizon
//     instead of answering from compacted-away history.
//
// The store is safe for concurrent use in one process. Across processes,
// exactly one writer may have the store open read-write at a time; any
// number of readers may open it read-only, each seeing a consistent
// snapshot of the log as it was at open.
package store

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	logName = "log.jsonl"
	tmpName = "log.jsonl.tmp"

	kindUpsert   = "upsert"
	kindDelete   = "delete"
	kindBookmark = "bookmark"
	kindCompact  = "compact"
)

// Store is an embedded point-in-time object store. Create it with Open or
// OpenReadOnly.
type Store struct {
	dir string
	ro  bool

	mu     sync.RWMutex
	f      *os.File
	size   int64
	closed bool

	keys      map[objectKey]*keyHistory
	bookmarks map[resourceID]bookmark
	horizon   time.Time
	events    int
	oldest    time.Time
	newest    time.Time
}

// objectKey is the identity of a recorded object.
type objectKey struct {
	group     string
	resource  string
	namespace string
	name      string
}

// resourceID identifies a bookmarked resource stream.
type resourceID struct {
	group    string
	resource string
}

type bookmark struct {
	rv string
	t  time.Time
}

// version is one index entry: an event's position in the log plus the
// fields needed to answer queries without reading the log.
type version struct {
	t   time.Time
	rv  string
	del bool
	off int64
	n   int64 // length of the log line, newline included
}

// keyHistory is the ordered list of versions of one object.
type keyHistory struct {
	versions []version // sorted by time
}

// insert adds v keeping the slice sorted by time. Appends in time order —
// the common case — take the fast path.
func (h *keyHistory) insert(v version) {
	n := len(h.versions)
	if n == 0 || !v.t.Before(h.versions[n-1].t) {
		h.versions = append(h.versions, v)
		return
	}
	i := sort.Search(n, func(i int) bool { return h.versions[i].t.After(v.t) })
	h.versions = append(h.versions, version{})
	copy(h.versions[i+1:], h.versions[i:])
	h.versions[i] = v
}

// at returns the newest version at or before t.
func (h *keyHistory) at(t time.Time) (version, bool) {
	i := sort.Search(len(h.versions), func(i int) bool { return h.versions[i].t.After(t) }) - 1
	if i < 0 {
		return version{}, false
	}
	return h.versions[i], true
}

// record is one line of the log.
type record struct {
	Kind      string          `json:"kind"`
	Time      time.Time       `json:"time"`
	Group     string          `json:"group,omitempty"`
	Version   string          `json:"version,omitempty"`
	Resource  string          `json:"resource,omitempty"`
	Namespace string          `json:"namespace,omitempty"`
	Name      string          `json:"name,omitempty"`
	RV        string          `json:"rv,omitempty"`
	Object    json.RawMessage `json:"object,omitempty"`
	Horizon   *time.Time      `json:"horizon,omitempty"`
}

func encodeRecord(rec record) ([]byte, error) {
	line, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	return append(line, '\n'), nil
}

func decodeRecord(line []byte) (record, error) {
	var rec record
	if err := json.Unmarshal(line, &rec); err != nil {
		return record{}, err
	}
	switch rec.Kind {
	case kindUpsert, kindDelete, kindBookmark, kindCompact:
	default:
		return record{}, fmt.Errorf("unknown record kind %q", rec.Kind)
	}
	return rec, nil
}

// Open opens the store in dir for reading and writing, creating the
// directory and the log when missing. A torn tail is truncated. Only one
// process may hold a store open read-write at a time.
func Open(dir string) (*Store, error) {
	return open(dir, false)
}

// OpenReadOnly opens an existing store for reading. Mutating calls fail
// with ErrReadOnly. The returned store sees a consistent snapshot of the
// log as it was at open time; later appends by a writer are not visible.
func OpenReadOnly(dir string) (*Store, error) {
	return open(dir, true)
}

func open(dir string, ro bool) (*Store, error) {
	if ro {
		if _, err := os.Stat(dir); err != nil {
			return nil, fmt.Errorf("store: open: %w", err)
		}
	} else {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("store: create store dir: %w", err)
		}
		// Drop a stale temp file from an interrupted compaction.
		_ = os.Remove(filepath.Join(dir, tmpName))
	}
	flag := os.O_RDWR | os.O_CREATE
	if ro {
		flag = os.O_RDONLY
	}
	f, err := os.OpenFile(filepath.Join(dir, logName), flag, 0o600)
	if err != nil {
		return nil, fmt.Errorf("store: open log: %w", err)
	}
	s := &Store{
		dir:       dir,
		ro:        ro,
		f:         f,
		keys:      make(map[objectKey]*keyHistory),
		bookmarks: make(map[resourceID]bookmark),
	}
	if err := s.scan(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return s, nil
}

// scan rebuilds the in-memory index from the log. A partial last line (a
// crash mid-append) is ignored, and truncated when the store is writable.
func (s *Store) scan() error {
	if _, err := s.f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("store: scan log: %w", err)
	}
	r := bufio.NewReaderSize(s.f, 1<<20)
	var off int64
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			if line[len(line)-1] != '\n' {
				if !s.ro {
					if terr := s.f.Truncate(off); terr != nil {
						return fmt.Errorf("store: truncate torn tail: %w", terr)
					}
				}
				break
			}
			rec, derr := decodeRecord(line)
			if derr != nil {
				return fmt.Errorf("store: corrupt log at offset %d: %w", off, derr)
			}
			s.apply(rec, off, int64(len(line)))
			off += int64(len(line))
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("store: scan log: %w", err)
		}
	}
	s.size = off
	return nil
}

// apply indexes one decoded record. The store mutex must not be needed:
// scan runs before the store is shared.
func (s *Store) apply(rec record, off, n int64) {
	switch rec.Kind {
	case kindUpsert, kindDelete:
		key := objectKey{group: rec.Group, resource: rec.Resource, namespace: rec.Namespace, name: rec.Name}
		h := s.keys[key]
		if h == nil {
			h = &keyHistory{}
			s.keys[key] = h
		}
		h.insert(version{t: rec.Time, rv: rec.RV, del: rec.Kind == kindDelete, off: off, n: n})
		s.events++
		if s.oldest.IsZero() || rec.Time.Before(s.oldest) {
			s.oldest = rec.Time
		}
		if rec.Time.After(s.newest) {
			s.newest = rec.Time
		}
	case kindBookmark:
		s.bookmarks[resourceID{group: rec.Group, resource: rec.Resource}] = bookmark{rv: rec.RV, t: rec.Time}
	case kindCompact:
		if rec.Horizon != nil && rec.Horizon.After(s.horizon) {
			s.horizon = *rec.Horizon
		}
	}
}

// writeRecord appends one encoded record at the end of the log and
// advances size. The caller holds the write lock.
func (s *Store) writeRecord(rec record) (int64, error) {
	line, err := encodeRecord(rec)
	if err != nil {
		return 0, fmt.Errorf("store: encode record: %w", err)
	}
	n, err := s.f.WriteAt(line, s.size)
	if err != nil {
		return 0, fmt.Errorf("store: write record: %w", err)
	}
	s.size += int64(n)
	return int64(n), nil
}

func validateEvent(ev Event) error {
	switch ev.Type {
	case Upsert:
		if len(ev.Object) == 0 {
			return errors.New("store: upsert requires an object")
		}
		if !json.Valid(ev.Object) {
			return errors.New("store: object is not valid JSON")
		}
		if ev.ResourceVersion == "" {
			return errors.New("store: upsert requires a resourceVersion")
		}
	case Delete:
		if len(ev.Object) != 0 {
			return errors.New("store: delete must not carry an object")
		}
	default:
		return fmt.Errorf("store: unknown event type %q", ev.Type)
	}
	if ev.Resource.Resource == "" {
		return errors.New("store: resource is required")
	}
	if ev.Name == "" {
		return errors.New("store: name is required")
	}
	if ev.Time.IsZero() {
		return errors.New("store: time is required")
	}
	return nil
}

// Append records one event. It validates the event, drops it as a no-op
// when it repeats the newest recorded (ResourceVersion, Type) of its
// object, and otherwise appends it to the log. The event becomes durable
// on the next Sync or Close; a crash before that may lose it, together
// with any bookmark that would have skipped it.
func (s *Store) Append(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateEvent(ev); err != nil {
		return err
	}
	ev.Time = ev.Time.UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.ro {
		return ErrReadOnly
	}

	key := objectKey{group: ev.Resource.Group, resource: ev.Resource.Resource, namespace: ev.Namespace, name: ev.Name}
	if h := s.keys[key]; h != nil && len(h.versions) > 0 {
		last := h.versions[len(h.versions)-1]
		if last.rv == ev.ResourceVersion && last.del == (ev.Type == Delete) {
			return nil
		}
	}

	n, err := s.writeRecord(record{
		Kind:      string(ev.Type),
		Time:      ev.Time,
		Group:     ev.Resource.Group,
		Version:   ev.Version,
		Resource:  ev.Resource.Resource,
		Namespace: ev.Namespace,
		Name:      ev.Name,
		RV:        ev.ResourceVersion,
		Object:    ev.Object,
	})
	if err != nil {
		return err
	}
	h := s.keys[key]
	if h == nil {
		h = &keyHistory{}
		s.keys[key] = h
	}
	h.insert(version{t: ev.Time, rv: ev.ResourceVersion, del: ev.Type == Delete, off: s.size - n, n: n})
	s.events++
	if s.oldest.IsZero() || ev.Time.Before(s.oldest) {
		s.oldest = ev.Time
	}
	if ev.Time.After(s.newest) {
		s.newest = ev.Time
	}
	return nil
}

func (s *Store) checkHorizon(t time.Time) error {
	if !s.horizon.IsZero() && t.Before(s.horizon) {
		return fmt.Errorf("%w (horizon is %s)", ErrBeforeHorizon, s.horizon.Format(time.RFC3339))
	}
	return nil
}

// readEvent loads the object bytes of one version from the log. The caller
// holds at least the read lock.
func (s *Store) readEvent(v version) (Event, error) {
	line := make([]byte, v.n)
	if _, err := s.f.ReadAt(line, v.off); err != nil {
		return Event{}, fmt.Errorf("store: read event: %w", err)
	}
	rec, err := decodeRecord(line)
	if err != nil {
		return Event{}, fmt.Errorf("store: decode event: %w", err)
	}
	return Event{
		Type:            EventType(rec.Kind),
		Time:            rec.Time,
		Resource:        Resource{Group: rec.Group, Resource: rec.Resource},
		Version:         rec.Version,
		Namespace:       rec.Namespace,
		Name:            rec.Name,
		ResourceVersion: rec.RV,
		Object:          rec.Object,
	}, nil
}

// GetAt returns the version of the object visible at time t: the newest
// event at or before t. It returns ErrNotFound when the object does not
// exist at t (never recorded, or deleted by then) and ErrBeforeHorizon
// when t predates the retention horizon.
func (s *Store) GetAt(ctx context.Context, res Resource, namespace, name string, t time.Time) (Event, error) {
	if err := ctx.Err(); err != nil {
		return Event{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Event{}, ErrClosed
	}
	if err := s.checkHorizon(t); err != nil {
		return Event{}, err
	}
	h := s.keys[objectKey{group: res.Group, resource: res.Resource, namespace: namespace, name: name}]
	if h == nil {
		return Event{}, ErrNotFound
	}
	v, ok := h.at(t)
	if !ok || v.del {
		return Event{}, ErrNotFound
	}
	return s.readEvent(v)
}

// ListAt returns every object of res visible at time t, as GetAt would
// return it, sorted by (namespace, name). A non-empty namespace filters
// the result; an empty one matches all namespaces (and cluster-scoped
// objects). It returns ErrBeforeHorizon when t predates the retention
// horizon.
func (s *Store) ListAt(ctx context.Context, res Resource, namespace string, t time.Time) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	if err := s.checkHorizon(t); err != nil {
		return nil, err
	}
	var out []Event
	for key, h := range s.keys {
		if key.group != res.Group || key.resource != res.Resource {
			continue
		}
		if namespace != "" && key.namespace != namespace {
			continue
		}
		v, ok := h.at(t)
		if !ok || v.del {
			continue
		}
		ev, err := s.readEvent(v)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Namespace != out[j].Namespace {
			return out[i].Namespace < out[j].Namespace
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// SetBookmark records the last resourceVersion the recorder saw for res,
// so a restart can resume the watch without gaps. Bookmarks are kept
// across compaction.
func (s *Store) SetBookmark(ctx context.Context, res Resource, resourceVersion string, t time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if res.Resource == "" {
		return errors.New("store: resource is required")
	}
	if resourceVersion == "" {
		return errors.New("store: resourceVersion is required")
	}
	if t.IsZero() {
		return errors.New("store: time is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.ro {
		return ErrReadOnly
	}
	t = t.UTC()
	if _, err := s.writeRecord(record{
		Kind:     kindBookmark,
		Time:     t,
		Group:    res.Group,
		Resource: res.Resource,
		RV:       resourceVersion,
	}); err != nil {
		return err
	}
	s.bookmarks[resourceID{group: res.Group, resource: res.Resource}] = bookmark{rv: resourceVersion, t: t}
	return nil
}

// Bookmark returns the last bookmark set for res. ok is false when no
// bookmark was ever recorded.
func (s *Store) Bookmark(ctx context.Context, res Resource) (resourceVersion string, t time.Time, ok bool) {
	if err := ctx.Err(); err != nil {
		return "", time.Time{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.bookmarks[resourceID{group: res.Group, resource: res.Resource}]
	if !ok {
		return "", time.Time{}, false
	}
	return b.rv, b.t, true
}

// Sync makes every event appended so far durable (fsync). On a read-only
// store it is a no-op.
func (s *Store) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	if s.ro {
		return nil
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("store: sync: %w", err)
	}
	return nil
}

// Stats returns a snapshot of the store's content.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Stats{
		Events:    s.events,
		Keys:      len(s.keys),
		SizeBytes: s.size,
		Horizon:   s.horizon,
		Oldest:    s.oldest,
		Newest:    s.newest,
	}
}

// Close syncs and closes the store. It is idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	if !s.ro {
		if serr := s.f.Sync(); serr != nil {
			err = fmt.Errorf("store: sync on close: %w", serr)
		}
	}
	if cerr := s.f.Close(); cerr != nil && err == nil {
		err = fmt.Errorf("store: close: %w", cerr)
	}
	return err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}
