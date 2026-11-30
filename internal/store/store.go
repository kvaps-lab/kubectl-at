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
// exactly one writer may have the store open read-write; any number of
// readers may open it read-only and each sees a consistent snapshot.
package store

import (
	"context"
	"errors"
	"time"
)

var errNotImplemented = errors.New("store: not implemented")

// Store is an embedded point-in-time object store. Create it with Open or
// OpenReadOnly.
type Store struct {
	// The skeleton declares no fields; the implementation fills them in.
	_ [0]byte
}

// Open opens the store in dir for reading and writing, creating the
// directory and the log when missing. A torn tail is truncated. Only one
// process may hold a store open read-write at a time.
func Open(dir string) (*Store, error) {
	return nil, errNotImplemented
}

// OpenReadOnly opens an existing store for reading. Mutating calls fail
// with ErrReadOnly. The returned store sees a consistent snapshot of the
// log as it was at open time; later appends by a writer are not visible.
func OpenReadOnly(dir string) (*Store, error) {
	return nil, errNotImplemented
}

// Append records one event. It validates the event, drops it as a no-op
// when it repeats the newest recorded (ResourceVersion, Type) of its
// object, and otherwise appends it to the log. The event becomes durable
// on the next Sync or Close; a crash before that may lose it, together
// with any bookmark that would have skipped it.
func (s *Store) Append(ctx context.Context, ev Event) error {
	return errNotImplemented
}

// GetAt returns the version of the object visible at time t: the newest
// event at or before t. It returns ErrNotFound when the object does not
// exist at t (never recorded, or deleted by then) and ErrBeforeHorizon
// when t predates the retention horizon.
func (s *Store) GetAt(ctx context.Context, res Resource, namespace, name string, t time.Time) (Event, error) {
	return Event{}, errNotImplemented
}

// ListAt returns every object of res visible at time t, as GetAt would
// return it, sorted by (namespace, name). A non-empty namespace filters
// the result; an empty one matches all namespaces (and cluster-scoped
// objects). It returns ErrBeforeHorizon when t predates the retention
// horizon.
func (s *Store) ListAt(ctx context.Context, res Resource, namespace string, t time.Time) ([]Event, error) {
	return nil, errNotImplemented
}

// SetBookmark records the last resourceVersion the recorder saw for res,
// so a restart can resume the watch without gaps. Bookmarks are kept
// across compaction.
func (s *Store) SetBookmark(ctx context.Context, res Resource, resourceVersion string, t time.Time) error {
	return errNotImplemented
}

// Bookmark returns the last bookmark set for res. ok is false when no
// bookmark was ever recorded.
func (s *Store) Bookmark(ctx context.Context, res Resource) (resourceVersion string, t time.Time, ok bool) {
	return "", time.Time{}, false
}

// Sync makes every event appended so far durable (fsync). On a read-only
// store it is a no-op.
func (s *Store) Sync(ctx context.Context) error {
	return errNotImplemented
}

// Compact applies the retention policy: it drops events the policy no
// longer allows, rewrites the log atomically, and advances the retention
// horizon. See RetentionPolicy for the exact semantics.
func (s *Store) Compact(ctx context.Context, policy RetentionPolicy) (CompactStats, error) {
	return CompactStats{}, errNotImplemented
}

// Stats returns a snapshot of the store's content.
func (s *Store) Stats() Stats {
	return Stats{}
}

// Close syncs and closes the store. It is idempotent.
func (s *Store) Close() error {
	return errNotImplemented
}
