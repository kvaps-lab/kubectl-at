package store

import (
	"encoding/json"
	"errors"
	"time"
)

// Resource identifies a stream of objects in the cluster: a group and a
// (plural, lowercase) resource name, for example {"", "pods"} or
// {"apps", "deployments"}. The served API version is deliberately not part
// of the identity: history of an object survives version upgrades, and each
// Event records the version it was read as.
type Resource struct {
	Group    string
	Resource string
}

// String returns the canonical "resource.group" form, e.g. "pods" or
// "deployments.apps".
func (r Resource) String() string {
	if r.Group == "" {
		return r.Resource
	}
	return r.Resource + "." + r.Group
}

// EventType is the kind of change an Event describes.
type EventType string

const (
	// Upsert records a full object version: the object was created or
	// modified. Event.Object holds the complete object JSON.
	Upsert EventType = "upsert"
	// Delete records a tombstone: the object ceased to exist at Event.Time.
	// Event.Object is nil; Event.ResourceVersion carries the last seen
	// resourceVersion when known.
	Delete EventType = "delete"
)

// Event is one recorded version of an object, or a bookmark when written
// through SetBookmark. Times are when the recorder observed the change, in
// UTC; they do not need to be strictly increasing across Append calls, but
// per object they are expected to be roughly non-decreasing (out-of-order
// events are indexed in time order).
type Event struct {
	Type      EventType
	Time      time.Time
	Resource  Resource
	Version   string // served API version of Object, informational
	Namespace string // empty for cluster-scoped objects
	Name      string
	// ResourceVersion is the object's metadata.resourceVersion. Required
	// for Upsert; optional for Delete. It makes relists idempotent: an
	// Upsert or Delete that repeats the newest recorded (ResourceVersion,
	// Type) for its object is dropped.
	ResourceVersion string
	// Object is the full object JSON for Upsert, nil for Delete.
	Object json.RawMessage
}

// RetentionPolicy bounds how much history Compact keeps. A zero field means
// "no limit". Now is the reference instant for MaxAge; when zero,
// time.Now is used. Tests inject it to control the cutoff exactly.
type RetentionPolicy struct {
	// MaxAge drops versions older than Now-MaxAge, keeping per object the
	// baseline (the last version at or before the cutoff) so that every
	// instant inside the window still reconstructs exactly.
	MaxAge time.Duration
	// MaxBytes bounds the log file size. When exceeded, the globally
	// oldest events are dropped first, best effort: baselines may erode
	// and whole objects may vanish from history.
	MaxBytes int64
	Now      time.Time
}

// CompactStats reports what one Compact call did.
type CompactStats struct {
	KeptEvents    int
	DroppedEvents int
	SizeBefore    int64
	SizeAfter     int64
	// Horizon is the instant before which queries now fail with
	// ErrBeforeHorizon.
	Horizon time.Time
}

// Stats describes the current content of the store.
type Stats struct {
	// Events is the number of upsert and delete records.
	Events    int
	Keys      int // distinct objects with history
	SizeBytes int64
	Horizon   time.Time
	Oldest    time.Time // time of the oldest kept event, zero when empty
	Newest    time.Time // time of the newest kept event, zero when empty
}

var (
	// ErrNotFound is returned by GetAt when the object does not exist at
	// the requested time — either it never did, or it was already deleted.
	ErrNotFound = errors.New("store: object not found at the given time")
	// ErrBeforeHorizon is returned when a query asks for a time older than
	// the retention horizon: the data was compacted away and the store
	// refuses to answer from partial history.
	ErrBeforeHorizon = errors.New("store: time is before the retention horizon")
	// ErrReadOnly is returned by mutating calls on a store opened with
	// OpenReadOnly.
	ErrReadOnly = errors.New("store: store is read-only")
	// ErrClosed is returned by calls on a closed store.
	ErrClosed = errors.New("store: store is closed")
)
