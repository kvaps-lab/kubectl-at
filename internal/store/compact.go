package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// compactRecordReserve is the budget reserved for the compact record that
// ends a rewritten log, so the size check accounts for it.
const compactRecordReserve = 128

// keptVersion is one event that survives compaction, with the identity it
// was recorded under.
type keptVersion struct {
	key objectKey
	v   version
}

// Compact applies the retention policy: it drops events the policy no
// longer allows, rewrites the log atomically, and advances the retention
// horizon. See RetentionPolicy for the exact semantics.
//
// Age retention keeps, per object, every version newer than the cutoff
// plus the baseline: the newest version at or before the cutoff, unless it
// is a tombstone (absence needs no baseline). Every instant at or after
// the cutoff therefore still reconstructs exactly. Size retention then
// drops the globally oldest events until the log fits; it is best effort
// and may erode baselines.
func (s *Store) Compact(ctx context.Context, policy RetentionPolicy) (CompactStats, error) {
	if err := ctx.Err(); err != nil {
		return CompactStats{}, err
	}
	now := policy.Now
	if now.IsZero() {
		now = time.Now()
	}
	now = now.UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return CompactStats{}, ErrClosed
	}
	if s.ro {
		return CompactStats{}, ErrReadOnly
	}

	stats := CompactStats{SizeBefore: s.size, Horizon: s.horizon}

	var cutoff time.Time
	if policy.MaxAge > 0 {
		cutoff = now.Add(-policy.MaxAge)
	}

	kept := make([]keptVersion, 0, s.events)
	dropped := 0
	for key, h := range s.keys {
		vs := h.versions
		i := 0
		if policy.MaxAge > 0 {
			i = sort.Search(len(vs), func(j int) bool { return vs[j].t.After(cutoff) })
			if i > 0 {
				baseline := vs[i-1]
				if baseline.del {
					dropped += i
				} else {
					kept = append(kept, keptVersion{key: key, v: baseline})
					dropped += i - 1
				}
			}
		}
		for _, v := range vs[i:] {
			kept = append(kept, keptVersion{key: key, v: v})
		}
	}

	newHorizon := s.horizon
	if policy.MaxAge > 0 && cutoff.After(newHorizon) {
		newHorizon = cutoff
	}

	bmLines, err := s.encodeBookmarks()
	if err != nil {
		return CompactStats{}, err
	}

	if policy.MaxBytes > 0 {
		total := int64(compactRecordReserve)
		for _, l := range bmLines {
			total += int64(len(l))
		}
		for _, kv := range kept {
			total += kv.v.n
		}
		if total > policy.MaxBytes {
			// Drop the globally oldest events first; ties break
			// deterministically by object identity.
			sort.Slice(kept, func(a, b int) bool {
				if !kept[a].v.t.Equal(kept[b].v.t) {
					return kept[a].v.t.Before(kept[b].v.t)
				}
				ka, kb := kept[a].key, kept[b].key
				if ka.namespace != kb.namespace {
					return ka.namespace < kb.namespace
				}
				if ka.name != kb.name {
					return ka.name < kb.name
				}
				if ka.group != kb.group {
					return ka.group < kb.group
				}
				return ka.resource < kb.resource
			})
			var newestDropped time.Time
			for total > policy.MaxBytes && len(kept) > 0 {
				d := kept[0]
				kept = kept[1:]
				total -= d.v.n
				dropped++
				if d.v.t.After(newestDropped) {
					newestDropped = d.v.t
				}
			}
			if newestDropped.After(newHorizon) {
				newHorizon = newestDropped
			}
		}
	}

	stats.DroppedEvents = dropped
	stats.Horizon = newHorizon

	if dropped == 0 && newHorizon.Equal(s.horizon) {
		stats.KeptEvents = s.events
		stats.SizeAfter = s.size
		return stats, nil
	}

	if err := s.rewrite(kept, bmLines, newHorizon, now); err != nil {
		return CompactStats{}, err
	}

	stats.KeptEvents = s.events
	stats.SizeAfter = s.size
	return stats, nil
}

// rewrite atomically replaces the log with one containing only the kept
// events (in their original append order), the latest bookmark per
// resource and a compact record carrying the new horizon. The in-memory
// index is rebuilt with the new offsets.
func (s *Store) rewrite(kept []keptVersion, bmLines [][]byte, horizon, now time.Time) error {
	sort.Slice(kept, func(a, b int) bool { return kept[a].v.off < kept[b].v.off })

	tmpPath := filepath.Join(s.dir, tmpName)
	tmp, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("store: compact: %w", err)
	}
	fail := func(err error) error {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}

	newKeys := make(map[objectKey]*keyHistory, len(s.keys))
	var off int64
	for _, kv := range kept {
		line := make([]byte, kv.v.n)
		if _, err := s.f.ReadAt(line, kv.v.off); err != nil {
			return fail(fmt.Errorf("store: compact read: %w", err))
		}
		if _, err := tmp.Write(line); err != nil {
			return fail(fmt.Errorf("store: compact write: %w", err))
		}
		h := newKeys[kv.key]
		if h == nil {
			h = &keyHistory{}
			newKeys[kv.key] = h
		}
		h.insert(version{t: kv.v.t, rv: kv.v.rv, del: kv.v.del, off: off, n: kv.v.n})
		off += kv.v.n
	}
	for _, l := range bmLines {
		if _, err := tmp.Write(l); err != nil {
			return fail(fmt.Errorf("store: compact write bookmark: %w", err))
		}
		off += int64(len(l))
	}
	cl, err := encodeRecord(record{Kind: kindCompact, Time: now, Horizon: &horizon})
	if err != nil {
		return fail(fmt.Errorf("store: compact encode: %w", err))
	}
	if _, err := tmp.Write(cl); err != nil {
		return fail(fmt.Errorf("store: compact write horizon: %w", err))
	}
	off += int64(len(cl))
	if err := tmp.Sync(); err != nil {
		return fail(fmt.Errorf("store: compact sync: %w", err))
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("store: compact close: %w", err)
	}
	logPath := filepath.Join(s.dir, logName)
	if err := os.Rename(tmpPath, logPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("store: compact rename: %w", err)
	}
	if err := syncDir(s.dir); err != nil {
		return fmt.Errorf("store: compact sync dir: %w", err)
	}
	newF, err := os.OpenFile(logPath, os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("store: compact reopen: %w", err)
	}
	_ = s.f.Close()
	s.f = newF
	s.keys = newKeys
	s.size = off
	s.horizon = horizon
	s.events = 0
	s.oldest = time.Time{}
	s.newest = time.Time{}
	for _, h := range newKeys {
		for _, v := range h.versions {
			s.events++
			if s.oldest.IsZero() || v.t.Before(s.oldest) {
				s.oldest = v.t
			}
			if v.t.After(s.newest) {
				s.newest = v.t
			}
		}
	}
	return nil
}

// encodeBookmarks renders the latest bookmark of every resource as log
// lines, sorted by resource for determinism.
func (s *Store) encodeBookmarks() ([][]byte, error) {
	ids := make([]resourceID, 0, len(s.bookmarks))
	for id := range s.bookmarks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if ids[i].group != ids[j].group {
			return ids[i].group < ids[j].group
		}
		return ids[i].resource < ids[j].resource
	})
	lines := make([][]byte, 0, len(ids))
	for _, id := range ids {
		b := s.bookmarks[id]
		line, err := encodeRecord(record{
			Kind:     kindBookmark,
			Time:     b.t,
			Group:    id.group,
			Resource: id.resource,
			RV:       b.rv,
		})
		if err != nil {
			return nil, fmt.Errorf("store: encode bookmark: %w", err)
		}
		lines = append(lines, line)
	}
	return lines, nil
}
