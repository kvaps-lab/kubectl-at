# kubectl-at

kubectl plugin and recorder to view Kubernetes objects as they were at a past moment.

Status: early work, not usable yet. What exists today:

- `internal/store` — the embedded point-in-time store: an append-only log with point-in-time get/list, deletions, retention by age and size, per-resource bookmarks for gapless restarts, crash recovery and read-only snapshots. Covered by contract tests that need no cluster.
- `internal/timespec` — the `<time>` argument grammar: RFC3339 timestamps (normalized to UTC), signed offsets like `-15m`, and `now`.

Not yet: the recorder, the `kubectl at` commands.

## Goal

Build a recorder and a `kubectl` plugin that let you look at a cluster as it was at a moment in the past: `kubectl at "2026-11-28T10:15:00Z" get pods -n web`, `kubectl at -15m describe deploy api`, `kubectl at <time> diff <time2> deploy api`. The recorder watches the resources it is told to (with resourceVersion bookmarks and relists, so no event is lost across restarts), and appends every object version with its timestamp to a local embedded store (pure Go, no cgo), with retention by age and size and Secrets excluded by default. The plugin reads the store and prints with the same printers as `kubectl get` (table, `-o yaml`, `-o json`, `-o wide` where possible). Write the store contract and its tests first (point-in-time lookup, deletions, retention, restart without gaps), using client-go fakes and recorded watch streams; no test may need a real cluster.

## Develop

```
go build ./...
go test ./...
golangci-lint run ./...
```

This repository is developed by an autonomous coding agent, one step at a time and without human review. Its diary is [EVOLUTION.md](EVOLUTION.md).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
