# etharness

A client-side invariant checker for etcd. It hammers an etcd cluster with writes,
linearizable and serializable reads, and watches — while something (fault script,
network partition, compaction, kill -9) breaks the cluster underneath — and reports
whether the client-visible invariants survive.

It answers the question that logs cannot: "did a client ever see a committed value
revert, a stale read exceed the bound, a watch skip events, or a progress notify
claim a revision it had not reached?"

This is a smoke/canary checker, not Jepsen: it records counters and violation
markers in memory, not a full operation history. Use it to catch bugs fast and to
decide whether a full linearizability check is warranted.

## What it checks

| Invariant | How |
|---|---|
| Monotonicity of linearizable reads | A single linearizable reader never sees the counter go backwards. A regression means a committed write was lost after failover. |
| Serializability staleness bound | Serializable reads report `staleSamples`, `maxStale`, and `backwards` — staleness is allowed, but the numbers make degradation visible. |
| Watch completeness | A watcher resumes from its last revision and counts gaps. `gaps > 0` means events were skipped or the resume logic failed. |
| Progress-notify honesty | With `WithProgressNotify()`, any event that arrives after a progress notify with a revision at or below it is recorded as a "progress lie" — the server claimed a sync point it had not reached. |
| Writer liveness | CAS-based monotonic counter (compare-and-swap on the previous value). Write errors are grouped by kind in `errs`. |

## Modes

```
etharness [faults|watch|compact]
```

- `faults` — writer + linearizable reader + serializable reader + watcher. Run this
  where the fault injection happens.
- `watch` — readers + watcher, no writes. Run this on a second host, away from the
  cluster, so the checker's evidence survives cluster damage. Pair it with a writer
  running elsewhere.
- `compact` — writes 100 revisions of `cmp-key`, compacts to current − 50, then
  probes: range from a compacted revision, watch from a compacted revision, watch
  from a live revision. Use it to test compaction handling of client or server.

## Configuration

- `ET_ENDPOINTS` — comma-separated list of client endpoints. Default:
  `127.0.0.1:2390,127.0.0.1:2392,127.0.0.1:2394`.
- `ET_WATCH_FROM_NOW` — when set, the first watch anchors at the current revision
  instead of replaying history (for probing progress notifies on a quiescent key).

## Usage

Single-host smoke test against a local cluster:

```bash
./etharness faults
```

Distributed setup (checker outside the cluster, e.g. a second VPS behind SSH tunnels):

```bash
# host A, where the cluster lives
./etharness faults

# host B, tunnels 127.0.0.1:239x -> cluster client ports
ET_ENDPOINTS=127.0.0.1:2390,127.0.0.1:2392,127.0.0.1:2394 ./etharness watch
```

Both processes dump stats every 10 seconds and on exit (`Ctrl-C`). Violations are
printed as explicit `BUG`, `GAP`, or recovery markers, for example:

```
watch recovered after compaction: jumped to rev 146508, events in [142882..146508] lost
```

## Known limitations

- The writer does not count failed CAS attempts separately — a CAS livelock shows
  up as `writes: ok=0 errs={}` with nothing else.
- `lastWritten` and `linMax` live in process memory: restarting the harness resets
  the baseline.
- No operation history (JSONL) is written; violations are visible only as counters
  and the first 10 messages of each kind.
- The key `fault-counter` is the write target; `cmp-key` belongs to `compact` mode.
  Do not point two independent harness instances at the same key space and expect
  the gap detector to make sense of it.

## Safety

`faults` and `compact` write to and compact the target cluster. Never point them at
a cluster that serves real traffic. `watch` mode only issues reads and is safe as a
canary on a live cluster.

## Origin

Built while probing etcd `3.8.0-alpha.0` (main, `d53e2e0`) on a two-VPS testbed:
3-node cluster in Docker on one host, a remote checker behind WAN tunnels on the
other. It found a real bug — a watcher that dies silently after `ErrCompacted`
because it re-watches from an already-compacted revision forever — which is exactly
the class of failure logs hide.

## Build

```bash
go build -o etharness .
```

Requires Go 1.25+. Depends on `go.etcd.io/etcd/client/v3`.
