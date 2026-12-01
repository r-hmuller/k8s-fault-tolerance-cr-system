# 07. Changes, PRs and how they were verified

## Timeline in the repository

| Item | Status | Detail |
|---|---|---|
| Release/tag `master-prototype` | Created | Points to `8eef1a4` (tip of `main` before PR #2). No release or tag existed before |
| PR #1 | Merged | "Only mark requests as snapshotted when the snapshot completed" (before this session) |
| PR #2 | **Merged** at `b1fe624` | Sharded buffer, O(1) snapshot, "late" requests, canary blind window |
| PR #3 | **Open**, branch `feat/replay-hardening`, commit `b9e8c60` | Replay by apply order, wait for in-flight, `/_internal/stats`, buffer cap, `stateAt`, README |

Local branches left over (nothing was deleted): `fix/reply-failed-snapshot` (old,
merged), `perf/request-buffer` (merged), `test/replay-order-repro` (redundant: the
test went into `feat/replay-hardening`).

## PR #2: the buffer

In `config/requestMutexes.go`:

- 64 shards (`numShards` a power of two, `num & 63`), each with an `RWMutex` and a
  `map[uint64]*BufferedRequest`, padded against false sharing.
- Atomic `BufferedRequest.state`; the `State` field is gone and became the
  `State()` method (nothing outside `config` used it; `k8s-cr-daemon` does not
  import that package).
- **Snapshot watermark** (`snapshotWatermark`, only moves forward): everything `<=`
  the watermark is `Snapshoted`. `UpdateRequestsToSnapshoted` is a max-CAS plus
  `snapshotEpoch++`.
- **Late requests** (`lateEpoch`): a request that finishes
  (`UpdateRequestToProcessed`) after the watermark already passed its number stays
  reprocessable and outside the GC until the next completed snapshot. It preserves
  the old code's behavior (which "resurrected" it as `Processed`), trading silent
  loss for re-execution.
- `ClearRequestsMap` locks one shard at a time; `clearRequestsOnce` was extracted so
  it can be measured.
- `TakeReprocessableRequests`: collects and removes atomically, sorts after releasing
  the locks. Replay now uses it: two concurrent replays (gRPC and canary) no longer
  enqueue the same request twice, and there is no longer an exclusive `Lock` per
  entry.
- **Canary advanced when the snapshot completes** (see
  [04](04-canary-blind-window.md)).

Verification: `go vet` and `go test ./... -race`. New tests for the watermark
semantics, the exclusivity of `Take` with 8 goroutines, the GC rules (checkpoint on
and off), the late case (verified as failing without the fix) and the canary.

## PR #3 (open)

1. **Replay in the backend's apply order** (`X-Apply-Order`): see
   [05](05-replay-order.md). `config.ApplyOrderHeader`, `Result.ApplyOrder`,
   `BufferedRequest.applyOrder`, ordering in `collectReprocessable`.
2. **Wait for in-flight requests before replay:**
   `crController.WaitForInFlight(timeout)`, called in `stateRegressionRecovery` with
   `SNAPSHOT_DRAIN_TIMEOUT`. If it times out it proceeds with a warning and a
   counter.
3. **`GET /_internal/stats`** (`interceptor/stats.go`), on the traffic port, like the
   existing `/_internal/pod/...` routes. It returns the buffer (pending, processed,
   snapshotted, reprocessable, total, limit, latest request, watermark, epoch), queue
   length, gate flags and counters (`snapshots_completed/failed`,
   `state_regressions`, `replayed_requests`, `in_flight_wait_timeouts`,
   `canary_advance_ok/failed`, `rejected_requests`). The counters live in
   `crController/metrics.go`.
4. **`MAX_BUFFERED_REQUESTS`** (default 0 = unlimited):
   - `TrySaveRequestToBuffer(data, limit)` reserves the slot atomically (increments
     the counter and backs out if over the limit), so it cannot overshoot under
     concurrency;
   - `bufferedCount` is maintained by `removeLocked` (every delete goes through it;
     removing twice does not free two slots);
   - `forwardBuffered(data, replay)`: new traffic is refused with **503** before it
     reaches the application; **replay (`RespCh == nil`) is never refused**, since
     refusing it would silently lose it. Reads are not buffered and are unaffected;
   - the log warning is emitted once per episode.
5. **`stateAt(watermark)`:** a single definition of state, used by `State()`,
   `GetRequestStats`, `collectReprocessable` and `clearRequestsOnce`, each sweep
   reading the watermark once. The previous `State()` read the watermark twice and
   could see two values if a snapshot completed between the reads.
6. **Extras:** a "Guarantees and assumptions" section in the root `README.md`, a
   `MAX_BUFFERED_REQUESTS` row in `TESTING.md`, `.gitignore` with `.DS_Store`.

### Notes on configuring the cap

- The count includes entries already covered by a snapshot that the GC (every 60 s)
  has not yet removed. Size it for `rate × (checkpoint interval + 60 s)` with
  headroom, or requests will be refused while snapshots are healthy.
- Replay can push the count above the cap by up to one replay: the limit is "soft"
  in that case.
- The default (0, unlimited) is my choice, so behavior does not change without
  configuration; I do not know the pod's memory.

## Verification by mutation

For each new behavior I deliberately broke the code and confirmed that the matching
test fails:

| Mutation | Test that failed |
|---|---|
| Replay ignores `ApplyOrder` | `TestReplayFollowsBackendApplyOrder`, `TestReprocessableFollowsApplyOrder` |
| Recovery does not wait for in-flight | `TestRegressionRecoveryWaitsForInFlightRequests` |
| Stats ignore late requests | `TestViewsOfTheBufferAgree` |
| A double remove frees two slots | `TestTrySaveRespectsLimitAndSlotsAreFreed` |
| Replay subject to the cap | `TestBufferLimitRefusesNewWritesWith503ButNeverTheReplay` |

A first version of the last test did **not** catch the mutation: replay frees its own
slots before re-registering and never reached the cap. It was rewritten to fill the
buffer with new traffic in the middle of the replay.

## Repository access

The machine's only SSH key authenticates as `rodrigomuller-tb`, which has no
permission on `r-hmuller/k8s-fault-tolerance-cr-system`. Only the repository's
**local** configuration was changed: `origin` was switched to HTTPS, with a local
credential helper that calls `gh auth token --user r-hmuller` on demand (the token is
not stored). Nothing global was changed. The alternative is to add an SSH key to the
`r-hmuller` account.
