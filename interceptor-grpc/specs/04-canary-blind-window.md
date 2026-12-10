# 04. Canary blind window (case 1)

Status: **fixed** in PR #2 (commit `8dd7690`, in `main` via `b1fe624`). Not
validated on the testbed.

## The problem

Replay only fires when the canary regresses: the backend returns a value lower than
the last one the interceptor wrote (`checkCanary`).

Right after a snapshot the checkpoint holds exactly the last canary value, `c`,
which equals `lastCanary`. If the pod dies **before the next canary tick (5 s)**
and is restored from that checkpoint, the backend returns `c == lastCanary`:

- no regression is detected, no replay happens;
- the writes accepted between the snapshot and the crash are lost **with no
  visible error**;
- the next snapshot marks those requests as covered and the GC deletes them.

The window is up to ~5 s after each snapshot (from the snapshot completing to the
first tick that writes successfully), and gets longer if `canaryPost` fails under
load (the code does `lastCanary--` and does not advance).

## Why it happens

The detector's invariant is: the live canary value in the backend is always
strictly greater than the value stored in any checkpoint older than the last tick.
That only holds after the first tick following the snapshot.

## The fix

`Reply("completed")` now runs a hook, registered by the `heartbeat`, that performs
a **synchronous** `checkCanary` (read, compare, write `c+1`) before:

1. marking the buffer as snapshotted (`UpdateRequestsToSnapshoted`), and
2. releasing traffic (`IsDoingSnapshot` → `false`).

Any restore from that checkpoint reads `c < c+1` and triggers replay. The order was
chosen deliberately: the canary advances **before** the watermark, so that if a
regression were detected there, replay would still see all the entries.

Details:

- Decoupled with a callback (`crController.RegisterSnapshotCompletedHook`), because
  `heartbeat` already imports `crController`.
- `checkCanary` now runs on two goroutines (the canary loop and `Reply`), so it was
  serialized with `canaryMu`. Without it, a stale read on one side compared with
  the `lastCanary` already advanced by the other would look like a false
  regression and a spurious replay.
- In `main` there was no failure counter; PR #3 adds
  `canary_advance_ok`/`canary_advance_failed` and a log warning when the advance
  fails.
- A snapshot that **fails** does not call the hook: no new checkpoint exists.

## Tests

- `heartbeat/heartBeatMonitor_test.go`: fake KV; two ticks, snapshot, a write
  afterwards, restore of the checkpoint. With the advance the write is replayed
  (`replayed == 1`). The control scenario, without the advance, reproduces the loss
  (`replayed == 0`).
- `crController/crController_test.go`: the hook runs exactly once on `completed`,
  with the gate still closed, and does not run on `failed`.

Test limitation: the positive test calls `checkCanary` directly in place of the
hook; the line in `Monitor` that registers the hook has no test of its own.

## Limits and unverified assumptions

- **It depends on the backend answering at the moment of `Reply`.**
  `k8s-cr-daemon` was not read; it is not known whether the container is up at that
  instant. If the canary read or write fails the blind window stays open until the
  next tick (now with a warning and a counter).
- If the backend hangs (rather than refusing the connection), `Reply` can block up
  to 30 s (the `canaryClient` timeout) with traffic closed.
- Only applies with `HEARTBEAT_ENABLED` (the canary only exists with the heartbeat
  on).
- A late request can be re-executed after the restore even if the checkpoint
  already contained its effect (at-least-once), as in the old code.

## On the watermark and this invariant

The watermark requires that no request has a number `<=` watermark without being in
the buffer. The gate supports that, with **one exception**: the drain is capped
(`SNAPSHOT_DRAIN_TIMEOUT`), and a request still in flight after it can finish after
`Reply`. The first version of PR #2 claimed the gate guaranteed the invariant
without exception; that was wrong and was corrected ("late" requests, see
[03](03-failure-cases.md) case 4).
