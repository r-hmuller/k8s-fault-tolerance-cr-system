# 03. Failure cases

Result of the theoretical analysis of the system, cross-checked against the code.
The cases come from reading and reasoning; **none was reproduced on the
testbed**. Cases 1, 2 and 9 were reproduced in unit tests with a fake backend.

Status legend: **fixed** (in `main`), **mitigated** (in an open PR, not validated
on the testbed), **open**.

| # | Case | Severity | Status |
|---|---|---|---|
| 1 | Canary blind window after a snapshot | High (silent loss) | **fixed** (PR #2) |
| 2 | Different execution order during replay | Medium to high (load dependent) | **mitigated** in the interceptor (PR #3); depends on `kv` |
| 3 | Phantom responses and writes | Medium | open |
| 4 | Duplicate execution, no way to deduplicate | Medium | open (partly documented) |
| 5 | Metastable failure after recovery | Medium | open (measure first) |
| 6a | Buffer grows without limit → OOM | High (loses the log) | **mitigated** (PR #3, opt-in) |
| 6b | Interceptor is a single point of failure | Inherent | open (architecture) |
| 7 | Failure detection is heuristic | Low to medium | open |
| 8 | Effects outside the process | Inherent | documented |
| 9 | In-flight requests race with replay | Medium | **mitigated** (PR #3) |

## 1. Canary blind window

See [04](04-canary-blind-window.md).

## 2. Different execution order during replay

Requests run in parallel before the failure and are re-applied serially, in the
order of their numbers (the order in which the interceptor saw them). For
concurrent requests that **do not commute** (two `PUT`s to the same key, list
append, `CAS`, conditional operations) the recovered state can diverge from the
pre-failure one. See [05](05-replay-order.md).

## 3. Phantom responses and writes

- Replay discards the response (the client was already answered) and the
  re-execution may return something different from what the client saw; the final
  state reflects the second execution.
- `forwardBuffered` marks a request `Processed` even when sending it failed (500).
  During an outage the client gets an error and the write is later applied by a
  replay: a "phantom write".
- Possible fix: store the result and treat a send failure as its own state. It
  changes the semantics; it requires defining what a partial failure is.

## 4. Duplicate execution and unstable ID

Duplicates arise in three situations: a "late" request (see below), a client that
retries after a timeout, and replaying something the checkpoint already held. The
interceptor sends the request number in the `Interceptor-Controller` header, but
replay **re-registers under a new number**, so even a backend that wanted to
deduplicate by that ID could not.

- Interceptor-side fix (not done): keep the original ID through replay and send
  it in a header. It only removes duplicates if the backend also deduplicates.
- **"Late" request.** With the watermark, a request still in flight when the
  snapshot was taken (the drain is capped at 30 s) and that finishes after `Reply`
  would be treated as already covered and collected, although the checkpoint may
  not contain its effect. The old code "resurrected" it as `Processed`. Handled in
  PR #2: such requests (`lateEpoch`) stay reprocessable until the next completed
  snapshot. Consequence: re-execution is possible (at-least-once).

## 5. Metastable failure after recovery

During and after replay everything goes through the queue, which is drained
**serially**. If the arrival rate exceeds `1/latency`, the queue grows faster than
it empties, and new requests also enter it (`QueueLength > 0`), feeding the
problem after the original cause is gone. The code already has a comment
describing this loop when checkpointing is off.

Open. Measure first (load above `1/latency` during a replay, see whether the queue
drains); only then choose between a cap with 503 or drain with bounded concurrency
where ordering allows.

## 6a. Unbounded buffer

If snapshots fail repeatedly with checkpointing on, the buffer is never collected
(`Processed` is only collected with checkpointing off) and grows until the
interceptor runs out of memory, taking the only copy of the log with it. Mitigated
in PR #3 by `MAX_BUFFERED_REQUESTS` (default 0 = unlimited): above the cap new
writes get 503; reads and replay are never refused. Details and sizing notes in
[07](07-changes-and-prs.md).

## 6b. Single point of failure

The log and the replay queue are only in the interceptor's memory; there is one
interceptor per backend. If it dies there is nothing to re-execute. Persisting the
log on disk or in replicated storage is a large architectural change.

## 7. Heuristic detection

In an asynchronous system slow cannot be told apart from dead. The gate closes
after ~10 s (2 consecutive `connection refused` at 5 s) or ~30 s (5 failures); a
short outage may not even close it. The canary is the arbiter of state regression;
its blind window was case 1. I did not change the thresholds.

## 8. Effects outside the process

The checkpoint captures process memory, not the clock, randomness or external
systems. Re-execution may diverge or duplicate external effects. Documented in the
README; no fix possible within this design.

## 9. In-flight requests race with replay

When regression was detected, requests that had already passed the gate kept
running against the restored state in parallel with replay, and could overtake the
older ones. Mitigated in PR #3: `stateRegressionRecovery` waits for
`InFlightRequests` (capped by `SNAPSHOT_DRAIN_TIMEOUT`) before re-queueing.

Caveat: the `WaitGroup` uses the same pattern as the `snapshotter`, which has the
theoretical risk of `Add` racing with `Wait` if a request passes the gate exactly
when the counter is zero.
