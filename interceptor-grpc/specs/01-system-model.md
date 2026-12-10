# 01. System model

## What the system is

Rollback-recovery with **blocking coordinated checkpointing** plus an **input log
in the proxy** (sender-based message logging).

- **Checkpoint.** Every `CHECKPOINT_INTERVAL` the `snapshotter` closes the gate
  (`IsDoingSnapshot`), waits for in-flight requests to finish
  (`InFlightRequests`, bounded by `SNAPSHOT_DRAIN_TIMEOUT`, default 30 s), reads
  `LatestRequest` and asks `k8s-cr-daemon` for a CRIU dump over gRPC. When the
  daemon answers (`Reply` `completed`) the buffer is marked as snapshotted and the
  gate reopens.
- **Log.** Every state-changing request (any method except `GET`/`HEAD`) is copied
  into an in-memory buffer, with a sequence number, before it is sent to the
  backend (`forwardBuffered`).
- **Recovery.** After a crash the pod is restored from the last checkpoint. The
  interceptor re-queues the requests that came after it and re-sends them one at
  a time (`processQueue`).
- **Detection.** The `heartbeat` (health every 5 s; 2 consecutive
  `connection refused`, or 5 failures, close the gate) detects death. A
  **canary** (key `999999999` with a monotonic counter, written every 5 s)
  detects state regression: reading a value lower than the last one written
  means the backend came back from an older checkpoint, and that alone triggers
  replay (`stateRegressionRecovery`).

Because every input to the backend goes through the interceptor, there are no
orphan processes and no dependencies between processes: the recovery line is the
last checkpoint plus the log. It is the analogue of replicating a state machine
by replay.

## Assumptions correctness rests on

1. **Piecewise determinism.** Re-applying the same inputs in the same order leads
   to the same state.
2. **Single failure.** The backend may fail; the interceptor may not. The log and
   the replay queue live in the interceptor's memory.
3. **One interceptor per backend** (`lastCanary` is per instance, the canary key
   is unique).
4. **Gate closed during snapshot and recovery**, which underpins the watermark
   invariant (see [04](04-canary-blind-window.md) and
   [07](07-changes-and-prs.md)).

The failure cases in [03](03-failure-cases.md) violate one of these assumptions or
the detection that supports them.

## Facts from the code that matter (verified by reading)

- `Handler` holds new requests in a wait loop while `IsDoingSnapshot`,
  `IsRestoringSnapshot` or `IsContainerUnavailable` is set (5 min timeout → 502).
- `UpdateRequestsToSnapshoted` runs inside `Reply`, before the gate reopens.
  `ReplayBufferedRequests` runs inside `ReprocessRequests` /
  `stateRegressionRecovery`, also with the gate closed.
- `ReplayBufferedRequests` has two callers: the gRPC `ReprocessRequests` and
  `stateRegressionRecovery` (canary). The heartbeat's unavailable→available
  transition does **not** replay; a code comment says that was deliberately
  delegated to the canary.
- Replay re-registers each request under a **new number** and sends that number in
  the `Interceptor-Controller` header; nothing in this repository reads that
  header (the `kv` code is not here).
- `forwardBuffered` marks a request `Processed` even when sending it failed (500).
- The recovery queue is drained **serially** (one request at a time, waiting for
  the response); normal requests stay parallel when the queue is empty.
- The benchmark (`kv-python-benchmark`) only issues write `POST`s, with a uniform
  key `randint(0, 1_000_000)` and a random 1024-character value.
