# k8s-fault-tolerance-cr-system

Fault tolerance and live migration of stateful pods on Kubernetes via
container **checkpoint/restore** (CRIU + CRI-O). This repository unifies the
three components of the system into a single project for reference and
citation.

## Architecture

A gRPC/HTTP **interceptor** sits in front of the stateful workload. It triggers
checkpoints of the running pod, monitors backend health, and replays in-flight
requests after a restore, so that the service survives node failure or
migration with minimal disruption. The actual checkpoint/restore work is
performed by a **node-level daemon** that drives CRI-O/CRIU and publishes the
resulting checkpoint images to a registry. A **key-value workload and
benchmark** is used to measure latency and availability under
checkpoint/restore.

```
            client requests
                  │
                  ▼
        ┌───────────────────┐      gRPC       ┌────────────────────┐
        │  interceptor-grpc │ ───────────────▶│   k8s-cr-daemon    │
        │  (proxy / control)│   snapshot req  │ (node CRIU/CRI-O)  │
        └───────────────────┘                 └────────────────────┘
                  │                                      │
                  ▼                                      ▼
        stateful workload pod                 checkpoint image → registry
                  ▲
                  │  load / measurement
        ┌───────────────────┐
        │ kv-python-benchmark│
        └───────────────────┘
```

## Components

### `interceptor-grpc/` (Go)
gRPC/HTTP interceptor that fronts the workload. Responsibilities:
- queues and reprocesses in-flight requests, draining and replaying them on recovery;
- triggers pod snapshots and talks to the daemon over gRPC (`crController`);
- monitors backend health via heartbeat and gates traffic / canary verdicts during transitions.

### `k8s-cr-daemon/` (Go)
Node-level daemon exposing a gRPC `SnapshotRPCService`. It checkpoints and
restores pods through CRI-O/CRIU and builds/pushes the checkpoint images to the
cluster registry.

### `kv-python-benchmark/` (Python)
Key-value HTTP workload plus an async load generator used to evaluate the
system. It records per-request `ts,lat,status` timelines and latency
percentiles to quantify availability and tail latency during
checkpoint/restore events.

## Repository layout

| Path | Language | Role |
|------|----------|------|
| `interceptor-grpc/` | Go | Request proxy and checkpoint/restore controller |
| `k8s-cr-daemon/`    | Go | Node-level CRIU/CRI-O checkpoint/restore daemon |
| `kv-python-benchmark/` | Python | Workload and benchmark client |
| `deploy-experiments/` | Shell / Ansible / Python | Cluster provisioning, deployment, benchmark campaigns and analysis |

Each component keeps its own build files (`go.mod` / `requirements.txt`) and can
be built independently from its subdirectory.

## Guarantees and assumptions

The system is **checkpoint + input-log rollback recovery**: the interceptor
periodically checkpoints the backend pod (CRIU), logs every state-changing
request (everything but `GET`/`HEAD`) in memory, and after a restore from an
older checkpoint re-sends the logged requests that the checkpoint does not
cover. What this does and does not promise:

- **At-least-once, not exactly-once.** A request can be executed twice: a
  client that retries after a timeout, a request still in flight when a
  snapshot was taken (`SNAPSHOT_DRAIN_TIMEOUT`), or a replay of something the
  checkpoint already held. Replayed requests are re-registered under a new
  number, so the backend cannot deduplicate them by the `Interceptor-Controller`
  header.
- **Replay order.** Requests ran concurrently before the failure but are
  replayed one at a time. If the backend reports the order in which it applied
  each request (`X-Apply-Order`, see below) the replay follows it. Otherwise it
  follows the order in which the interceptor saw the requests, which can differ
  from the execution order for *overlapping* requests; that only matters when
  such requests do not commute (e.g. two writes to the same key, appends,
  compare-and-set). The workload should either be commutative or report
  `X-Apply-Order`.
- **Responses are not replayed.** The original client was already answered; the
  replayed execution's result is discarded and may differ from what that client
  saw. A request that failed with an error during an outage is still logged and
  may be applied by a later replay.
- **Failure model.** One failure at a time: the backend can fail, the interceptor
  cannot. The log lives in the interceptor's memory, and so does the replay
  queue. If the interceptor dies, or the log grows until it runs out of memory,
  there is nothing to replay (see "Bounding the log" below). There is a single
  interceptor per backend.
- **Detecting a restore.** A canary key with a monotonic counter is written
  every 5 s; a read lower than the last written value means the backend came
  back from an older checkpoint and triggers the replay. The canary is also
  advanced when a snapshot completes, before traffic is released, so a crash
  right after a snapshot is detected too (requires `HEARTBEAT_ENABLED`).
- **Out-of-process effects** (clocks, randomness, calls to other systems) are
  not rolled back or reproduced by a replay.

### Bounding the log

The log is the only copy of the requests since the last snapshot, and it lives
in the interceptor's memory, so letting it grow until the process is killed
loses exactly what recovery needs. Set `MAX_BUFFERED_REQUESTS` (default `0` =
unlimited) to cap the number of entries: once the buffer holds that many, new
state-changing requests are refused with `503 Service Unavailable` before they
reach the application, and reads (`GET`/`HEAD`, never buffered) keep working.

- The count includes entries already covered by a snapshot that the garbage
  collector (every 60 s) has not removed yet, so size the cap for
  `request rate x (checkpoint interval + 60 s)` plus headroom, or it will refuse
  traffic while snapshots are healthy.
- The recovery replay is never refused: it re-registers entries it has just
  taken out of the buffer. New traffic admitted in the meantime can therefore
  push the count above the cap by up to the size of one replay; the cap is a
  soft bound for that case.
- `GET /_internal/stats` shows `buffer.total`, `buffer.limit` and
  `counters.rejected_requests`.

### `X-Apply-Order` (optional backend contract)

A backend can make the replay reproduce its real execution order by returning,
on the response to each request, the header `X-Apply-Order: <n>` where `n` is:

- a decimal unsigned integer from **one counter per backend instance**, taken at
  the point where the request's effect is applied (inside the critical section
  that serializes writes), strictly increasing, starting at 1;
- kept in the backend's checkpointed memory, so a restore rewinds it together
  with the data (a per-key version is not enough: the interceptor orders across
  keys without knowing what a key is);
- absent, `0` or malformed means "unknown": such requests are replayed after the
  ones that have an order, by request number.

Known gap: a request that was still in flight when the backend died has no
order, and an acknowledged request may have depended on its effect.

### Inspecting the interceptor

`GET /_internal/stats` (same port as the proxy) returns JSON with the buffer
(pending / processed / snapshotted entries, latest request, snapshot watermark
and epoch), the recovery queue length, the gate flags, and counters for
snapshots, state regressions, replayed requests, in-flight wait timeouts and
canary advances.

## Reproducing the experiments

See [`TESTING.md`](TESTING.md) for the end-to-end walkthrough (testbed topology,
prerequisites, deployment, benchmark invocation and output format). The
automation that drives our runs lives in
[`deploy-experiments/`](deploy-experiments/).

## Citation

See [`CITATION.cff`](CITATION.cff), or use the **"Cite this repository"** button
on GitHub.
