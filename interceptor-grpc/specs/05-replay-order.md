# 05. Execution order during replay (case 2)

Status: **mitigated on the interceptor side** (PR #3, open). The `kv` backend still
has to emit the header; its code is **not in this repository**.

## The mechanism

- **Before the failure:** `Handler` → `forwardBuffered` does `Save` (number N) and
  then `sendRequest`, in parallel, one goroutine per request. The number is the
  order in which each request reached `Save`. The order in which the backend
  applies it depends on the goroutine scheduler, the connection pool, kube-proxy,
  the network and the backend's threads.
- **During replay:** entries come out sorted by number and the queue is drained
  serially (`processQueue`), waiting for each response.

The log keeps the messages but **not the order of delivery to the backend**. In
rollback-recovery theory, what must be recorded are the *determinants*, the
non-deterministic events (here, the race between concurrent requests). Without them
replay reproduces *one* possible order, not necessarily the one that happened.

## When it matters

- If A **finished** before B **started**, then `number(A) < number(B)` (B's `Save`
  only happens afterwards). Request-number order respects real-time precedence.
  Divergence can only happen between **concurrent** requests.
- And it only matters if they **do not commute**: two `PUT`s to the same key with
  different values, list append, `CAS`, conditional operations.
- Conditional operations are the worst case: replay can reject what the client was
  told succeeded, or accept what was rejected. The divergence is one of decision,
  not just of value.

Example: A (number 5, `PUT k=1`) and B (number 6, `PUT k=2`) concurrent; the backend
applies B, then A, and ends with `k=1`. After the restore and replay (A, B),
`k=2`. A `GET` before the failure returned 1 and afterwards returns 2 with no write
in between: the full history, including the failure, is not linearizable.

## How likely is it (estimate, not a measurement)

The first estimate assumed 100 thousand keys and half writes; it was wrong. Reading
`benchmark.py`: **all** requests are write `POST`s and the key is uniform
`randint(0, 1_000_000)`.

Model: λ = 1000 req/s, latency 5 ms, keys uniform over 1,000,001, checkpoint every
180 s.

- overlapping pairs per second = λ · (λ·L) / 2 = 2500
- probability of the same key = 1/1,000,000 → 0.0025 pairs/s
- in 180 s: ~0.45 pairs of concurrent writes to the same key; the order only flips
  for some of them (≤ ½).

For the benchmark the risk is low, but it **grows with the square of the rate**
(at 10 thousand req/s, ~45 pairs per interval) and with access concentration (hot
keys, counters, queues). The access pattern of a real workload is not known.

## What was done (PR #3)

An optional contract with the backend: an `X-Apply-Order` header on each request's
response.

- unsigned decimal number from **one counter per backend instance**, taken at the
  point where the effect is applied (inside the critical section that serializes
  writes), strictly increasing, starting at 1;
- kept in memory that goes into the checkpoint, so a restore rewinds it together
  with the data;
- absent, `0` or malformed = "unknown".

**Correction to an earlier idea:** I suggested a per-key version would be enough. It
is not, with this design: the interceptor orders across keys without knowing what a
key is, so the contract requires a global counter per backend.

Interceptor:

- `sendRequest` reads the header (`parseApplyOrder`) into `config.Result.ApplyOrder`.
- `forwardBuffered` records the value in `UpdateRequestToProcessedWithOrder`
  **before** the response is written to the client (the determinant is recorded
  before anyone can observe the effect).
- `collectReprocessable` sorts entries with a known order first, by that order, then
  entries without one, by number. A backend that reports nothing keeps the old
  order.
- No recovery "generation" was needed: a replay takes **all** entries not covered by
  a snapshot at once, and the re-registered ones carry orders from the restored
  counter, so orders from different epochs never mix.

## A gap that stays open

A request in flight when the backend died has no determinant. If a request L already
acknowledged to the client depended on the effect of an in-flight request U (for
example a conditional write), replay puts U after L and L may decide differently. In
the literature this is the orphan problem. It can be closed by holding L's response
until every order smaller than its own has reached the interceptor, at the cost of
head-of-line blocking on the response queue. Not implemented.

## Alternatives considered

| Option | Idea | Cost |
|---|---|---|
| Accept and document | Replay rebuilds *a* valid state, not *the* previous state | Zero; weaker guarantee |
| **Record the determinant** (adopted) | The backend reports the apply order | Backend change; one extra field per entry |
| Serialize conflicting writes in the interceptor | Number order = execution order | Needs to know the key, or serialize everything and cripple throughput |
| Detect divergence | Keep the original response and compare with the re-execution's | Does not fix; only makes it visible |

## Tests

- `TestReplayFollowsBackendApplyOrder`: deterministic scenario (channels, no
  `sleep`). A is held at the backend, B arrives later, is applied first and releases
  A; the backend applied [B, A]. It simulates the crash (backend state and counter
  rewound), replays, and checks that the recovered state equals the earlier one.
  There is a self-check that the setup produced the intended race.
- `TestReplayWithoutApplyOrderDiverges`: the same scenario with a backend that does
  not emit the header. **Skipped by default** (documented limitation);
  `RUN_KNOWN_BUG_TESTS=1` reproduces the divergence (3 out of 3 runs).
- `TestReprocessableFollowsApplyOrder` and
  `TestReprocessableWithoutApplyOrderKeepsRequestOrder`: unit ordering tests.
- Mutation: making replay ignore `ApplyOrder` fails the two active tests.

## How to test beyond what exists (plan)

1. **Randomized test with `-race`:** N goroutines issue operations (write, append,
   `CAS`) over a few keys; the fake backend records the real order; crash and
   replay; assert the final state equals the pre-crash state, repeated thousands of
   times. Varying concurrency and key space allows comparing the observed rate with
   the estimate formula.
2. **On the testbed:** a concentrated key distribution (for example Zipf) in the
   benchmark, kill the pod, compare the store before and after. It requires a state
   dump endpoint in `kv`, which may or may not exist.
3. **Formal history checking:** treat the crash and recovery as part of the history
   and check linearizability with Porcupine (Go) or Jepsen. Cited from general
   knowledge; not verified in this session.
