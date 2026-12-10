# 08. Open items, decisions and unverified assumptions

## Depends on you or on another environment

1. **The `kv` backend returning `X-Apply-Order`.** Without it the interceptor is
   ready but the gain does not exist in practice, and the known-limitation test
   stays skipped. The contract is in the root `README.md` and in
   [05](05-replay-order.md). The `kv` code is not in this repository.
2. **A/B experiment on the testbed.** Nothing done was exercised with real CRIU. The
   image from the `master-prototype` tag serves as a baseline against `main` / the
   branch. Watch for:
   - duplicated or lost requests after the restore;
   - the "Canary not advanced after snapshot" warning, or `canary_advance_failed`
     going up;
   - whether the canary hook delays `Reply` (up to 30 s with traffic closed if the
     backend hangs);
   - the worse `p99.99` from the synthetic test (see
     [02](02-buffer-performance.md)).
3. **Read `k8s-cr-daemon`.** It has never been read. Two assumptions depend on it:
   whether the container is up when `Reply` arrives, and what happens inside the
   dump and the restore.
4. **Review and merge PR #3.**

## Open decisions

| Decision | Options | Note |
|---|---|---|
| Default value of `MAX_BUFFERED_REQUESTS` | 0 (current), or a number derived from the pod's memory | The cap is opt-in today |
| Policy when the cap is hit | 503 (adopted), or accept the OOM risk | Decided: 503 |
| Old branches | Delete `test/replay-order-repro`, `fix/reply-failed-snapshot`, `perf/request-buffer` | Nothing was deleted |
| Persisting the log (case 6b) | Keep in memory, or disk / replicated storage | Architectural change |

## Known risks without a fix

See [03](03-failure-cases.md) for the detail of each.

- **Stable ID across replay** (case 4): replay changes the request number, and the
  backend cannot deduplicate.
- **Recovery queue and metastable failure** (case 5): measure before acting.
- **Phantom writes** (case 3): requests whose send failed stay `Processed`.
- **Orphan gap** ([05](05-replay-order.md)): a request in flight at the crash has no
  order.
- **Single point of failure** (case 6b): the log is memory-only.
- **Detection thresholds** (case 7): ~10 s / ~30 s to close the gate.
- **Effects outside the process** (case 8): documented only.

## Assumptions and limits of what was verified

| Claim | Basis |
|---|---|
| The gate protects clients during snapshot and replay | Reading `Handler`, `Reply`, `ReprocessRequests`, `stateRegressionRecovery` |
| Replay has two callers | Reading the code; the heartbeat transition path delegates to the canary |
| Buffer benchmarks and latency | Measured on this machine (M2); high noise in the old replay |
| p99.99 worse after PR #2 | Measured; **cause not confirmed** |
| Replay-order risk | Estimate, not a measurement; the real workload's key and rate are unknown |
| Canary blind window | Reproduced in a unit test with a fake KV; **not** on the testbed |
| Literature | See the "Verified" column in [06](06-literature.md) |
| `WaitForInFlight` | Same `WaitGroup` pattern as the `snapshotter`, with the theoretical risk of `Add` racing `Wait` |
| `/_internal/stats` | Served on the traffic port; there is no authentication |

## Suggested next steps, in order

1. Review/merge PR #3.
2. Run the testbed experiment (item 2 above), because it decides how much to invest
   in the risks listed.
3. When there is access to `kv`, implement `X-Apply-Order` there and remove the
   `Skip` from the limitation test.
4. Depending on the experiment's result: measure the recovery queue (case 5),
   investigate the `p99.99` with a GC profile, and decide on the stable ID (case 4).
