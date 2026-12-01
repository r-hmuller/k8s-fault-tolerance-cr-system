# specs: findings from the interceptor analysis

Record of the findings from a session of analysis, optimization and hardening of
`interceptor-grpc`. Each file stands on its own; this page is the index and
carries the overall status.

Status as of 2026-11-30. Code analysed: `main` at `8eef1a4` (tag/release
`master-prototype`) and the branches/PRs described in
[07-changes-and-prs.md](07-changes-and-prs.md).

| File | Contents |
|---|---|
| [01-system-model.md](01-system-model.md) | What the system is, in theoretical terms, and the assumptions its correctness rests on |
| [02-buffer-performance.md](02-buffer-performance.md) | Analysis and measurements of the request buffer, before and after |
| [03-failure-cases.md](03-failure-cases.md) | The 9 failure cases identified and the status of each |
| [04-canary-blind-window.md](04-canary-blind-window.md) | Case 1 in detail: silent loss of writes right after a snapshot |
| [05-replay-order.md](05-replay-order.md) | Case 2 in detail: execution order during replay, and the `X-Apply-Order` contract |
| [06-literature.md](06-literature.md) | References, with what was and was not verified |
| [07-changes-and-prs.md](07-changes-and-prs.md) | What was changed, where, and how it was verified |
| [08-open-items.md](08-open-items.md) | What is left, open decisions, unverified assumptions |

## Summary in ten lines

1. The system is rollback-recovery with coordinated checkpointing (CRIU) plus an
   input log in the proxy; replay assumes that re-applying the same requests in
   the same order rebuilds the state.
2. The request buffer was reworked (shards, atomic state, snapshot watermark):
   the snapshot transition went from O(N) to O(1) and the hot path from 7 to 1
   allocation. **But** in production the traffic gate already protected clients
   during snapshot and replay, so the gain is CPU / allocations / shorter
   unavailability window, not client-visible latency.
3. Most serious finding: after a snapshot there was a window of up to ~5 s in
   which a crash restored the checkpoint without the regression being detected,
   silently losing writes. **Fixed** (PR #2).
4. Replay re-applies requests in the order the interceptor saw them, not the
   order the backend applied them; for concurrent operations that do not commute
   the recovered state can diverge. **Mitigated on the interceptor side**
   (PR #3, open), but it depends on the `kv` backend emitting `X-Apply-Order`,
   and its code is not in this repository.
5. The buffer could grow until the interceptor, which holds the only copy of the
   log, ran out of memory. There is now an optional cap that answers 503
   (PR #3).
6. **None of this was validated on the testbed** (CRIU, `k8s-cr-daemon`, a real
   cluster). There are only unit tests, benchmarks and mutation checks.
7. `k8s-cr-daemon` was never read; two assumptions depend on it.
8. The real guarantee of the system is at-least-once, with no deduplication
   possible at the backend (replay changes the request number).
9. Pending decisions: default value of the buffer cap, stable request ID across
   replay, limits on the recovery queue.
10. Details, numbers and limits are in the other files. Where something is a
    hypothesis or unverified, the text says so.
