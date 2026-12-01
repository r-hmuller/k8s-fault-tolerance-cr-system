# 02. Request buffer performance

File analysed: `interceptor-grpc/config/requestMutexes.go`. Measurements on an
Apple M2 (8 CPUs), Go 1.27, `go test -bench`, median of 3 runs unless noted. The
raw numbers were left in the session scratchpad (`bench_before.txt`,
`bench_after.txt`, `lat_before.txt`, `lat_after.txt`) and are **not** in the
repository.

## How it was

- Two `sync.Map`s (`requestsMap` with the `*BufferedRequest`s, `processedMap`
  with the state) plus a global `sync.RWMutex` around them.
- The state existed twice (`processedMap[num]` and `BufferedRequest.State`) and
  every transition wrote to both.
- `UpdateRequestsToSnapshoted` ran `Range` over the whole `processedMap`, with a
  `Store` and an exclusive `Lock` **per entry**.
- `GetReprocessableRequests` held the `RLock` during the `Range`, the per-entry
  `Load` and the `sort`.
- Replay called `RemoveRequestFromBuffer` per entry: N acquisitions of the `Lock`.
- `ClearRequestsMap` deleted everything inside a single global `Lock`.
- `sync.Map` is optimized for keys written once and read many times; here the
  pattern was the opposite (many `Store`/`Delete` of new keys).

## What changed

64 shards (each with its own mutex and a `map`), atomic state on the entry itself,
no `processedMap`; the snapshot transition is a single atomic watermark advance;
`ClearRequestsMap` locks one shard at a time; new `TakeReprocessableRequests`
(collects and removes atomically, sorts outside the locks). Details in
[07](07-changes-and-prs.md).

## Results

| Operation | Before | After |
|---|---|---|
| Save + Process (1 CPU / 8 CPUs) | 1.1 µs / 849 ns | 585 ns / 329 ns in the comparison run (288 / 150 ns in a later run, quieter machine) |
| Allocations per Save + Process | 7 | 1 |
| `UpdateRequestsToSnapshoted`, N=100k | ~30 ms, 100k allocs | O(1), 0 allocs |
| GC (`clearRequestsOnce`), N=100k | 44 ms (31 ms with 8 CPUs) | 8 ms (5.7 ms with 8 CPUs), 0 allocs |
| `GetReprocessableRequests`, N=100k | 34 to 55 ms | 22 ms (after pre-allocating the slice) |
| Full replay, N=10k | 6.8 ms, 55k allocs | 4.2 ms, 10k allocs |
| Full replay, N=100k | 122 to 136 ms, 560k allocs | 64 to 88 ms, 100k allocs |
| `GetRequestStats`, N=1k | 6 to 8 µs | 15 to 18 µs (**worse**: 64 locks) |
| `GetRequestStats`, N=100k | 4.4 ms | 3.1 ms |

Method notes: the old replay benchmark is very noisy (the same machine gave 34 ms
and 55 ms in different runs); treat those values as an order of magnitude. The
first version of `GetReprocessableRequests` was up to 2× slower than the old one
at small N; pre-allocating the slice (estimate `requestNumber - watermark`, cap
2^20) fixed that.

## Hot-path tail latency (synthetic test)

`TestHotPathLatency` (opt-in: `LATENCY_TEST=1`), 8 workers, 3 s per scenario,
Save + Process measured per operation.

| Scenario (100k preloaded) | p99 before → after | p99.9 before → after |
|---|---|---|
| no sweep | 79 µs → 2.3 µs | 174 µs → 201 µs |
| snapshot sweep | 111 µs → 3.2 µs | 249 µs → 273 µs |
| replay (`GetReprocessable`) | 85 µs → 3.0 µs | **52 ms → 452 µs** |
| GC under traffic | 92 µs → 1.4 µs | 191 µs → 310 µs |

Throughput in the replay scenario went from ~79 thousand to ~5.7 million
operations in 3 s.

### Caveats left open

- **p99.99 got worse** in the no-sweep scenario (from ~0.5 to 0.8 ms to ~5 ms) and
  p99.9 rose slightly. **Unconfirmed** hypothesis: the new code performs ~2.7×
  more operations in the same 3 s, so the buffer grows more (no GC runs in the
  test), with more map rehashing and GC pauses. A profile is missing.
- `max` stays at 40 to 77 ms on both sides, including the no-sweep scenario: it
  looks like a scheduler/GC floor and cannot be attributed to the buffer.
- The test measures hot-path throughput and tail; it does not measure the effect
  on the end-to-end time of a real request (see below).

## Important correction: the gate protects clients

The first reading concluded that replay and snapshot blocked the hot path for
tens of ms. That holds for the **synthetic** scenario (8 workers contending on the
mutex during the sweep), not for production:

- `UpdateRequestsToSnapshoted` runs in `Reply`, before `IsDoingSnapshot` goes
  `false`; `Handler` keeps new requests waiting.
- Replay runs with `IsRestoringSnapshot` / `IsContainerUnavailable` set, for the
  same reason.

So in production the cost of these sweeps shows up as **time added to the
unavailability window** (25 to 30 ms with 100k entries in the old code, small next
to a CRIU dump), not as client latency. What actually competes with live traffic
is `ClearRequestsMap` (every 60 s) and, during replay, the queue workers.

Also, the latency of a real request is dominated by `sendRequest` to the
application (milliseconds). The microsecond gains here are mostly CPU and
allocations; they are unlikely to change what the client sees.

## How to reproduce

```bash
cd interceptor-grpc
go test ./config -run '^$' -bench . -benchmem -cpu 1,8 -count 3
LATENCY_TEST=1 go test ./config -run TestHotPathLatency -v -count=1
```

(Files: `config/requestMutexes_bench_test.go`, `requestMutexes_latency_test.go`
and `requestMutexes_reset_test.go`.)
