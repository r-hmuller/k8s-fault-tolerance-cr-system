package config

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	Pending = iota
	Processed
	Snapshoted
)

// numShards must be a power of two (shardFor masks with numShards-1).
// Request numbers are sequential, so they spread evenly across shards.
const numShards = 64

// BufferedRequest stores a copy of the request data for potential reprocessing.
// It must never hold the live *http.Request or http.ResponseWriter: both die
// when the handler returns (Go finalizes the response and recycles them).
//
// Data and RequestNumber are immutable after creation, so a *BufferedRequest
// handed out by this package can be read without synchronization.
type BufferedRequest struct {
	Data          RequestData
	RequestNumber uint64
	state         atomic.Int32

	// lateEpoch is non-zero for a "late" request: one that finished
	// (UpdateRequestToProcessed) only after the watermark had already passed
	// its number, i.e. it was still in flight when the snapshot was taken
	// (drain timeout) so the checkpoint may not contain its effect. It holds
	// snapshotEpoch+1 at that moment and stays reprocessable until another
	// snapshot completes (see isLate).
	lateEpoch atomic.Uint64

	// applyOrder is the order in which the backend applied this request
	// (ApplyOrderHeader); 0 means unknown (still in flight, failed, or the
	// backend does not report it). The replay follows it, see collectReprocessable.
	applyOrder atomic.Uint64
}

// ApplyOrder returns the backend's apply order for this request, 0 if unknown.
func (b *BufferedRequest) ApplyOrder() uint64 {
	return b.applyOrder.Load()
}

// isLate reports whether the request finished after its snapshot (or during a
// 2-phase snapshot's freeze-to-reply window) and has not yet been covered by a
// later completed snapshot.
func (b *BufferedRequest) isLate() bool {
	v := b.lateEpoch.Load()
	return v != 0 && snapshotEpoch.Load() < v
}

// stateAt is THE definition of a request's lifecycle state, evaluated against a
// given watermark. Anything at or below the watermark is Snapshoted, regardless
// of the stored Pending/Processed value, unless it is late (finished after the
// snapshot), which counts as Processed. Every view of the buffer (State, stats,
// replay set, GC) goes through it, so they cannot disagree. Sweeps load the
// watermark once and pass it in, so one sweep sees one consistent boundary.
func (b *BufferedRequest) stateAt(watermark uint64) int {
	if b.RequestNumber <= watermark {
		if b.isLate() {
			return Processed
		}
		return Snapshoted
	}
	return int(b.state.Load())
}

// State returns the lifecycle state as of the current snapshot watermark.
func (b *BufferedRequest) State() int {
	return b.stateAt(snapshotWatermark.Load())
}

// shard is one lock-protected slice of the buffer. The padding keeps two
// shards from sharing a cache line (false sharing between their mutexes).
type shard struct {
	mu sync.RWMutex
	m  map[uint64]*BufferedRequest
	_  [32]byte
}

var shards [numShards]shard

// requestNumber hands out sequential request numbers.
var requestNumber atomic.Uint64

// bufferedCount is the number of entries currently in the buffer (any state,
// including Snapshoted ones the GC has not collected yet). It is what
// MAX_BUFFERED_REQUESTS bounds; every insert and delete goes through it.
var bufferedCount atomic.Int64

// GetBufferedCount returns the number of entries currently held in the buffer.
func GetBufferedCount() int64 {
	return bufferedCount.Load()
}

// removeLocked deletes an entry; the caller holds s.mu for writing.
func (s *shard) removeLocked(num uint64) {
	if _, ok := s.m[num]; ok {
		delete(s.m, num)
		bufferedCount.Add(-1)
	}
}

// snapshotWatermark is the highest request number covered by a completed
// snapshot. Every request numbered <= watermark is Snapshoted. It only moves
// forward. This replaces the per-entry Pending/Processed -> Snapshoted sweep:
// completing a snapshot is a single atomic update.
//
// Handler gates new traffic (IsDoingSnapshot) until Reply returns, and Reply
// only advances the watermark to the latest number handed out before the gate
// closed. The gate waits for in-flight requests to drain, but only up to
// SNAPSHOT_DRAIN_TIMEOUT: a request still running after that can finish after
// the watermark passed its number. Those "late" requests (see
// BufferedRequest.lateEpoch) are kept reprocessable until the next completed
// snapshot, matching the pre-watermark behavior in which finishing a request
// re-marked it Processed.
var snapshotWatermark atomic.Uint64

// snapshotEpoch counts completed snapshots (calls to
// UpdateRequestsToSnapshoted). It only ever increases.
var snapshotEpoch atomic.Uint64

// pendingSnapshotWatermark records the LatestRequest frozen by an in-flight
// 2-phase snapshot (between DumpFrozen and async Reply). Any request numbered
// <= pendingSnapshotWatermark that finishes before Reply arrives may be absent
// from the frozen memory image and is therefore marked late across that Reply.
var pendingSnapshotWatermark atomic.Uint64

// SetPendingSnapshotWatermark sets (or clears when 0) the latest request
// sequence number captured by the currently active 2-phase snapshot.
func SetPendingSnapshotWatermark(wm uint64) {
	pendingSnapshotWatermark.Store(wm)
}

// GetPendingSnapshotWatermark returns the active 2-phase snapshot's frozen cut.
func GetPendingSnapshotWatermark() uint64 {
	return pendingSnapshotWatermark.Load()
}

// gcBlocked prevents ClearRequestsMap from removing buffered entries while a
// restore reservation is active, ensuring requests needed for replay survive.
var gcBlocked atomic.Bool

// SetBufferGCBlocked enables or disables buffer garbage collection.
func SetBufferGCBlocked(blocked bool) {
	gcBlocked.Store(blocked)
}

func init() {
	for i := range shards {
		shards[i].m = make(map[uint64]*BufferedRequest)
	}
}

func shardFor(num uint64) *shard {
	return &shards[num&(numShards-1)]
}

// GetSnapshotWatermark returns the highest request number covered by a
// completed snapshot.
func GetSnapshotWatermark() uint64 {
	return snapshotWatermark.Load()
}

// GetSnapshotEpoch returns how many snapshots have completed.
func GetSnapshotEpoch() uint64 {
	return snapshotEpoch.Load()
}

func GetLatestRequestNumber() uint64 {
	return requestNumber.Load()
}

// SaveRequestToBuffer stores a copy of the request data for potential
// reprocessing, with no size limit (used by the replay, which re-registers
// entries it just took out of the buffer).
func SaveRequestToBuffer(data RequestData) uint64 {
	bufferedCount.Add(1)
	return insertRequest(data)
}

// TrySaveRequestToBuffer is SaveRequestToBuffer for new client traffic: when
// limit > 0 and the buffer already holds limit entries it stores nothing and
// returns ok=false, so the caller can refuse the request (503) instead of
// letting an unbounded buffer exhaust the interceptor's memory. The slot is
// reserved atomically, so concurrent callers can never overshoot the limit.
func TrySaveRequestToBuffer(data RequestData, limit int64) (num uint64, ok bool) {
	if n := bufferedCount.Add(1); limit > 0 && n > limit {
		bufferedCount.Add(-1)
		return 0, false
	}
	return insertRequest(data), true
}

// insertRequest numbers and stores the request. bufferedCount was already
// incremented by the caller.
func insertRequest(data RequestData) uint64 {
	num := requestNumber.Add(1)

	bufferedReq := &BufferedRequest{
		Data:          data,
		RequestNumber: num,
	}
	bufferedReq.state.Store(Pending)

	s := shardFor(num)
	s.mu.Lock()
	s.m[num] = bufferedReq
	s.mu.Unlock()
	return num
}

func UpdateRequestToProcessed(number uint64) {
	UpdateRequestToProcessedWithOrder(number, 0)
}

// UpdateRequestToProcessedWithOrder marks the request Processed and records the
// order in which the backend applied it (0 = unknown). Call it before the
// response is released to the client, so the determinant is logged before
// anyone can observe the effect.
func UpdateRequestToProcessedWithOrder(number uint64, applyOrder uint64) {
	s := shardFor(number)
	s.mu.RLock()
	bufferedReq := s.m[number]
	s.mu.RUnlock()

	if bufferedReq != nil {
		if applyOrder != 0 {
			bufferedReq.applyOrder.Store(applyOrder)
		}
		if number <= snapshotWatermark.Load() {
			bufferedReq.lateEpoch.Store(snapshotEpoch.Load() + 1)
		} else if pendingWM := pendingSnapshotWatermark.Load(); pendingWM > 0 && number <= pendingWM {
			// Request timed out draining during a 2-phase snapshot and finished
			// after freeze but before the async Reply incremented snapshotEpoch.
			// Keep it marked late across that Reply until the NEXT snapshot.
			bufferedReq.lateEpoch.Store(snapshotEpoch.Load() + 2)
		}
		bufferedReq.state.Store(Processed)
	}
}

// UpdateRequestsToSnapshoted marks every request numbered <= latestRequest as
// Snapshoted by advancing the watermark (O(1); the watermark never regresses).
// It also ends the "late" status of requests that finished after an earlier
// snapshot: this snapshot covers them.
func UpdateRequestsToSnapshoted(latestRequest uint64) {
	for {
		cur := snapshotWatermark.Load()
		if latestRequest <= cur || snapshotWatermark.CompareAndSwap(cur, latestRequest) {
			break
		}
	}
	snapshotEpoch.Add(1)
}

func ClearRequestsMap() {
	tick := time.NewTicker(60 * time.Second)
	defer tick.Stop()
	for range tick.C {
		clearRequestsOnce()
	}
}

// RunBufferGCOnceForTest runs a single synchronous garbage-collection pass for deterministic tests.
func RunBufferGCOnceForTest() {
	clearRequestsOnce()
}

// clearRequestsOnce is one garbage-collection pass of ClearRequestsMap.
// Each shard is locked on its own, so writers only ever wait on 1/numShards
// of the buffer, never on a whole-buffer stop-the-world.
func clearRequestsOnce() {
	if gcBlocked.Load() {
		return
	}
	// Snapshoted: sempre coletável (já está durável no checkpoint).
	// Processed: só coletável quando checkpoint está DESLIGADO (evita memory
	// leak em runs longos sem snapshot). Com checkpoint ligado, Processed é
	// exatamente o conjunto que o replay re-aplica se o backend restaurar um
	// checkpoint antigo — coletá-lo entre snapshots quebraria a recuperação.
	SnapshotLock.Lock()
	snapshotInProgress := IsSnapshotBeingTaken
	SnapshotLock.Unlock()

	collectProcessed := !snapshotInProgress && !GetCheckpointEnabled()
	watermark := snapshotWatermark.Load()

	for i := range shards {
		s := &shards[i]
		s.mu.Lock()
		for num, req := range s.m {
			st := req.stateAt(watermark)
			if st == Snapshoted || (collectProcessed && st == Processed) {
				s.removeLocked(num)
			}
		}
		s.mu.Unlock()
	}
}

// collectReprocessable gathers every request not yet covered by a snapshot
// (Pending or Processed), ordered by request number. With remove=true the
// entries are taken out of the buffer in the same critical section, so two
// concurrent callers can never receive the same request.
// Sorting happens after every lock is released.
// collectReprocessableSince gathers every request not yet covered by watermark
// (Pending or Processed), ordered by applyOrder/requestNumber.
func collectReprocessableSince(watermark uint64, remove bool) []*BufferedRequest {
	// Upper-bound estimate of the result size, to avoid regrowing the slice.
	var out []*BufferedRequest
	if est := int64(requestNumber.Load()) - int64(watermark); est > 0 {
		out = make([]*BufferedRequest, 0, min(est, 1<<20))
	}

	for i := range shards {
		s := &shards[i]
		if remove {
			s.mu.Lock()
		} else {
			s.mu.RLock()
		}
		for num, req := range s.m {
			if req.stateAt(watermark) != Snapshoted {
				out = append(out, req)
				if remove {
					s.removeLocked(num)
				}
			}
		}
		if remove {
			s.mu.Unlock()
		} else {
			s.mu.RUnlock()
		}
	}

	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		ao, bo := a.applyOrder.Load(), b.applyOrder.Load()
		switch {
		case ao != 0 && bo != 0:
			if ao != bo {
				return ao < bo
			}
		case ao != 0:
			return true
		case bo != 0:
			return false
		}
		return a.RequestNumber < b.RequestNumber
	})
	return out
}

func collectReprocessable(remove bool) []*BufferedRequest {
	return collectReprocessableSince(snapshotWatermark.Load(), remove)
}

// TakeReprocessableRequestsSince atomically removes and returns every buffered
// request strictly after watermark (or marked late), ordered for replay.
func TakeReprocessableRequestsSince(watermark uint64) []*BufferedRequest {
	return collectReprocessableSince(watermark, true)
}

// GetReprocessableRequests returns all requests that are pending or processed but not snapshoted
func GetReprocessableRequests() []*BufferedRequest {
	return collectReprocessable(false)
}

// TakeReprocessableRequests is the destructive form of GetReprocessableRequests
// used by the replay: it returns the same set, ordered, and removes it from the
// buffer atomically (the replay re-registers each entry under a new number, so
// keeping the old one would replay it again and leak). A second concurrent
// call gets nothing instead of replaying the same requests twice.
func TakeReprocessableRequests() []*BufferedRequest {
	return collectReprocessable(true)
}

// GetRequestStats returns counts of requests in each state for monitoring
func GetRequestStats() (pending, processed, snapshoted int) {
	watermark := snapshotWatermark.Load()
	for i := range shards {
		s := &shards[i]
		s.mu.RLock()
		for _, req := range s.m {
			switch req.stateAt(watermark) {
			case Snapshoted:
				snapshoted++
			case Processed:
				processed++
			default:
				pending++
			}
		}
		s.mu.RUnlock()
	}
	return
}

// RemoveRequestFromBuffer drops a single entry from the buffer.
func RemoveRequestFromBuffer(requestNum uint64) {
	s := shardFor(requestNum)
	s.mu.Lock()
	s.removeLocked(requestNum)
	s.mu.Unlock()
}

// ResetRequestBufferForTest clears all buffered entries and resets counters
// between unit tests.
func ResetRequestBufferForTest() {
	for i := range shards {
		s := &shards[i]
		s.mu.Lock()
		s.m = make(map[uint64]*BufferedRequest)
		s.mu.Unlock()
	}
	requestNumber.Store(0)
	bufferedCount.Store(0)
	snapshotWatermark.Store(0)
	snapshotEpoch.Store(0)
	pendingSnapshotWatermark.Store(0)
	gcBlocked.Store(false)
}
