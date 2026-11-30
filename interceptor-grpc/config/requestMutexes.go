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
}

// State returns the lifecycle state. Anything at or below the snapshot
// watermark is Snapshoted, regardless of the stored Pending/Processed value.
func (b *BufferedRequest) State() int {
	if b.RequestNumber <= snapshotWatermark.Load() {
		return Snapshoted
	}
	return int(b.state.Load())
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

// snapshotWatermark is the highest request number covered by a completed
// snapshot. Every request numbered <= watermark is Snapshoted. It only moves
// forward. This replaces the per-entry Pending/Processed -> Snapshoted sweep:
// completing a snapshot is a single atomic update.
//
// Invariant: no request is numbered <= watermark and still unbuffered.
// It holds because Handler gates new traffic (IsDoingSnapshot) until Reply
// returns, and Reply only advances the watermark to the latest number
// handed out before the gate closed.
var snapshotWatermark atomic.Uint64

func init() {
	for i := range shards {
		shards[i].m = make(map[uint64]*BufferedRequest)
	}
}

func shardFor(num uint64) *shard {
	return &shards[num&(numShards-1)]
}

func GetLatestRequestNumber() uint64 {
	return requestNumber.Load()
}

// SaveRequestToBuffer stores a copy of the request data for potential reprocessing
func SaveRequestToBuffer(data RequestData) uint64 {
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
	s := shardFor(number)
	s.mu.RLock()
	bufferedReq := s.m[number]
	s.mu.RUnlock()

	if bufferedReq != nil {
		bufferedReq.state.Store(Processed)
	}
}

// UpdateRequestsToSnapshoted marks every request numbered <= latestRequest as
// Snapshoted by advancing the watermark (O(1); the watermark never regresses).
func UpdateRequestsToSnapshoted(latestRequest uint64) {
	for {
		cur := snapshotWatermark.Load()
		if latestRequest <= cur || snapshotWatermark.CompareAndSwap(cur, latestRequest) {
			return
		}
	}
}

func ClearRequestsMap() {
	tick := time.NewTicker(60 * time.Second)
	defer tick.Stop()
	for range tick.C {
		clearRequestsOnce()
	}
}

// clearRequestsOnce is one garbage-collection pass of ClearRequestsMap.
// Each shard is locked on its own, so writers only ever wait on 1/numShards
// of the buffer, never on a whole-buffer stop-the-world.
func clearRequestsOnce() {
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
			if num <= watermark || (collectProcessed && req.state.Load() == Processed) {
				delete(s.m, num)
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
func collectReprocessable(remove bool) []*BufferedRequest {
	watermark := snapshotWatermark.Load()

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
			if num > watermark {
				out = append(out, req)
				if remove {
					delete(s.m, num)
				}
			}
		}
		if remove {
			s.mu.Unlock()
		} else {
			s.mu.RUnlock()
		}
	}

	sort.Slice(out, func(i, j int) bool { return out[i].RequestNumber < out[j].RequestNumber })
	return out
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
		for num, req := range s.m {
			switch {
			case num <= watermark:
				snapshoted++
			case req.state.Load() == Processed:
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
	delete(s.m, requestNum)
	s.mu.Unlock()
}
