package crController

import (
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// Metrics are monotonically increasing counters about snapshots and recovery,
// exposed by the interceptor's /_internal/stats endpoint.
var Metrics struct {
	SnapshotsCompleted   atomic.Uint64 // Reply "completed"
	SnapshotsFailed      atomic.Uint64 // Reply with any other status
	StateRegressions     atomic.Uint64 // canary detected a restore from an older checkpoint
	ReplayedRequests     atomic.Uint64 // requests handed to the recovery queue
	InFlightWaitTimeouts atomic.Uint64 // replay started with requests still in flight
	CanaryAdvanceOK      atomic.Uint64 // canary advanced when a snapshot completed
	RejectedRequests     atomic.Uint64 // refused with 503 because the request buffer was full
	CanaryAdvanceFailed  atomic.Uint64 // it could not: the regression blind window stays open until the next tick
}

// WaitForInFlight blocks until every request already admitted through the gate
// has finished, or the timeout expires (returns false). Recovery uses it before
// replaying: a request that passed the gate just before it closed would
// otherwise run against the restored state concurrently with, and possibly
// ahead of, the older requests being replayed.
func WaitForInFlight(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		InFlightRequests.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		Metrics.InFlightWaitTimeouts.Add(1)
		log.Warn().Dur("timeout", timeout).Msg("Timeout waiting for in-flight requests before replay, proceeding")
		return false
	}
}
