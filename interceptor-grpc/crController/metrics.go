package crController

import (
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// Metrics are monotonically increasing counters about snapshots and recovery,
// exposed by the interceptor's /_internal/stats endpoint.
var Metrics struct {
	SnapshotsFrozen          atomic.Uint64 // DumpFrozen "frozen" (traffic gate released)
	SnapshotsCompleted       atomic.Uint64 // Reply "completed" / "published" (artifact durable)
	SnapshotsFailed          atomic.Uint64 // DumpFrozen or Reply failure
	StaleSnapshotCallbacks   atomic.Uint64 // DumpFrozen or Reply ignored due to mismatched generation
	Tier1LocalCommits        atomic.Uint64 // Tier-1 local NVMe commits accepted before/with Tier-2
	LastTier1CommitMs        atomic.Int64  // duration of the latest Tier-1 local NVMe commit in ms
	LastFreezeDurationMs     atomic.Int64  // duration of the latest CRIU freeze in milliseconds
	LastPublishDurationMs    atomic.Int64  // duration of the latest OCI build+push in milliseconds
	LastArtifactSizeBytes    atomic.Int64  // size in bytes of the latest checkpoint tar artifact
	StateRegressions         atomic.Uint64 // canary detected a restore from an older checkpoint
	ReplayedRequests         atomic.Uint64 // requests handed to the recovery queue
	ReplayRetries            atomic.Uint64 // transient replay forwarding failures retried
	ReplayFailures           atomic.Uint64 // replay requests that exhausted retries
	InFlightWaitTimeouts     atomic.Uint64 // replay started with requests still in flight
	CanaryAdvanceOK          atomic.Uint64 // canary advanced after snapshot freeze/completion
	RejectedRequests         atomic.Uint64 // refused with 503 because the request buffer was full
	CanaryAdvanceFailed      atomic.Uint64 // it could not: the regression blind window stays open until the next tick
}

// WaitForInFlight blocks until every request already admitted through the gate
// has finished, or the timeout expires (returns false). When timeout <= 0, it
// waits without deadline. Recovery and snapshot draining use it before acting.
func WaitForInFlight(timeout time.Duration) bool {
	if TrafficGate.WaitDrained(timeout) {
		return true
	}
	Metrics.InFlightWaitTimeouts.Add(1)
	log.Warn().Dur("timeout", timeout).Msg("Timeout waiting for in-flight requests, proceeding")
	return false
}
