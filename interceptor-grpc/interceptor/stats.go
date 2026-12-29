package interceptor

import (
	"encoding/json"
	"net/http"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"
)

// StatsResponse is the JSON served by StatsHandler.
type StatsResponse struct {
	Buffer struct {
		Pending           int    `json:"pending"`
		Processed         int    `json:"processed"`
		Snapshoted        int    `json:"snapshoted"`
		Reprocessable     int    `json:"reprocessable"` // pending + processed: what a replay would re-send
		Total             int64  `json:"total"`         // entries held in memory, including snapshotted ones awaiting the GC
		Limit             int64  `json:"limit"`         // MAX_BUFFERED_REQUESTS (0 = unlimited)
		LatestRequest        uint64 `json:"latest_request"`
		SnapshotWatermark    uint64 `json:"snapshot_watermark"`
		SnapshotEpoch        uint64 `json:"snapshot_epoch"`
		LatestSnapshotDigest string `json:"latest_snapshot_digest,omitempty"`
		LatestLocalImage     string `json:"latest_local_image,omitempty"`
		LatestLocalWatermark uint64 `json:"latest_local_watermark,omitempty"`
	} `json:"buffer"`
	QueueLength uint32 `json:"queue_length"`
	State       struct {
		DoingSnapshot        bool `json:"doing_snapshot"`
		PublishingSnapshot   bool `json:"publishing_snapshot"`
		RestoringSnapshot    bool `json:"restoring_snapshot"`
		ContainerUnavailable bool `json:"container_unavailable"`
		RunningPendingQueue  bool `json:"running_pending_queue"`
		CanaryVerdictPending bool `json:"canary_verdict_pending"`
	} `json:"state"`
	Counters struct {
		SnapshotsFrozen        uint64 `json:"snapshots_frozen"`
		SnapshotsCompleted     uint64 `json:"snapshots_completed"`
		SnapshotsFailed        uint64 `json:"snapshots_failed"`
		StaleSnapshotCallbacks uint64 `json:"stale_snapshot_callbacks"`
		Tier1LocalCommits      uint64 `json:"tier1_local_commits"`
		LastTier1CommitMs      int64  `json:"last_tier1_commit_ms"`
		LastFreezeDurationMs   int64  `json:"last_freeze_duration_ms"`
		LastPublishDurationMs  int64  `json:"last_publish_duration_ms"`
		LastArtifactSizeBytes  int64  `json:"last_artifact_size_bytes"`
		StateRegressions       uint64 `json:"state_regressions"`
		ReplayedRequests       uint64 `json:"replayed_requests"`
		ReplayRetries          uint64 `json:"replay_retries"`
		ReplayFailures         uint64 `json:"replay_failures"`
		InFlightWaitTimeouts   uint64 `json:"in_flight_wait_timeouts"`
		CanaryAdvanceOK        uint64 `json:"canary_advance_ok"`
		CanaryAdvanceFailed    uint64 `json:"canary_advance_failed"`
		RejectedRequests       uint64 `json:"rejected_requests"`
	} `json:"counters"`
}

// CollectStats gathers a point-in-time view of the buffer, the recovery queue,
// the gate flags and the recovery counters. Each field is read independently,
// so the view is not an atomic snapshot of the whole system.
func CollectStats() StatsResponse {
	var s StatsResponse
	s.Buffer.Pending, s.Buffer.Processed, s.Buffer.Snapshoted = config.GetRequestStats()
	s.Buffer.Reprocessable = s.Buffer.Pending + s.Buffer.Processed
	s.Buffer.Total = config.GetBufferedCount()
	s.Buffer.Limit = config.GetMaxBufferedRequests()
	s.Buffer.LatestRequest = config.GetLatestRequestNumber()
	s.Buffer.SnapshotWatermark = config.GetSnapshotWatermark()
	s.Buffer.SnapshotEpoch = config.GetSnapshotEpoch()
	s.Buffer.LatestSnapshotDigest = crController.GetLatestSnapshotDigest()
	s.Buffer.LatestLocalImage = crController.GetLatestLocalImage()
	s.Buffer.LatestLocalWatermark = crController.GetLatestLocalWatermark()

	s.QueueLength = QueueLength.Load()

	s.State.DoingSnapshot = crController.IsDoingSnapshot.Load()
	s.State.PublishingSnapshot = crController.IsPublishingSnapshot.Load()
	s.State.RestoringSnapshot = crController.IsRestoringSnapshot.Load()
	s.State.ContainerUnavailable = crController.IsContainerUnavailable.Load()
	s.State.RunningPendingQueue = crController.IsRunningPendingRequestQueue.Load()
	s.State.CanaryVerdictPending = crController.CanaryVerdictPending.Load()

	m := &crController.Metrics
	s.Counters.SnapshotsFrozen = m.SnapshotsFrozen.Load()
	s.Counters.SnapshotsCompleted = m.SnapshotsCompleted.Load()
	s.Counters.SnapshotsFailed = m.SnapshotsFailed.Load()
	s.Counters.StaleSnapshotCallbacks = m.StaleSnapshotCallbacks.Load()
	s.Counters.Tier1LocalCommits = m.Tier1LocalCommits.Load()
	s.Counters.LastTier1CommitMs = m.LastTier1CommitMs.Load()
	s.Counters.LastFreezeDurationMs = m.LastFreezeDurationMs.Load()
	s.Counters.LastPublishDurationMs = m.LastPublishDurationMs.Load()
	s.Counters.LastArtifactSizeBytes = m.LastArtifactSizeBytes.Load()
	s.Counters.StateRegressions = m.StateRegressions.Load()
	s.Counters.ReplayedRequests = m.ReplayedRequests.Load()
	s.Counters.ReplayRetries = m.ReplayRetries.Load()
	s.Counters.ReplayFailures = m.ReplayFailures.Load()
	s.Counters.InFlightWaitTimeouts = m.InFlightWaitTimeouts.Load()
	s.Counters.CanaryAdvanceOK = m.CanaryAdvanceOK.Load()
	s.Counters.CanaryAdvanceFailed = m.CanaryAdvanceFailed.Load()
	s.Counters.RejectedRequests = m.RejectedRequests.Load()
	return s
}

// StatsHandler serves GET /_internal/stats.
func StatsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(CollectStats())
}
