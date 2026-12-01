package config

// resetBuffer empties the request buffer between benchmark runs.
func resetBuffer() {
	for i := range shards {
		shards[i].mu.Lock()
		shards[i].m = make(map[uint64]*BufferedRequest)
		shards[i].mu.Unlock()
	}
	bufferedCount.Store(0)
	snapshotWatermark.Store(0)
	snapshotEpoch.Store(0)
	requestNumber.Store(0)
}

// takeAndRefill mirrors crController.ReplayBufferedRequests: take the
// reprocessable set atomically, then re-register each entry (the callback).
func takeAndRefill() {
	for _, r := range TakeReprocessableRequests() {
		SaveRequestToBuffer(r.Data)
	}
}
