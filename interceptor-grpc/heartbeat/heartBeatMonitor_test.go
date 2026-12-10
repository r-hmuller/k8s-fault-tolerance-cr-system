package heartbeat

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"
)

// fakeKV is the slice of the kv workload the canary talks to: one key,
// GET /?key=K (404 when absent) and POST / with key/value.
type fakeKV struct {
	mu     sync.Mutex
	canary *uint64
}

func (k *fakeKV) handler(w http.ResponseWriter, r *http.Request) {
	k.mu.Lock()
	defer k.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		if k.canary == nil {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(strconv.FormatUint(*k.canary, 10)))
	case http.MethodPost:
		_ = r.ParseForm()
		v, err := strconv.ParseUint(r.PostForm.Get("value"), 10, 64)
		if err != nil {
			http.Error(w, "bad value", http.StatusBadRequest)
			return
		}
		k.canary = &v
	}
}

func (k *fakeKV) value() (uint64, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.canary == nil {
		return 0, false
	}
	return *k.canary, true
}

// restore replaces the backend state, as a CRIU restore from an older checkpoint.
func (k *fakeKV) restore(v uint64, present bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !present {
		k.canary = nil
		return
	}
	k.canary = &v
}

func emptyBuffer() {
	for _, r := range config.GetReprocessableRequests() {
		config.RemoveRequestFromBuffer(r.RequestNumber)
	}
}

// scenario runs: two normal canary ticks, a snapshot that completes, a
// request accepted after the snapshot, then a crash that restores the
// checkpoint taken at the snapshot. It returns how many requests the
// state-regression recovery replayed.
func scenario(t *testing.T, onSnapshotCompleted func(appURL string)) int {
	t.Helper()
	kv := &fakeKV{}
	srv := httptest.NewServer(http.HandlerFunc(kv.handler))
	defer srv.Close()

	lastCanary = 0
	crController.CanaryVerdictPending.Store(false)
	t.Cleanup(func() {
		lastCanary = 0
		emptyBuffer()
	})

	replayed := 0
	crController.RegisterReprocessCallback(func(config.RequestData) { replayed++ })
	emptyBuffer() // start from an empty buffer

	checkCanary(srv.URL) // tick: canary absent -> writes 1
	checkCanary(srv.URL) // tick: writes 2

	// Snapshot: the checkpoint captures the canary as it is right now.
	checkpoint, present := kv.value()

	// The snapshot completes (Reply "completed"): the hook runs here.
	if onSnapshotCompleted != nil {
		onSnapshotCompleted(srv.URL)
	}

	// A write accepted after the snapshot, before any further canary tick.
	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/k"})
	config.UpdateRequestToProcessed(num)

	// The pod dies and is restored from the checkpoint; the next tick decides
	// whether the interceptor notices the rollback.
	kv.restore(checkpoint, present)
	checkCanary(srv.URL)
	return replayed
}

// With the canary advanced at snapshot completion, a restore from that
// checkpoint is detected immediately and the post-snapshot write is replayed.
func TestCanaryAdvancedAtSnapshotCompletionDetectsRestore(t *testing.T) {
	got := scenario(t, func(appURL string) { checkCanary(appURL) })
	if got != 1 {
		t.Fatalf("replayed %d requests, want 1: the restore went undetected", got)
	}
}

// Control: without the advance, the restored backend returns exactly the value
// the interceptor last wrote, so the rollback is invisible and the write
// accepted after the snapshot is silently lost. This is the bug the hook fixes.
func TestWithoutAdvanceTheRestoreGoesUndetected(t *testing.T) {
	got := scenario(t, nil)
	if got != 0 {
		t.Fatalf("replayed %d requests; the control scenario was expected to miss the restore", got)
	}
}

// Requests that passed the gate just before it closed are still running when a
// regression is detected. The replay must wait for them, or they could run
// against the restored state ahead of the older requests being replayed.
func TestRegressionRecoveryWaitsForInFlightRequests(t *testing.T) {
	var replayed atomic.Int32
	crController.RegisterReprocessCallback(func(config.RequestData) { replayed.Add(1) })
	emptyBuffer()
	t.Cleanup(emptyBuffer)
	config.UpdateRequestToProcessed(config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/k"}))

	crController.InFlightRequests.Add(1) // a request admitted before the gate closed
	done := make(chan struct{})
	go func() {
		stateRegressionRecovery()
		close(done)
	}()

	time.Sleep(150 * time.Millisecond)
	if n := replayed.Load(); n != 0 {
		t.Fatalf("replay started (%d requests) while a request was still in flight", n)
	}
	crController.InFlightRequests.Done()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("recovery did not finish after the in-flight request completed")
	}
	if n := replayed.Load(); n != 1 {
		t.Fatalf("replayed %d requests, want 1", n)
	}
}
