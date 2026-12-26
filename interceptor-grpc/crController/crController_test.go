package crController

import (
	"context"
	"testing"
	"time"

	"interceptor-grpc/config"
	protos "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
)

func isReprocessable(num uint64) bool {
	for _, r := range config.GetReprocessableRequests() {
		if r.RequestNumber == num {
			return true
		}
	}
	return false
}

func sendReply(t *testing.T, status string, latest uint64) {
	t.Helper()
	IsDoingSnapshot.Store(true)
	_, err := (&server{}).Reply(context.Background(), &protos.ReplySnapshotRequest{
		SnapshotStatus: status,
		LatestRequest:  latest,
	})
	if err != nil {
		t.Fatalf("Reply returned error: %v", err)
	}
	if IsDoingSnapshot.Load() {
		t.Fatalf("Reply(%q) did not release traffic", status)
	}
}

// Um snapshot que falhou no daemon não contém as requisições: elas precisam
// continuar reprocessáveis, senão a limpeza periódica as descarta e uma
// restauração posterior as perde.
func TestReplyFailedKeepsRequestsReprocessable(t *testing.T) {
	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/"})
	config.UpdateRequestToProcessed(num)

	sendReply(t, "failed", num)

	if !isReprocessable(num) {
		t.Fatalf("request %d was marked Snapshoted after a failed snapshot", num)
	}
}

func TestReplyCompletedMarksRequestsSnapshoted(t *testing.T) {
	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/"})
	config.UpdateRequestToProcessed(num)

	sendReply(t, "completed", num)

	if isReprocessable(num) {
		t.Fatalf("request %d still reprocessable after a completed snapshot", num)
	}
}

// O canário precisa avançar quando o snapshot conclui, ainda com o tráfego
// bloqueado: senão um restore deste checkpoint antes do próximo tick do canário
// devolve o mesmo valor e a regressão (e o replay) passa despercebida.
func TestReplyCompletedRunsHookBeforeReleasingTraffic(t *testing.T) {
	var calls int
	var gateClosedInHook bool
	RegisterSnapshotCompletedHook(func() {
		calls++
		gateClosedInHook = IsDoingSnapshot.Load()
	})
	t.Cleanup(func() { RegisterSnapshotCompletedHook(func() {}) })

	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/"})
	config.UpdateRequestToProcessed(num)

	sendReply(t, "completed", num)

	if calls != 1 {
		t.Fatalf("hook called %d times, want 1", calls)
	}
	if !gateClosedInHook {
		t.Fatal("hook ran after traffic was released; the canary must advance while the gate is closed")
	}
}

func TestReplyFailedDoesNotRunHook(t *testing.T) {
	var calls int
	RegisterSnapshotCompletedHook(func() { calls++ })
	t.Cleanup(func() { RegisterSnapshotCompletedHook(func() {}) })

	sendReply(t, "failed", 1)

	if calls != 0 {
		t.Fatalf("hook called %d times for a failed snapshot, want 0", calls)
	}
}

func TestWaitForInFlight(t *testing.T) {
	if !WaitForInFlight(time.Second) {
		t.Fatal("nothing in flight: WaitForInFlight should return true")
	}

	InFlightRequests.Add(1)
	before := Metrics.InFlightWaitTimeouts.Load()
	if WaitForInFlight(50 * time.Millisecond) {
		t.Fatal("a request is still in flight: WaitForInFlight should time out")
	}
	if Metrics.InFlightWaitTimeouts.Load() != before+1 {
		t.Fatal("timeout was not counted")
	}

	released := make(chan bool, 1)
	go func() { released <- WaitForInFlight(3 * time.Second) }()
	time.Sleep(50 * time.Millisecond)
	InFlightRequests.Done()
	if !<-released {
		t.Fatal("WaitForInFlight did not return true once the request finished")
	}
}

func TestWaitForInFlight_TimeoutThenConcurrentReuseNoPanic(t *testing.T) {
	// Reproduce the exact production sequence that previously caused
	// "panic: sync: WaitGroup is reused before previous Wait has returned":
	// 1. A request is in-flight when WaitForInFlight times out.
	// 2. Traffic reopens and new requests acquire/release concurrently while
	//    the slow request completes and subsequent drains happen.
	releaseSlow, ok := TryAcquireInFlight()
	if !ok {
		t.Fatal("expected gate open")
	}
	if WaitForInFlight(20 * time.Millisecond) {
		t.Fatal("expected WaitForInFlight to time out while slow request is active")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			rel, acquired := TryAcquireInFlight()
			if acquired {
				rel()
			}
		}
	}()
	time.Sleep(5 * time.Millisecond)
	releaseSlow()
	<-done
	if !WaitForInFlight(time.Second) {
		t.Fatal("expected WaitForInFlight to succeed once all requests finished")
	}
}

func TestReplyCountsSnapshots(t *testing.T) {
	completed, failed := Metrics.SnapshotsCompleted.Load(), Metrics.SnapshotsFailed.Load()
	sendReply(t, "completed", 1)
	sendReply(t, "failed", 1)
	if Metrics.SnapshotsCompleted.Load() != completed+1 || Metrics.SnapshotsFailed.Load() != failed+1 {
		t.Fatal("snapshot counters were not updated")
	}
}

func TestTwoPhaseDumpFrozenReleasesTrafficWithoutMarkingSnapshoted(t *testing.T) {
	var hookCalls int
	var gateClosedInHook bool
	RegisterSnapshotCompletedHook(func() {
		hookCalls++
		gateClosedInHook = IsDoingSnapshot.Load()
	})
	t.Cleanup(func() {
		RegisterSnapshotCompletedHook(func() {})
		ReleaseSnapshotCycle()
		activeSnapshotGen.Store(0)
	})

	reqBeforeCut := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/before"})
	config.UpdateRequestToProcessed(reqBeforeCut)

	gen := uint64(42)
	BeginSnapshot(gen)
	IsDoingSnapshot.Store(true)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	srv := &server{}
	if _, err := srv.DumpFrozen(context.Background(), &protos.DumpFrozenRequest{
		Status:             "frozen",
		LatestRequest:      reqBeforeCut,
		SnapshotGeneration: gen,
		FreezeDurationMs:   1450,
	}); err != nil {
		t.Fatalf("DumpFrozen returned error: %v", err)
	}

	if IsDoingSnapshot.Load() {
		t.Fatal("DumpFrozen(frozen) must release traffic gate")
	}
	if !IsPublishingSnapshot.Load() {
		t.Fatal("DumpFrozen(frozen) must keep IsPublishingSnapshot set until Reply")
	}
	config.SnapshotLock.Lock()
	stillTaking := config.IsSnapshotBeingTaken
	config.SnapshotLock.Unlock()
	if !stillTaking {
		t.Fatal("DumpFrozen(frozen) must keep IsSnapshotBeingTaken set until Reply")
	}
	if !isReprocessable(reqBeforeCut) {
		t.Fatalf("request %d must remain reprocessable until artifact is published", reqBeforeCut)
	}
	if hookCalls != 1 || !gateClosedInHook {
		t.Fatalf("hookCalls=%d gateClosedInHook=%v, want 1 and true", hookCalls, gateClosedInHook)
	}
	if Metrics.LastFreezeDurationMs.Load() != 1450 {
		t.Fatalf("LastFreezeDurationMs=%d, want 1450", Metrics.LastFreezeDurationMs.Load())
	}

	// Nova escrita chega enquanto buildah/push roda em segundo plano.
	reqDuringUpload := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/during-upload"})
	config.UpdateRequestToProcessed(reqDuringUpload)

	if _, err := srv.Reply(context.Background(), &protos.ReplySnapshotRequest{
		SnapshotStatus:     "completed",
		LatestRequest:      reqBeforeCut,
		SnapshotGeneration: gen,
		ImageDigest:        "sha256:deadbeef",
		ArtifactSizeBytes:  96 * 1024 * 1024,
		PublishDurationMs:  4120,
	}); err != nil {
		t.Fatalf("Reply returned error: %v", err)
	}

	if isReprocessable(reqBeforeCut) {
		t.Fatalf("request %d should be Snapshoted after Reply(completed)", reqBeforeCut)
	}
	if !isReprocessable(reqDuringUpload) {
		t.Fatalf("request %d arrived after cut and must remain reprocessable", reqDuringUpload)
	}
	if GetLatestSnapshotDigest() != "sha256:deadbeef" {
		t.Fatalf("latest digest=%q, want sha256:deadbeef", GetLatestSnapshotDigest())
	}
	if Metrics.LastArtifactSizeBytes.Load() != 96*1024*1024 {
		t.Fatalf("LastArtifactSizeBytes=%d, want %d", Metrics.LastArtifactSizeBytes.Load(), 96*1024*1024)
	}
	if Metrics.LastPublishDurationMs.Load() != 4120 {
		t.Fatalf("LastPublishDurationMs=%d, want 4120", Metrics.LastPublishDurationMs.Load())
	}
	if IsPublishingSnapshot.Load() {
		t.Fatal("IsPublishingSnapshot must be cleared after Reply")
	}
	if hookCalls != 1 {
		t.Fatalf("canary hook ran %d times across 2 phases, want 1", hookCalls)
	}
}

func TestTwoPhasePublishFailureAfterDumpFrozenKeepsRequestsReprocessable(t *testing.T) {
	t.Cleanup(func() {
		ReleaseSnapshotCycle()
		activeSnapshotGen.Store(0)
	})

	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/publish-fail"})
	config.UpdateRequestToProcessed(num)

	gen := uint64(43)
	BeginSnapshot(gen)
	IsDoingSnapshot.Store(true)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	srv := &server{}
	if _, err := srv.DumpFrozen(context.Background(), &protos.DumpFrozenRequest{
		Status:             "frozen",
		LatestRequest:      num,
		SnapshotGeneration: gen,
	}); err != nil {
		t.Fatalf("DumpFrozen error: %v", err)
	}
	if _, err := srv.Reply(context.Background(), &protos.ReplySnapshotRequest{
		SnapshotStatus:     "failed",
		LatestRequest:      num,
		SnapshotGeneration: gen,
	}); err != nil {
		t.Fatalf("Reply error: %v", err)
	}

	if !isReprocessable(num) {
		t.Fatalf("request %d must stay reprocessable when background publish fails", num)
	}
	if IsPublishingSnapshot.Load() {
		t.Fatal("IsPublishingSnapshot must be cleared after Reply(failed)")
	}
}

func TestTwoPhaseDumpFrozenFailedReleasesBothLocks(t *testing.T) {
	var hookCalls int
	RegisterSnapshotCompletedHook(func() { hookCalls++ })
	t.Cleanup(func() {
		RegisterSnapshotCompletedHook(func() {})
		ReleaseSnapshotCycle()
		activeSnapshotGen.Store(0)
	})

	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/freeze-fail"})
	config.UpdateRequestToProcessed(num)

	gen := uint64(44)
	BeginSnapshot(gen)
	IsDoingSnapshot.Store(true)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	srv := &server{}
	if _, err := srv.DumpFrozen(context.Background(), &protos.DumpFrozenRequest{
		Status:             "failed",
		LatestRequest:      num,
		SnapshotGeneration: gen,
	}); err != nil {
		t.Fatalf("DumpFrozen error: %v", err)
	}

	if IsDoingSnapshot.Load() || IsPublishingSnapshot.Load() {
		t.Fatal("DumpFrozen(failed) must release both traffic gate and publish lock")
	}
	if !isReprocessable(num) {
		t.Fatalf("request %d must stay reprocessable when dump fails", num)
	}
	if hookCalls != 0 {
		t.Fatalf("canary hook must not run on failed dump, got %d calls", hookCalls)
	}
}

func TestStaleGenerationCallbacksIgnored(t *testing.T) {
	t.Cleanup(func() {
		ReleaseSnapshotCycle()
		activeSnapshotGen.Store(0)
	})

	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/stale"})
	config.UpdateRequestToProcessed(num)

	BeginSnapshot(100)
	IsDoingSnapshot.Store(true)
	beforeStale := Metrics.StaleSnapshotCallbacks.Load()

	srv := &server{}
	_, _ = srv.DumpFrozen(context.Background(), &protos.DumpFrozenRequest{
		Status:             "frozen",
		LatestRequest:      num,
		SnapshotGeneration: 99,
	})
	_, _ = srv.Reply(context.Background(), &protos.ReplySnapshotRequest{
		SnapshotStatus:     "completed",
		LatestRequest:      num,
		SnapshotGeneration: 99,
		ImageDigest:        "sha256:stale",
	})

	if !IsDoingSnapshot.Load() {
		t.Fatal("stale DumpFrozen must not release active snapshot traffic gate")
	}
	if !IsPublishingSnapshot.Load() {
		t.Fatal("stale Reply must not release active snapshot publish lock")
	}
	if !isReprocessable(num) {
		t.Fatalf("stale Reply must not mark request %d as Snapshoted", num)
	}
	if Metrics.StaleSnapshotCallbacks.Load() != beforeStale+2 {
		t.Fatalf("expected 2 stale callbacks counted, got %d", Metrics.StaleSnapshotCallbacks.Load()-beforeStale)
	}
}
