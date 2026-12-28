package crController

import (
	"context"
	"fmt"
	"os"
	"testing"

	pb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
	"interceptor-grpc/config"
)

// TestRestoreCut reproduces the publish-vs-replay protocol race documented in
// 13-corrida-publicacao-replay.md and verifies that all three orderings
// (early, late, G2) replay the exact set of requests missing from the restored
// checkpoint digest.
func TestRestoreCut(t *testing.T) {
	config.ResetRequestBufferForTest()
	ResetRestoreStateForTest()
	t.Cleanup(func() {
		config.ResetRequestBufferForTest()
		ResetRestoreStateForTest()
	})

	mode := os.Getenv("CASE")
	if mode == "" {
		mode = "late"
	}
	srv := &server{}
	ctx := context.Background()

	record := func(first, last int) {
		for i := first; i <= last; i++ {
			n := config.SaveRequestToBuffer(config.RequestData{Path: fmt.Sprint(i)})
			if n != uint64(i) {
				t.Fatalf("unexpected request number %d want %d", n, i)
			}
			config.UpdateRequestToProcessed(n)
		}
	}
	publish := func(g, w uint64) {
		_, err := srv.Reply(ctx, &pb.ReplySnapshotRequest{
			SnapshotGeneration: g,
			SnapshotStatus:     "completed",
			LatestRequest:      w,
			ImageDigest:        fmt.Sprintf("sha256:G%d", g),
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// G1 published at request 6
	record(1, 6)
	BeginSnapshot(1)
	publish(1, 6)

	// Requests 7..10 processed, G2 frozen (publishing in background)
	record(7, 10)
	BeginSnapshot(2)
	_, err := srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})
	if err != nil {
		t.Fatal(err)
	}
	if len(config.GetReprocessableRequests()) != 4 {
		t.Fatalf("expected 4 reprocessable requests before failure, got %d", len(config.GetReprocessableRequests()))
	}

	var queued []string
	RegisterReprocessCallback(func(d config.RequestData) { queued = append(queued, d.Path) })

	switch mode {
	case "early":
		res := BeginRestore()
		if res.ImageDigest != "sha256:G1" || res.Watermark != 6 {
			t.Fatalf("expected G1/6 reservation, got %+v", res)
		}
		n := ReplayBufferedRequests()
		publish(2, 10)
		if n != 4 || fmt.Sprint(queued) != "[7 8 9 10]" {
			t.Fatalf("early: expected 4 requests [7 8 9 10], got %d %v", n, queued)
		}
	case "late":
		// Crash happens while G2 is still publishing: reservation pins G1 (wm=6).
		res := BeginRestore()
		if res.ImageDigest != "sha256:G1" || res.Watermark != 6 {
			t.Fatalf("expected G1/6 reservation, got %+v", res)
		}
		// Late Reply for G2 arrives BEFORE ReplayBufferedRequests!
		publish(2, 10)
		n := ReplayBufferedRequests()
		if n != 4 || fmt.Sprint(queued) != "[7 8 9 10]" {
			t.Fatalf("late: expected 4 requests [7 8 9 10], got %d %v", n, queued)
		}
	case "G2":
		// G2 finishes publishing BEFORE crash/BeginRestore: reservation pins G2 (wm=10).
		publish(2, 10)
		res := BeginRestore()
		if res.ImageDigest != "sha256:G2" || res.Watermark != 10 {
			t.Fatalf("expected G2/10 reservation, got %+v", res)
		}
		n := ReplayBufferedRequests()
		if n != 0 || len(queued) != 0 {
			t.Fatalf("G2: expected 0 requests, got %d %v", n, queued)
		}
	default:
		t.Fatalf("unknown CASE=%q", mode)
	}
}

// TestStartupUnavailableDoesNotFenceSnapshots verifies that transient
// ECONNREFUSED probes during initial Pod startup (before any snapshot exists)
// do not leave a stale activeRestore reservation that fences subsequent Replies.
func TestStartupUnavailableDoesNotFenceSnapshots(t *testing.T) {
	config.ResetRequestBufferForTest()
	ResetRestoreStateForTest()
	t.Cleanup(func() {
		config.ResetRequestBufferForTest()
		ResetRestoreStateForTest()
	})

	// Simulate initial Pod loading (model load takes ~15s -> healthMonitor flips unavailable)
	SetContainerUnavailable(true)
	SetContainerUnavailable(false)

	for i := 1; i <= 5; i++ {
		n := config.SaveRequestToBuffer(config.RequestData{Path: fmt.Sprint(i)})
		config.UpdateRequestToProcessed(n)
	}

	srv := &server{}
	ctx := context.Background()
	BeginSnapshot(1)
	if _, err := srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 1, Status: "frozen"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Reply(ctx, &pb.ReplySnapshotRequest{
		SnapshotGeneration: 1,
		SnapshotStatus:     "completed",
		LatestRequest:      5,
		ImageDigest:        "sha256:G1",
	}); err != nil {
		t.Fatal(err)
	}

	if got := GetLatestSnapshotDigest(); got != "sha256:G1" {
		t.Fatalf("expected committed digest sha256:G1, got %q", got)
	}
	if wm := config.GetSnapshotWatermark(); wm != 5 {
		t.Fatalf("expected watermark 5, got %d", wm)
	}
	res := BeginRestore()
	if res.UseBaseImage || res.ImageDigest != "sha256:G1" || res.Watermark != 5 {
		t.Fatalf("expected BeginRestore to pin sha256:G1/5, got %+v", res)
	}
}

// TestTwoPhaseDrainTimeoutLateRequestSurvivesAsyncReply verifies that an
// in-flight request which missed SNAPSHOT_DRAIN_TIMEOUT and finished between
// DumpFrozen (freeze) and async Reply (publish) is retained as late across the
// Reply and buffer GC rather than silently marked Snapshoted and lost.
func TestTwoPhaseDrainTimeoutLateRequestSurvivesAsyncReply(t *testing.T) {
	t.Setenv("CHECKPOINT_ENABLED", "true")
	config.ResetRequestBufferForTest()
	ResetRestoreStateForTest()
	t.Cleanup(func() {
		config.ResetRequestBufferForTest()
		ResetRestoreStateForTest()
	})

	srv := &server{}
	ctx := context.Background()

	// Requests 1..5 finished before freeze; request 6 is still in-flight (Pending)
	// when SNAPSHOT_DRAIN_TIMEOUT expires and snapshot G1 freezes at LatestRequest=6.
	for i := 1; i <= 5; i++ {
		n := config.SaveRequestToBuffer(config.RequestData{Path: fmt.Sprint(i)})
		config.UpdateRequestToProcessed(n)
	}
	n6 := config.SaveRequestToBuffer(config.RequestData{Path: "6"})
	if n6 != 6 {
		t.Fatalf("expected seq 6, got %d", n6)
	}

	BeginSnapshot(1)
	config.SetPendingSnapshotWatermark(6)
	if _, err := srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 1, Status: "frozen", LatestRequest: 6}); err != nil {
		t.Fatal(err)
	}

	// Request 6 finishes AFTER freeze but BEFORE async Reply(G1, 6) arrives!
	config.UpdateRequestToProcessed(6)

	// Async Reply(G1, 6) arrives 200s later and commits watermark=6.
	if _, err := srv.Reply(ctx, &pb.ReplySnapshotRequest{
		SnapshotGeneration: 1,
		SnapshotStatus:     "completed",
		LatestRequest:      6,
		ImageDigest:        "sha256:G1",
	}); err != nil {
		t.Fatal(err)
	}

	// Buffer GC must collect 1..5 but MUST NOT collect late request 6.
	config.RunBufferGCOnceForTest()

	var queued []string
	RegisterReprocessCallback(func(d config.RequestData) { queued = append(queued, d.Path) })
	_ = BeginRestore()
	n := ReplayBufferedRequests()
	if n != 1 || fmt.Sprint(queued) != "[6]" {
		t.Fatalf("expected late request [6] to survive async Reply and GC, got n=%d queued=%v", n, queued)
	}
}
