package crController

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"interceptor-grpc/config"

	snapshotpb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
)

func seedBufferedRequests(t *testing.T, count int) {
	t.Helper()
	config.ResetRequestBufferForTest()
	for i := 1; i <= count; i++ {
		num := config.SaveRequestToBuffer(config.RequestData{
			Method: "POST",
			Path:   fmt.Sprintf("/req/%d", i),
			Body:   []byte("payload"),
		})
		if num != uint64(i) {
			t.Fatalf("unexpected request number %d want %d", num, i)
		}
		config.UpdateRequestToProcessed(num)
	}
}

func TestTier1SameNodeSelectionAndTier2FallbackPreservesBuffer(t *testing.T) {
	ResetRestoreStateForTest()
	seedBufferedRequests(t, 12)
	t.Cleanup(func() {
		config.ResetRequestBufferForTest()
		ResetRestoreStateForTest()
		RegisterReprocessBatchCallback(nil)
	})

	var replayed []string
	RegisterReprocessBatchCallback(func(batch []config.RequestData) {
		for _, item := range batch {
			replayed = append(replayed, item.Path)
		}
	})

	srv := &server{}
	// Gen 1 completes Tier-2 remote commit at watermark 6.
	BeginSnapshot(1)
	if _, err := srv.Reply(context.Background(), &snapshotpb.ReplySnapshotRequest{
		SnapshotStatus:     "completed",
		ServiceName:        "llama-server",
		SnapshotGeneration: 1,
		LatestRequest:      6,
		ImageDigest:        "sha256:tier2gen1",
	}); err != nil {
		t.Fatalf("Reply gen1: %v", err)
	}

	// Gen 2 commits Tier-1 local NVMe at watermark 10 on worker1 BEFORE Tier-2 finishes.
	BeginSnapshot(2)
	ok := CommitLocalTier1(LocalCommitRequest{
		Generation:       2,
		Watermark:        10,
		LocalImage:       "localhost/cr-local-llama-server:gen-2",
		LocalNode:        "worker1",
		CommitDurationMs: 49000,
	})
	if !ok {
		t.Fatalf("expected Tier-1 CommitLocal to succeed")
	}

	// Safety check: replay buffer GC watermark MUST remain pinned to Tier-2 (6), NOT 10.
	if got := config.GetSnapshotWatermark(); got != 6 {
		t.Fatalf("snapshot watermark advanced to %d after Tier-1 local commit; want 6 (Tier-2)", got)
	}

	// Case A: Heartbeat detects pod crash first (SetContainerUnavailable(true)),
	// then Operator sees worker1 is Ready and calls BeginRestoreForNode("worker1").
	SetContainerUnavailable(true)
	res := BeginRestoreForNode("worker1")
	if res.Tier != "tier1-local" || res.LocalImage != "localhost/cr-local-llama-server:gen-2" || res.Watermark != 10 {
		t.Fatalf("unexpected Tier-1 reservation: %+v", res)
	}
	// Idempotent retry after operator claim keeps the exact same reservation.
	resRetry := BeginRestoreForNode("")
	if resRetry.Tier != "tier1-local" || resRetry.Watermark != 10 {
		t.Fatalf("retry should remain pinned to Tier-1: %+v", resRetry)
	}

	// Replay from Tier-1 watermark 10 -> strictly requests /req/11 and /req/12.
	n := ReplayBufferedRequests()
	if n != 2 || len(replayed) != 2 || replayed[0] != "/req/11" || replayed[1] != "/req/12" {
		t.Fatalf("Tier-1 replay mismatch: n=%d replayed=%v, want [/req/11 /req/12]", n, replayed)
	}

	// Case B: Node failure (worker1 NotReady -> operator passes empty targetNode).
	ResetRestoreStateForTest()
	seedBufferedRequests(t, 12)
	replayed = nil

	BeginSnapshot(1)
	_, _ = srv.Reply(context.Background(), &snapshotpb.ReplySnapshotRequest{
		SnapshotStatus:     "completed",
		ServiceName:        "llama-server",
		SnapshotGeneration: 1,
		LatestRequest:      6,
		ImageDigest:        "sha256:tier2gen1",
	})
	BeginSnapshot(2)
	_ = CommitLocalTier1(LocalCommitRequest{
		Generation: 2,
		Watermark:  10,
		LocalImage: "localhost/cr-local-llama-server:gen-2",
		LocalNode:  "worker1",
	})

	resFallback := BeginRestoreForNode("")
	if resFallback.Tier != "tier2-remote" || resFallback.ImageDigest != "sha256:tier2gen1" || resFallback.Watermark != 6 {
		t.Fatalf("expected Tier-2 fallback reservation, got %+v", resFallback)
	}
	n = ReplayBufferedRequests()
	if n != 6 || len(replayed) != 6 || replayed[0] != "/req/7" || replayed[5] != "/req/12" {
		t.Fatalf("Tier-2 fallback replay mismatch: n=%d replayed=%v, want [/req/7../req/12]", n, replayed)
	}
}

func TestTier1CommitLocalFencedAfterBeginRestore(t *testing.T) {
	ResetRestoreStateForTest()
	seedBufferedRequests(t, 10)
	t.Cleanup(func() {
		config.ResetRequestBufferForTest()
		ResetRestoreStateForTest()
	})

	srv := &server{}
	BeginSnapshot(1)
	_, _ = srv.Reply(context.Background(), &snapshotpb.ReplySnapshotRequest{
		SnapshotStatus:     "completed",
		ServiceName:        "faiss",
		SnapshotGeneration: 1,
		LatestRequest:      6,
		ImageDigest:        "sha256:g1",
	})
	_ = CommitLocalTier1(LocalCommitRequest{
		Generation: 1,
		Watermark:  6,
		LocalImage: "localhost/cr-local-faiss:gen-1",
		LocalNode:  "worker1",
	})

	// Gen 2 starts uploading; pod crashes before Gen 2 commits Tier-1 or Tier-2.
	BeginSnapshot(2)
	res := BeginRestoreForNode("worker1")
	if res.Tier != "tier1-local" || res.Watermark != 6 || res.LocalImage != "localhost/cr-local-faiss:gen-1" {
		t.Fatalf("expected pinned gen-1 Tier-1 reservation, got %+v", res)
	}

	// Late HTTP CommitLocal from pre-crash gen 2 MUST be fenced!
	req := httptest.NewRequest(http.MethodPost, "/_internal/commit_local", strings.NewReader(
		`{"generation":2,"watermark":10,"local_image":"localhost/cr-local-faiss:gen-2","local_node":"worker1","commit_duration_ms":30000}`,
	))
	rec := httptest.NewRecorder()
	CommitLocalHandler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("CommitLocalHandler HTTP %d", rec.Code)
	}
	var out map[string]bool
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	if out["committed"] {
		t.Fatalf("late pre-crash gen-2 CommitLocal MUST be fenced")
	}
	if GetLatestLocalImage() != "localhost/cr-local-faiss:gen-1" || GetLatestLocalWatermark() != 6 {
		t.Fatalf("fenced CommitLocal mutated local checkpoint state: img=%s wm=%d", GetLatestLocalImage(), GetLatestLocalWatermark())
	}
}
