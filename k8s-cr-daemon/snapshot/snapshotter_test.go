package snapshot

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/r-hmuller/k8s-cr-daemon/entity"
	"github.com/r-hmuller/k8s-cr-daemon/k8s"
)

func TestTwoPhaseOrderDumpFrozenBeforePublish(t *testing.T) {
	var events []string
	var gotDigest string
	var gotGen uint64
	var gotArtifactSize int64
	var gotPublishMs int64

	ops := snapshotOps{
		getPod: func(_ context.Context, req entity.SnapshotRequest) (k8s.KubeletSnapshot, error) {
			events = append(events, "getPod")
			return k8s.KubeletSnapshot{Namespace: req.Namespace, PodName: "pod-1", ContainerName: "app", ServiceName: req.ServiceName}, nil
		},
		createDump: func(_ context.Context, _ k8s.KubeletSnapshot) (string, error) {
			events = append(events, "createDump")
			return "/tmp/fake-checkpoint.tar", nil
		},
		statFileSize: func(_ string) int64 {
			return 64 * 1024 * 1024
		},
		sendDumpFrozen: func(_ context.Context, req entity.SnapshotRequest, status string, _ int64) {
			events = append(events, "dumpFrozen:"+status)
			gotGen = req.SnapshotGeneration
		},
		publishOCI: func(_ context.Context, _ string, _ k8s.KubeletSnapshot) (string, error) {
			events = append(events, "publishOCI")
			return "sha256:123456", nil
		},
		removeFile: func(_ string) {
			events = append(events, "removeFile")
		},
		shouldSendReply: func() bool { return true },
		sendCompleteReply: func(_ context.Context, _ entity.SnapshotRequest, status string, digest string, artifactSizeBytes int64, publishDurationMs int64) {
			events = append(events, "reply:"+status)
			gotDigest = digest
			gotArtifactSize = artifactSizeBytes
			gotPublishMs = publishDurationMs
		},
	}

	executeSnapshotWithOps(context.Background(), entity.SnapshotRequest{
		Namespace:          "default",
		ServiceName:        "redis-svc",
		RegistryName:       "reg",
		LatestRequest:      500,
		SnapshotGeneration: 7,
	}, ops)

	want := []string{"getPod", "createDump", "dumpFrozen:frozen", "publishOCI", "removeFile", "reply:completed"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events=%v, want %v", events, want)
	}
	if gotDigest != "sha256:123456" {
		t.Fatalf("digest=%q, want sha256:123456", gotDigest)
	}
	if gotGen != 7 {
		t.Fatalf("generation=%d, want 7", gotGen)
	}
	if gotArtifactSize != 64*1024*1024 {
		t.Fatalf("artifactSizeBytes=%d, want %d", gotArtifactSize, 64*1024*1024)
	}
	if gotPublishMs < 0 {
		t.Fatalf("publishDurationMs=%d, want >= 0", gotPublishMs)
	}
}

func TestDumpFailureSkipsPublishAndReply(t *testing.T) {
	var events []string

	ops := snapshotOps{
		getPod: func(_ context.Context, req entity.SnapshotRequest) (k8s.KubeletSnapshot, error) {
			return k8s.KubeletSnapshot{Namespace: req.Namespace, PodName: "pod-1", ContainerName: "app", ServiceName: req.ServiceName}, nil
		},
		createDump: func(_ context.Context, _ k8s.KubeletSnapshot) (string, error) {
			return "", errors.New("criu dump failed")
		},
		sendDumpFrozen: func(_ context.Context, _ entity.SnapshotRequest, status string, _ int64) {
			events = append(events, "dumpFrozen:"+status)
		},
		publishOCI: func(_ context.Context, _ string, _ k8s.KubeletSnapshot) (string, error) {
			events = append(events, "publishOCI")
			return "", nil
		},
		removeFile:      func(_ string) { events = append(events, "removeFile") },
		shouldSendReply: func() bool { return true },
		sendCompleteReply: func(_ context.Context, _ entity.SnapshotRequest, status string, _ string, _ int64, _ int64) {
			events = append(events, "reply:"+status)
		},
	}

	executeSnapshotWithOps(context.Background(), entity.SnapshotRequest{
		Namespace:   "default",
		ServiceName: "redis-dump-fail",
	}, ops)

	want := []string{"dumpFrozen:failed"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events=%v, want %v", events, want)
	}
}

func TestPublishFailureAfterFreezeSendsFailedReplyAndCleansTar(t *testing.T) {
	var events []string

	ops := snapshotOps{
		getPod: func(_ context.Context, req entity.SnapshotRequest) (k8s.KubeletSnapshot, error) {
			return k8s.KubeletSnapshot{Namespace: req.Namespace, PodName: "pod-1", ContainerName: "app", ServiceName: req.ServiceName}, nil
		},
		createDump: func(_ context.Context, _ k8s.KubeletSnapshot) (string, error) {
			return "/tmp/fake-checkpoint.tar", nil
		},
		sendDumpFrozen: func(_ context.Context, _ entity.SnapshotRequest, status string, _ int64) {
			events = append(events, "dumpFrozen:"+status)
		},
		publishOCI: func(_ context.Context, _ string, _ k8s.KubeletSnapshot) (string, error) {
			return "", errors.New("registry unavailable")
		},
		removeFile:      func(_ string) { events = append(events, "removeFile") },
		shouldSendReply: func() bool { return true },
		sendCompleteReply: func(_ context.Context, _ entity.SnapshotRequest, status string, _ string, _ int64, _ int64) {
			events = append(events, "reply:"+status)
		},
	}

	executeSnapshotWithOps(context.Background(), entity.SnapshotRequest{
		Namespace:   "default",
		ServiceName: "redis-publish-fail",
	}, ops)

	want := []string{"dumpFrozen:frozen", "removeFile", "reply:failed"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events=%v, want %v", events, want)
	}
}

func TestConcurrentSnapshotSameServiceRejected(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var rejected bool
	var mu sync.Mutex

	firstOps := snapshotOps{
		getPod: func(_ context.Context, req entity.SnapshotRequest) (k8s.KubeletSnapshot, error) {
			close(started)
			<-release
			return k8s.KubeletSnapshot{Namespace: req.Namespace, PodName: "pod-1", ContainerName: "app", ServiceName: req.ServiceName}, nil
		},
		createDump:        func(_ context.Context, _ k8s.KubeletSnapshot) (string, error) { return "/tmp/x.tar", nil },
		publishOCI:        func(_ context.Context, _ string, _ k8s.KubeletSnapshot) (string, error) { return "sha256:ok", nil },
		removeFile:        func(_ string) {},
		shouldSendReply:   func() bool { return false },
		sendDumpFrozen:    func(_ context.Context, _ entity.SnapshotRequest, _ string, _ int64) {},
		sendCompleteReply: func(_ context.Context, _ entity.SnapshotRequest, _ string, _ string, _ int64, _ int64) {},
	}

	secondOps := firstOps
	secondOps.shouldSendReply = func() bool { return true }
	secondOps.sendDumpFrozen = func(_ context.Context, _ entity.SnapshotRequest, status string, _ int64) {
		mu.Lock()
		rejected = status == "failed"
		mu.Unlock()
	}

	req := entity.SnapshotRequest{Namespace: "default", ServiceName: "redis-concurrent"}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		executeSnapshotWithOps(context.Background(), req, firstOps)
	}()

	<-started
	executeSnapshotWithOps(context.Background(), req, secondOps)
	close(release)
	wg.Wait()

	mu.Lock()
	gotRejected := rejected
	mu.Unlock()
	if !gotRejected {
		t.Fatal("expected concurrent snapshot for same service to fail immediately via DumpFrozen(failed)")
	}
}
