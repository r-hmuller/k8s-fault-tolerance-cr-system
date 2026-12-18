package snapshotter

import (
	"context"
	"errors"
	"testing"
	"time"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"
	"interceptor-grpc/interceptor"
	protos "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
)

func resetSnapshotterTestState(t *testing.T) {
	t.Helper()
	origCreate := createSnapshotRPC
	origFreeze := freezeTimeout
	origReply := replyTimeout
	origQueueWait := maxQueueWait
	origQueuePoll := queuePollInterval

	t.Cleanup(func() {
		createSnapshotRPC = origCreate
		freezeTimeout = origFreeze
		replyTimeout = origReply
		maxQueueWait = origQueueWait
		queuePollInterval = origQueuePoll
		crController.ReleaseSnapshotCycle()
		snapshotGeneration.Store(0)
	})
}

func TestGenerateSnapshotDrainsInFlightAndSendsGeneration(t *testing.T) {
	resetSnapshotterTestState(t)

	t.Setenv("SERVICE_NAME", "redis-svc")
	t.Setenv("REGISTRY_NAME", "reg")
	t.Setenv("NAMESPACE", "default")
	t.Setenv("SNAPSHOT_DRAIN_TIMEOUT", "5")
	t.Setenv("TARGET_CONTAINER_NAME", "redis-main")
	t.Setenv("TARGET_LABEL_SELECTOR", "app=redis-svc")

	reqNum := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/k"})
	config.UpdateRequestToProcessed(reqNum)

	createCalled := make(chan *protos.CreateSnapshotRequest, 1)
	createSnapshotRPC = func(_ context.Context, req *protos.CreateSnapshotRequest) (*protos.AckResponse, error) {
		createCalled <- req
		return &protos.AckResponse{Response: true}, nil
	}
	freezeTimeout = 5 * time.Second
	replyTimeout = 10 * time.Second

	var drainedBeforeCreate bool
	var drainCalls int
	crController.RegisterDrainConnectionsCallback(func() {
		drainCalls++
		if len(createCalled) == 0 {
			drainedBeforeCreate = true
		}
	})
	t.Cleanup(func() { crController.RegisterDrainConnectionsCallback(nil) })

	crController.InFlightRequests.Add(1)
	gen := uint64(11)
	snapshotGeneration.Store(gen)
	crController.BeginSnapshot(gen)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		generateSnapshot(context.Background(), gen)
	}()

	select {
	case <-createCalled:
		t.Fatal("Create RPC fired while an in-flight request was still active")
	case <-time.After(60 * time.Millisecond):
	}

	if !crController.IsDoingSnapshot.Load() {
		t.Fatal("IsDoingSnapshot must be true while draining in-flight requests")
	}

	crController.InFlightRequests.Done()

	var got *protos.CreateSnapshotRequest
	select {
	case got = <-createCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Create RPC after in-flight drained")
	}
	<-done

	if got.SnapshotGeneration != gen {
		t.Fatalf("SnapshotGeneration=%d, want %d", got.SnapshotGeneration, gen)
	}
	if got.ContainerName != "redis-main" || got.LabelSelector != "app=redis-svc" {
		t.Fatalf("expected target container/selector propagation, got (%q, %q)", got.ContainerName, got.LabelSelector)
	}
	if drainCalls != 1 || !drainedBeforeCreate {
		t.Fatalf("expected DrainConnections once before Create RPC, calls=%d beforeCreate=%v", drainCalls, drainedBeforeCreate)
	}
	if got.ServiceName != "redis-svc" || got.Namespace != "default" || got.RegistryName != "reg" {
		t.Fatalf("unexpected CreateSnapshotRequest metadata: %+v", got)
	}
	if got.LatestRequest < reqNum {
		t.Fatalf("LatestRequest=%d, want >= %d", got.LatestRequest, reqNum)
	}
	if !crController.IsDoingSnapshot.Load() || !crController.IsPublishingSnapshot.Load() {
		t.Fatal("both freeze and publish states must remain active while waiting for daemon callbacks")
	}
}

func TestGenerateSnapshotFreezeAndReplySafetyNets(t *testing.T) {
	resetSnapshotterTestState(t)

	t.Setenv("SNAPSHOT_DRAIN_TIMEOUT", "1")
	createSnapshotRPC = func(_ context.Context, _ *protos.CreateSnapshotRequest) (*protos.AckResponse, error) {
		return &protos.AckResponse{Response: true}, nil
	}
	freezeTimeout = 50 * time.Millisecond
	replyTimeout = 200 * time.Millisecond

	gen := uint64(21)
	snapshotGeneration.Store(gen)
	crController.BeginSnapshot(gen)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	generateSnapshot(context.Background(), gen)

	// Após freezeTimeout, apenas o gate de tráfego deve abrir; o lock de
	// publicação deve continuar ativo até replyTimeout.
	time.Sleep(110 * time.Millisecond)
	if crController.IsDoingSnapshot.Load() {
		t.Fatal("freeze safety-net should have released IsDoingSnapshot")
	}
	if !crController.IsPublishingSnapshot.Load() {
		t.Fatal("publish lock must remain held until replyTimeout")
	}

	time.Sleep(160 * time.Millisecond)
	if crController.IsPublishingSnapshot.Load() {
		t.Fatal("reply safety-net should have released IsPublishingSnapshot")
	}
	config.SnapshotLock.Lock()
	taking := config.IsSnapshotBeingTaken
	config.SnapshotLock.Unlock()
	if taking {
		t.Fatal("reply safety-net should have cleared IsSnapshotBeingTaken")
	}
}

func TestGenerateSnapshotSafetyNetIgnoresNewerGeneration(t *testing.T) {
	resetSnapshotterTestState(t)

	t.Setenv("SNAPSHOT_DRAIN_TIMEOUT", "1")
	createSnapshotRPC = func(_ context.Context, _ *protos.CreateSnapshotRequest) (*protos.AckResponse, error) {
		return &protos.AckResponse{Response: true}, nil
	}
	freezeTimeout = 60 * time.Millisecond
	replyTimeout = 90 * time.Millisecond

	snapshotGeneration.Store(31)
	crController.BeginSnapshot(31)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	generateSnapshot(context.Background(), 31)

	// Simula conclusão rápida da geração 31 e início da geração 32 antes de
	// os timers da geração 31 dispararem.
	snapshotGeneration.Store(32)
	crController.BeginSnapshot(32)
	crController.IsDoingSnapshot.Store(true)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = true
	config.SnapshotLock.Unlock()

	time.Sleep(150 * time.Millisecond)

	if !crController.IsDoingSnapshot.Load() {
		t.Fatal("safety-net from generation 31 must not release traffic gate of generation 32")
	}
	if !crController.IsPublishingSnapshot.Load() {
		t.Fatal("safety-net from generation 31 must not release publish lock of generation 32")
	}
}

func TestGenerateSnapshotCreateFailureReleasesAllLocks(t *testing.T) {
	resetSnapshotterTestState(t)
	t.Setenv("SNAPSHOT_DRAIN_TIMEOUT", "1")

	cases := []struct {
		name string
		rpc  func(context.Context, *protos.CreateSnapshotRequest) (*protos.AckResponse, error)
	}{
		{
			name: "rpc error",
			rpc: func(_ context.Context, _ *protos.CreateSnapshotRequest) (*protos.AckResponse, error) {
				return nil, errors.New("connection refused")
			},
		},
		{
			name: "daemon rejected",
			rpc: func(_ context.Context, _ *protos.CreateSnapshotRequest) (*protos.AckResponse, error) {
				return &protos.AckResponse{Response: false, Error: "busy"}, nil
			},
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			createSnapshotRPC = tc.rpc
			gen := uint64(40 + i)
			snapshotGeneration.Store(gen)
			crController.BeginSnapshot(gen)
			config.SnapshotLock.Lock()
			config.IsSnapshotBeingTaken = true
			config.SnapshotLock.Unlock()

			generateSnapshot(context.Background(), gen)

			if crController.IsDoingSnapshot.Load() {
				t.Fatal("IsDoingSnapshot must be cleared on Create failure")
			}
			if crController.IsPublishingSnapshot.Load() {
				t.Fatal("IsPublishingSnapshot must be cleared on Create failure")
			}
			config.SnapshotLock.Lock()
			taking := config.IsSnapshotBeingTaken
			config.SnapshotLock.Unlock()
			if taking {
				t.Fatal("IsSnapshotBeingTaken must be cleared on Create failure")
			}
		})
	}
}

func TestWaitRecoveryQueueDrain(t *testing.T) {
	resetSnapshotterTestState(t)

	maxQueueWait = 200 * time.Millisecond
	queuePollInterval = 10 * time.Millisecond

	interceptor.QueueLength.Store(2)
	t.Cleanup(func() { interceptor.QueueLength.Store(0) })

	go func() {
		time.Sleep(35 * time.Millisecond)
		interceptor.QueueLength.Store(0)
	}()

	start := time.Now()
	waitRecoveryQueueDrain()
	elapsed := time.Since(start)

	if elapsed < 25*time.Millisecond {
		t.Fatalf("waitRecoveryQueueDrain returned too early (%v) while queue was non-empty", elapsed)
	}
	if elapsed >= maxQueueWait {
		t.Fatalf("waitRecoveryQueueDrain hit maxQueueWait (%v) even though queue drained", elapsed)
	}
}
