package heartbeat

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"
)

type fakePodInspector struct {
	id    PodIdentity
	found bool
	err   error
}

func (f *fakePodInspector) InspectTargetPod(_ context.Context, _, _, _, _ string) (PodIdentity, bool, error) {
	return f.id, f.found, f.err
}

func TestK8sPodDetectorBaselineAndChanges(t *testing.T) {
	insp := &fakePodInspector{
		found: true,
		id: PodIdentity{
			PodUID:        "uid-1",
			PodName:       "redis-abc",
			ContainerName: "redis",
			ContainerID:   "cri-o://ctr-1",
			RestartCount:  0,
			Ready:         true,
		},
	}

	det := NewK8sPodDetector(insp, "default", "redis", "redis", "app=redis")
	if det.Name() != "k8s" {
		t.Fatalf("detector name=%q, want k8s", det.Name())
	}
	if !det.OnSnapshotCompleted(context.Background()) {
		t.Fatal("OnSnapshotCompleted must succeed as a no-op for k8s detector")
	}

	// 1. First Ready observation establishes baseline -> Clean.
	v, err := det.Check(context.Background())
	if err != nil || v != VerdictClean {
		t.Fatalf("baseline check=(%v, %v), want (VerdictClean, nil)", v, err)
	}

	// 2. Unchanged identity -> Clean.
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictClean {
		t.Fatalf("steady check=(%v, %v), want (VerdictClean, nil)", v, err)
	}

	// 3. Pod becomes NotReady during outage/restore -> Unknown (must NOT clear gate verdict).
	insp.id.Ready = false
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictUnknown {
		t.Fatalf("not-ready check=(%v, %v), want (VerdictUnknown, nil)", v, err)
	}

	// 4. Restored pod comes up Ready with new PodUID -> Regression.
	insp.id = PodIdentity{
		PodUID:        "uid-2",
		PodName:       "redis-def",
		ContainerName: "redis",
		ContainerID:   "cri-o://ctr-2",
		RestartCount:  0,
		Ready:         true,
	}
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictRegression {
		t.Fatalf("new PodUID check=(%v, %v), want (VerdictRegression, nil)", v, err)
	}

	// 5. Subsequent check on the same new pod -> Clean (baseline updated).
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictClean {
		t.Fatalf("post-regression steady check=(%v, %v), want (VerdictClean, nil)", v, err)
	}

	// 6. Same PodUID, new ContainerID (in-place container restart) -> Regression.
	insp.id.ContainerID = "cri-o://ctr-3"
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictRegression {
		t.Fatalf("new ContainerID check=(%v, %v), want (VerdictRegression, nil)", v, err)
	}

	// 7. Same PodUID and ContainerID, higher RestartCount -> Regression.
	insp.id.RestartCount = 1
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictRegression {
		t.Fatalf("higher RestartCount check=(%v, %v), want (VerdictRegression, nil)", v, err)
	}
}

func TestK8sPodDetectorWaitsForHealthBeforeRegression(t *testing.T) {
	insp := &fakePodInspector{
		found: true,
		id: PodIdentity{
			PodUID:        "uid-1",
			PodName:       "faiss-http-0",
			ContainerName: "faiss",
			ContainerID:   "cri-o://ctr-1",
			Ready:         true,
		},
	}

	healthy := false
	det := NewK8sPodDetector(insp, "default", "faiss-http", "faiss", "app=faiss-http")
	det.healthCheckFn = func(_ context.Context) bool { return healthy }

	// Baseline establishment does not require healthCheckFn (initial startup).
	v, err := det.Check(context.Background())
	if err != nil || v != VerdictClean {
		t.Fatalf("baseline check=(%v, %v), want (VerdictClean, nil)", v, err)
	}

	// New pod comes up Ready before HTTP port is listening -> must stay VerdictUnknown.
	insp.id.PodUID = "uid-2"
	insp.id.PodName = "faiss-http-1"
	insp.id.ContainerID = "cri-o://ctr-2"
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictUnknown {
		t.Fatalf("unhealthy new pod check=(%v, %v), want (VerdictUnknown, nil)", v, err)
	}

	// Once HTTP /health returns 200 -> VerdictRegression fires and baseline advances.
	healthy = true
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictRegression {
		t.Fatalf("healthy new pod check=(%v, %v), want (VerdictRegression, nil)", v, err)
	}
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictClean {
		t.Fatalf("post-regression steady check=(%v, %v), want (VerdictClean, nil)", v, err)
	}
}

func TestParseTargetPodIdentitySelectsRunningAndNamedContainer(t *testing.T) {
	raw := []byte(`{
		"items": [
			{
				"metadata": {"name": "redis-old", "uid": "uid-old", "deletionTimestamp": "2026-12-10T00:00:00Z"},
				"status": {
					"phase": "Running",
					"containerStatuses": [
						{"name": "redis", "containerID": "cri-o://old", "restartCount": 0, "ready": true}
					]
				}
			},
			{
				"metadata": {"name": "redis-live", "uid": "uid-live"},
				"status": {
					"phase": "Running",
					"containerStatuses": [
						{"name": "metrics", "containerID": "cri-o://sidecar", "restartCount": 0, "ready": true},
						{"name": "redis", "containerID": "cri-o://live", "restartCount": 2, "ready": true}
					]
				}
			}
		]
	}`)

	id, found, err := parseTargetPodIdentity(raw, "redis", "redis")
	if err != nil {
		t.Fatalf("parseTargetPodIdentity error: %v", err)
	}
	if !found {
		t.Fatal("expected target pod to be found")
	}
	if id.PodUID != "uid-live" || id.ContainerName != "redis" || id.ContainerID != "cri-o://live" || id.RestartCount != 2 || !id.Ready {
		t.Fatalf("unexpected PodIdentity: %+v", id)
	}

	if _, _, err := parseTargetPodIdentity([]byte("{bad-json"), "redis", "redis"); err == nil {
		t.Fatal("expected error for malformed JSON")
	}
}

type stubDetector struct {
	verdict Verdict
	err     error
}

func (s *stubDetector) Name() string                             { return "stub" }
func (s *stubDetector) Check(_ context.Context) (Verdict, error) { return s.verdict, s.err }
func (s *stubDetector) OnSnapshotCompleted(_ context.Context) bool {
	return true
}

func TestRunDetectorCheckOrderingAndUnknownVerdict(t *testing.T) {
	emptyBuffer()
	t.Cleanup(func() {
		emptyBuffer()
		crController.CanaryVerdictPending.Store(false)
		crController.IsContainerUnavailable.Store(false)
	})

	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/write"})
	config.UpdateRequestToProcessed(num)

	// VerdictUnknown must keep CanaryVerdictPending=true and NOT trigger replay.
	crController.CanaryVerdictPending.Store(true)
	replayed := 0
	crController.RegisterReprocessCallback(func(config.RequestData) { replayed++ })

	if ok := runDetectorCheck(context.Background(), &stubDetector{verdict: VerdictUnknown}); ok {
		t.Fatal("runDetectorCheck should return false on VerdictUnknown")
	}
	if !crController.CanaryVerdictPending.Load() {
		t.Fatal("CanaryVerdictPending must stay true when verdict is VerdictUnknown")
	}
	if replayed != 0 {
		t.Fatalf("replayed=%d, want 0 on VerdictUnknown", replayed)
	}

	// VerdictRegression must replay BEFORE clearing CanaryVerdictPending.
	pendingDuringReplay := false
	crController.RegisterReprocessCallback(func(config.RequestData) {
		pendingDuringReplay = crController.CanaryVerdictPending.Load()
		replayed++
	})

	if ok := runDetectorCheck(context.Background(), &stubDetector{verdict: VerdictRegression}); !ok {
		t.Fatal("runDetectorCheck should return true on VerdictRegression")
	}
	if replayed != 1 {
		t.Fatalf("replayed=%d, want 1 on VerdictRegression", replayed)
	}
	if !pendingDuringReplay {
		t.Fatal("CanaryVerdictPending was cleared BEFORE replay finished")
	}
	if crController.CanaryVerdictPending.Load() {
		t.Fatal("CanaryVerdictPending must be false after VerdictRegression recovery")
	}
}

func TestCanaryDetectorDetectsRollbackAndRollsBackOnPostFailure(t *testing.T) {
	var stored uint64
	present := false
	failPost := false

	det := NewCanaryDetector("http://unused")
	det.getFn = func(_ string) (uint64, bool, error) {
		return stored, present, nil
	}
	det.postFn = func(_ string, val uint64) error {
		if failPost {
			return errors.New("write timeout")
		}
		stored = val
		present = true
		return nil
	}

	v, err := det.Check(context.Background())
	if err != nil || v != VerdictClean || stored != 1 {
		t.Fatalf("tick 1: v=%v err=%v stored=%d", v, err, stored)
	}
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictClean || stored != 2 {
		t.Fatalf("tick 2: v=%v err=%v stored=%d", v, err, stored)
	}

	// Simulate post failure: internal counter must not advance beyond 2.
	failPost = true
	if advanced := det.OnSnapshotCompleted(context.Background()); advanced {
		t.Fatal("OnSnapshotCompleted must report false when canary post fails")
	}
	failPost = false

	// Simulate restore to checkpoint value 1 -> regression detected.
	stored = 1
	v, err = det.Check(context.Background())
	if err != nil || v != VerdictRegression {
		t.Fatalf("rollback check: v=%v err=%v, want VerdictRegression", v, err)
	}
}

func TestHealthStateTransitions(t *testing.T) {
	crController.CanaryVerdictPending.Store(false)
	crController.IsContainerUnavailable.Store(false)
	t.Cleanup(func() {
		crController.CanaryVerdictPending.Store(false)
		crController.IsContainerUnavailable.Store(false)
	})

	h := &healthState{}

	// Local ephemeral port exhaustion must be ignored completely.
	h.handleProbe(0, syscall.EADDRNOTAVAIL, false)
	h.handleProbe(0, syscall.EADDRNOTAVAIL, false)
	if crController.IsContainerUnavailable.Load() || crController.CanaryVerdictPending.Load() {
		t.Fatal("EADDRNOTAVAIL must not close gate")
	}

	// HTTP 500 during flushGrace must not close gate.
	for i := 0; i < 10; i++ {
		h.handleProbe(500, nil, true)
	}
	if crController.IsContainerUnavailable.Load() {
		t.Fatal("5xx during flushGrace must not close gate")
	}

	// 2 consecutive ECONNREFUSED closes gate immediately even in flushGrace.
	h.handleProbe(0, syscall.ECONNREFUSED, true)
	if crController.IsContainerUnavailable.Load() {
		t.Fatal("1 ECONNREFUSED should not close gate yet")
	}
	h.handleProbe(0, syscall.ECONNREFUSED, true)
	if !crController.IsContainerUnavailable.Load() || !crController.CanaryVerdictPending.Load() {
		t.Fatal("2 consecutive ECONNREFUSED must close gate and set CanaryVerdictPending")
	}

	// 6 consecutive 200 OK must NOT reopen gate while CanaryVerdictPending is true.
	for i := 0; i < 6; i++ {
		h.handleProbe(200, nil, false)
	}
	if !crController.IsContainerUnavailable.Load() {
		t.Fatal("gate reopened before recovery detector delivered verdict")
	}

	// Once detector clears CanaryVerdictPending, next healthy probe reopens gate.
	crController.CanaryVerdictPending.Store(false)
	h.handleProbe(200, nil, false)
	if crController.IsContainerUnavailable.Load() {
		t.Fatal("gate did not reopen after verdict cleared and health succeeded")
	}
}
