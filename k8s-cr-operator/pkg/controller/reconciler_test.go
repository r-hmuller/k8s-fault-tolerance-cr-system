package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/r-hmuller/k8s-cr-operator/pkg/types"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func makeTestCR(name, interceptorURL string, stripArgs bool) *unstructured.Unstructured {
	cw := types.CheckpointWorkload{
		TypeMeta: metav1.TypeMeta{
			APIVersion: types.Group + "/" + types.Version,
			Kind:       types.Kind,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			UID:       k8stypes.UID("cw-uid-1234"),
		},
		Spec: types.CheckpointWorkloadSpec{
			BaseImage:          "ghcr.io/ggml-org/llama.cpp:server",
			CheckpointRepo:     "10.10.1.20:5000/llama-server",
			InterceptorURL:     interceptorURL,
			ContainerName:      "llama-server",
			StripArgsOnRestore: stripArgs,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "llama-server"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "llama-server",
							Image: "ghcr.io/ggml-org/llama.cpp:server",
							Args:  []string{"-m", "/models/qwen.gguf", "--ctx-size", "16384"},
						},
					},
				},
			},
		},
	}
	raw, _ := json.Marshal(cw)
	var obj map[string]interface{}
	_ = json.Unmarshal(raw, &obj)
	return &unstructured.Unstructured{Object: obj}
}

func newTestHarness(t *testing.T, cr *unstructured.Unstructured) (*Reconciler, *kubefake.Clientset, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	kube := kubefake.NewSimpleClientset()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClient(scheme, cr)
	rec := NewReconciler(kube, dyn)
	rec.RecreateDelay = -1 // no sleep in unit tests
	return rec, kube, dyn
}

func TestInitialCreationAndDigestPinnedRestore(t *testing.T) {
	var beginCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/_internal/begin_restore" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		beginCalls.Add(1)
		_ = json.NewEncoder(w).Encode(types.RestoreReservation{
			Active:       true,
			RestoreID:    1,
			ImageDigest:  "sha256:abcdef123456",
			Watermark:    6,
			Generation:   1,
			UseBaseImage: false,
		})
	}))
	defer srv.Close()

	ctx := context.Background()
	cr := makeTestCR("llama-server", srv.URL, true)
	rec, kube, dyn := newTestHarness(t, cr)

	// 1. Initial reconcile must create llama-server-0 with BaseImage and NOT call BeginRestore.
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}
	if beginCalls.Load() != 0 {
		t.Fatalf("BeginRestore must not be called on initial pod creation")
	}
	pod0, err := kube.CoreV1().Pods("default").Get(ctx, "llama-server-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected llama-server-0: %v", err)
	}
	pod0.UID = "pod-uid-0"
	pod0.Status.Phase = corev1.PodRunning
	pod0.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod0, metav1.UpdateOptions{})
	if pod0.Spec.Containers[0].Image != "ghcr.io/ggml-org/llama.cpp:server" {
		t.Fatalf("unexpected initial image %s", pod0.Spec.Containers[0].Image)
	}
	if len(pod0.Spec.Containers[0].Args) != 4 {
		t.Fatalf("expected original args on initial pod, got %v", pod0.Spec.Containers[0].Args)
	}

	// Sync ActivePodUID & Running phase
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("running sync reconcile failed: %v", err)
	}

	// 2. Simulate Pod crash/deletion (`kubectl delete pod --force --grace-period=0`)
	if err := kube.CoreV1().Pods("default").Delete(ctx, "llama-server-0", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	// 3. Reconcile must invoke BeginRestore and create llama-server-1 with immutable @sha256 digest & stripped args!
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("restore reconcile failed: %v", err)
	}
	if beginCalls.Load() != 1 {
		t.Fatalf("expected 1 BeginRestore call, got %d", beginCalls.Load())
	}
	pod1, err := kube.CoreV1().Pods("default").Get(ctx, "llama-server-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected llama-server-1: %v", err)
	}
	wantImg := "10.10.1.20:5000/llama-server@sha256:abcdef123456"
	if pod1.Spec.Containers[0].Image != wantImg {
		t.Fatalf("expected immutable image %s, got %s", wantImg, pod1.Spec.Containers[0].Image)
	}
	if len(pod1.Spec.Containers[0].Args) != 0 {
		t.Fatalf("expected stripped args on checkpoint restore, got %v", pod1.Spec.Containers[0].Args)
	}
	if pod1.Spec.Containers[0].ImagePullPolicy != corev1.PullAlways {
		t.Fatalf("expected PullAlways on checkpoint restore")
	}

	// Verify CRD status recorded full recovery metadata
	u, err := dyn.Resource(types.GVR).Namespace("default").Get(ctx, "llama-server", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := unstructuredToWorkload(u)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Status.RestoreCount != 1 || !updated.Status.UsedCheckpointOnLastRestore || updated.Status.LastRestoredWatermark != 6 {
		t.Fatalf("unexpected status after restore: %+v", updated.Status)
	}
}

func TestRestoreFallbackToBaseImageBeforeFirstCheckpoint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(types.RestoreReservation{
			Active:       true,
			RestoreID:    1,
			ImageDigest:  "",
			Watermark:    0,
			UseBaseImage: true,
		})
	}))
	defer srv.Close()

	ctx := context.Background()
	cr := makeTestCR("llama-server", srv.URL, true)
	rec, kube, dyn := newTestHarness(t, cr)

	_, _ = rec.Reconcile(ctx, "default", "llama-server")
	pod0, _ := kube.CoreV1().Pods("default").Get(ctx, "llama-server-0", metav1.GetOptions{})
	pod0.UID = "pod-uid-0"
	pod0.Status.Phase = corev1.PodFailed
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod0, metav1.UpdateOptions{})

	// Reconcile detects PodFailed -> calls BeginRestore -> deletes dead pod -> recreates with BaseImage + args!
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("fallback reconcile failed: %v", err)
	}
	pod1, err := kube.CoreV1().Pods("default").Get(ctx, "llama-server-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected llama-server-1: %v", err)
	}
	if pod1.Spec.Containers[0].Image != "ghcr.io/ggml-org/llama.cpp:server" {
		t.Fatalf("expected base image fallback, got %s", pod1.Spec.Containers[0].Image)
	}
	if len(pod1.Spec.Containers[0].Args) != 4 {
		t.Fatalf("expected args preserved on base image fallback, got %v", pod1.Spec.Containers[0].Args)
	}
	u, _ := dyn.Resource(types.GVR).Namespace("default").Get(ctx, "llama-server", metav1.GetOptions{})
	updated, _ := unstructuredToWorkload(u)
	if updated.Status.UsedCheckpointOnLastRestore || updated.Status.RestoreCount != 1 {
		t.Fatalf("unexpected status on base fallback: %+v", updated.Status)
	}
}

func TestDeletingCRDoesNotRecreatePod(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("BeginRestore must not be called when CR is deleting")
	}))
	defer srv.Close()

	ctx := context.Background()
	cr := makeTestCR("llama-server", srv.URL, true)
	now := metav1.Now()
	cr.SetDeletionTimestamp(&now)
	rec, kube, _ := newTestHarness(t, cr)

	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("reconcile deleting CR failed: %v", err)
	}
	pods, _ := kube.CoreV1().Pods("default").List(ctx, metav1.ListOptions{})
	if len(pods.Items) != 0 {
		t.Fatalf("expected 0 pods for deleting CR, got %d", len(pods.Items))
	}
}

func TestOperatorRecoversRestoreCountAfterStatusConflict(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(types.RestoreReservation{
			Active:       true,
			RestoreID:    1,
			ImageDigest:  "sha256:abcdef123456",
			Watermark:    6,
			Generation:   1,
			UseBaseImage: false,
		})
	}))
	defer srv.Close()

	ctx := context.Background()
	cr := makeTestCR("llama-server", srv.URL, true)
	rec, kube, dyn := newTestHarness(t, cr)

	// Create initial pod-0 and mark it Running
	_, _ = rec.Reconcile(ctx, "default", "llama-server")
	pod0, _ := kube.CoreV1().Pods("default").Get(ctx, "llama-server-0", metav1.GetOptions{})
	pod0.UID = "pod-uid-0"
	pod0.Status.Phase = corev1.PodRunning
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod0, metav1.UpdateOptions{})
	_, _ = rec.Reconcile(ctx, "default", "llama-server")

	// Delete pod-0 and create pod-1 via Reconcile
	_ = kube.CoreV1().Pods("default").Delete(ctx, "llama-server-0", metav1.DeleteOptions{})
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("restore reconcile failed: %v", err)
	}

	// Simulate that UpdateStatus had failed right after creating pod-1 by rolling CR status back to RestoreCount=0
	u, _ := dyn.Resource(types.GVR).Namespace("default").Get(ctx, "llama-server", metav1.GetOptions{})
	u.Object["status"] = map[string]interface{}{
		"phase":         "Running",
		"activePodName": "llama-server-0",
		"activePodUID":  "pod-uid-0",
		"restoreCount":  int64(0),
	}
	_, _ = dyn.Resource(types.GVR).Namespace("default").Update(ctx, u, metav1.UpdateOptions{})

	// Next reconcile enters Case 1 (active pod-1 exists) and must recover RestoreCount=1 + digest/watermark from Pod annotations!
	pod1, _ := kube.CoreV1().Pods("default").Get(ctx, "llama-server-1", metav1.GetOptions{})
	pod1.UID = "pod-uid-1"
	pod1.Status.Phase = corev1.PodRunning
	pod1.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod1, metav1.UpdateOptions{})

	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("recovery sync reconcile failed: %v", err)
	}
	u2, _ := dyn.Resource(types.GVR).Namespace("default").Get(ctx, "llama-server", metav1.GetOptions{})
	st, err := unstructuredToWorkload(u2)
	if err != nil {
		t.Fatal(err)
	}
	if st.Status.RestoreCount != 1 || !st.Status.UsedCheckpointOnLastRestore ||
		st.Status.LastRestoredDigest != "sha256:abcdef123456" || st.Status.LastRestoredWatermark != 6 {
		t.Fatalf("failed to recover restore status from pod annotations: %+v", st.Status)
	}

	// Second crash must now cleanly create llama-server-2 (no collision with llama-server-1)
	_ = kube.CoreV1().Pods("default").Delete(ctx, "llama-server-1", metav1.DeleteOptions{})
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("second restore reconcile failed: %v", err)
	}
	if _, err := kube.CoreV1().Pods("default").Get(ctx, "llama-server-2", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected llama-server-2 after second crash, got %v", err)
	}
}

func TestTier1LocalSelectionAndNodeNotReadyFallback(t *testing.T) {
	var seenNodes []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node := r.URL.Query().Get("node")
		seenNodes = append(seenNodes, node)
		if node == "worker1" {
			_ = json.NewEncoder(w).Encode(types.RestoreReservation{
				Active:       true,
				RestoreID:    1,
				Tier:         "tier1-local",
				LocalImage:   "localhost/cr-local-llama-server:gen-2",
				LocalNode:    "worker1",
				ImageDigest:  "sha256:tier2gen1",
				Watermark:    10,
				Generation:   2,
				UseBaseImage: false,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(types.RestoreReservation{
			Active:       true,
			RestoreID:    2,
			Tier:         "tier2-remote",
			ImageDigest:  "sha256:tier2gen1",
			Watermark:    6,
			Generation:   1,
			UseBaseImage: false,
		})
	}))
	defer srv.Close()

	ctx := context.Background()
	cr := makeTestCR("llama-server", srv.URL, true)
	_ = unstructured.SetNestedField(cr.Object, "worker1", "spec", "template", "spec", "nodeName")
	rec, kube, dyn := newTestHarness(t, cr)

	// Mark worker1 as Ready -> Tier-1 local NVMe must be selected with PullNever.
	_, _ = kube.CoreV1().Nodes().Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "worker1"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}, metav1.CreateOptions{})

	_, _ = rec.Reconcile(ctx, "default", "llama-server")
	pod0, _ := kube.CoreV1().Pods("default").Get(ctx, "llama-server-0", metav1.GetOptions{})
	pod0.UID = "pod-uid-0"
	pod0.Status.Phase = corev1.PodRunning
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod0, metav1.UpdateOptions{})
	_, _ = rec.Reconcile(ctx, "default", "llama-server")

	_ = kube.CoreV1().Pods("default").Delete(ctx, "llama-server-0", metav1.DeleteOptions{})
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("tier-1 reconcile failed: %v", err)
	}
	pod1, err := kube.CoreV1().Pods("default").Get(ctx, "llama-server-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected llama-server-1: %v", err)
	}
	if pod1.Spec.Containers[0].Image != "localhost/cr-local-llama-server:gen-2" ||
		pod1.Spec.Containers[0].ImagePullPolicy != corev1.PullNever ||
		len(pod1.Spec.Containers[0].Args) != 0 ||
		pod1.Annotations[annRestoreTier] != "tier1-local" {
		t.Fatalf("unexpected Tier-1 replacement pod: img=%s pull=%s args=%v tier=%s",
			pod1.Spec.Containers[0].Image, pod1.Spec.Containers[0].ImagePullPolicy, pod1.Spec.Containers[0].Args, pod1.Annotations[annRestoreTier])
	}

	// Mark llama-server-1 running with UID (as kubelet does in production) before simulating second failure.
	pod1.UID = "pod-uid-1"
	pod1.Status.Phase = corev1.PodRunning
	pod1.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod1, metav1.UpdateOptions{})
	_, _ = rec.Reconcile(ctx, "default", "llama-server")

	// Simulate worker1 becoming NotReady -> operator passes empty node -> Tier-2 remote fallback.
	nodeObj, _ := kube.CoreV1().Nodes().Get(ctx, "worker1", metav1.GetOptions{})
	nodeObj.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}
	_, _ = kube.CoreV1().Nodes().Update(ctx, nodeObj, metav1.UpdateOptions{})

	_ = kube.CoreV1().Pods("default").Delete(ctx, "llama-server-1", metav1.DeleteOptions{})
	if _, err := rec.Reconcile(ctx, "default", "llama-server"); err != nil {
		t.Fatalf("tier-2 fallback reconcile failed: %v", err)
	}
	pod2, err := kube.CoreV1().Pods("default").Get(ctx, "llama-server-2", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected llama-server-2: %v", err)
	}
	if pod2.Spec.Containers[0].Image != "10.10.1.20:5000/llama-server@sha256:tier2gen1" ||
		pod2.Annotations[annRestoreTier] != "tier2-remote" {
		t.Fatalf("unexpected Tier-2 fallback pod: img=%s tier=%s", pod2.Spec.Containers[0].Image, pod2.Annotations[annRestoreTier])
	}
	if len(seenNodes) != 2 || seenNodes[0] != "worker1" || seenNodes[1] != "" {
		t.Fatalf("unexpected BeginRestore node query sequence: %v", seenNodes)
	}
	u, _ := dyn.Resource(types.GVR).Namespace("default").Get(ctx, "llama-server", metav1.GetOptions{})
	st, _ := unstructuredToWorkload(u)
	if st.Status.LastRestoredTier != "tier2-remote" || st.Status.LastRestoredWatermark != 6 {
		t.Fatalf("unexpected status after Tier-2 fallback: %+v", st.Status)
	}
}
