package k8s

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/r-hmuller/k8s-cr-daemon/entity"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func createTestTar(t *testing.T, entries map[string][]byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "checkpoint.tar")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}
	tw := tar.NewWriter(f)
	for name, content := range entries {
		hdr := &tar.Header{
			Name: name,
			Mode: 0600,
			Size: int64(len(content)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write header %s: %v", name, err)
		}
		if _, err := tw.Write(content); err != nil {
			t.Fatalf("write body %s: %v", name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close tar file: %v", err)
	}
	return path
}

func readTestTar(t *testing.T, path string) map[string][]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open tar: %v", err)
	}
	defer f.Close()

	out := make(map[string][]byte)
	tr := tar.NewReader(f)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read entry %s: %v", hdr.Name, err)
		}
		out[hdr.Name] = data
	}
	return out
}

func TestInjectImageNameIntoCheckpointUpdatesConfigAndPreservesEntries(t *testing.T) {
	payload := []byte("binary-memory-pages-0123456789")
	tarPath := createTestTar(t, map[string][]byte{
		"./config.dump":          []byte(`{"id":"ctr-1","name":"app"}`),
		"checkpoint/pages-1.img": payload,
	})

	if err := injectImageNameIntoCheckpoint(tarPath, "registry/app:v2", "sha256:abc999"); err != nil {
		t.Fatalf("injectImageNameIntoCheckpoint failed: %v", err)
	}

	entries := readTestTar(t, tarPath)
	if !bytes.Equal(entries["checkpoint/pages-1.img"], payload) {
		t.Fatalf("non-config tar entry was altered")
	}

	var cfg map[string]any
	if err := json.Unmarshal(entries["./config.dump"], &cfg); err != nil {
		t.Fatalf("unmarshal modified config.dump: %v", err)
	}
	if cfg["rootfsImage"] != "registry/app:v2" || cfg["rootfsImageName"] != "registry/app:v2" {
		t.Fatalf("unexpected rootfsImage fields: %+v", cfg)
	}
	if cfg["rootfsImageRef"] != "sha256:abc999" {
		t.Fatalf("rootfsImageRef=%v, want sha256:abc999", cfg["rootfsImageRef"])
	}
	if cfg["id"] != "ctr-1" {
		t.Fatalf("existing config.dump field id was lost: %+v", cfg)
	}
	imgObj, ok := cfg["image"].(map[string]any)
	if !ok || imgObj["image"] != "registry/app:v2" {
		t.Fatalf("unexpected image field: %+v", cfg["image"])
	}

	// Garante que não sobrou arquivo temporário no diretório.
	dirEntries, err := os.ReadDir(filepath.Dir(tarPath))
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(dirEntries) != 1 {
		t.Fatalf("expected only original tar in dir, found %d entries", len(dirEntries))
	}
}

func TestInjectImageNameIntoCheckpointMissingConfigDumpFailsCleanly(t *testing.T) {
	origBytes := []byte("untouched")
	tarPath := createTestTar(t, map[string][]byte{
		"checkpoint/pages-1.img": origBytes,
	})

	err := injectImageNameIntoCheckpoint(tarPath, "registry/app:v2", "sha256:abc")
	if err == nil {
		t.Fatal("expected error when config.dump is missing")
	}

	entries := readTestTar(t, tarPath)
	if !bytes.Equal(entries["checkpoint/pages-1.img"], origBytes) {
		t.Fatal("original tar was corrupted after failed injection")
	}
	dirEntries, _ := os.ReadDir(filepath.Dir(tarPath))
	if len(dirEntries) != 1 {
		t.Fatalf("temp file leaked on error: found %d files", len(dirEntries))
	}
}

func TestInjectImageNameIntoCheckpointInvalidJSONFails(t *testing.T) {
	tarPath := createTestTar(t, map[string][]byte{
		"config.dump": []byte("{invalid-json"),
	})

	if err := injectImageNameIntoCheckpoint(tarPath, "registry/app:v2", "sha256:abc"); err == nil {
		t.Fatal("expected error for malformed config.dump JSON")
	}
	dirEntries, _ := os.ReadDir(filepath.Dir(tarPath))
	if len(dirEntries) != 1 {
		t.Fatalf("temp file leaked on invalid JSON: found %d files", len(dirEntries))
	}
}

func TestResolveImageStorageIDPrefersTaggedOverUntagged(t *testing.T) {
	orig := runCrictlInspect
	t.Cleanup(func() { runCrictlInspect = orig })

	var seenRefs []string
	runCrictlInspect = func(ref string) ([]byte, error) {
		seenRefs = append(seenRefs, ref)
		switch ref {
		case "sha256:untagged":
			return []byte(`{"status":{"id":"id-untagged","repoTags":[]}}`), nil
		case "repo/app:v1":
			return []byte(`{"status":{"id":"id-tagged","repoTags":["repo/app:v1"]}}`), nil
		default:
			return nil, errors.New("not found")
		}
	}

	got := resolveImageStorageID("docker-pullable://sha256:untagged", "repo/app:v1")
	if got != "id-tagged" {
		t.Fatalf("resolveImageStorageID=%q, want id-tagged", got)
	}
	if len(seenRefs) != 2 || seenRefs[0] != "sha256:untagged" {
		t.Fatalf("expected docker-pullable:// prefix to be stripped, seen=%v", seenRefs)
	}
}

func TestResolveImageStorageIDFallsBackToUntagged(t *testing.T) {
	orig := runCrictlInspect
	t.Cleanup(func() { runCrictlInspect = orig })

	runCrictlInspect = func(ref string) ([]byte, error) {
		switch ref {
		case "bad-json":
			return []byte(`not json`), nil
		case "first-untagged":
			return []byte(`{"status":{"id":"id-first","repoTags":[]}}`), nil
		case "second-untagged":
			return []byte(`{"status":{"id":"id-second","repoTags":[]}}`), nil
		default:
			return nil, errors.New("missing")
		}
	}

	got := resolveImageStorageID("", "missing", "bad-json", "first-untagged", "second-untagged")
	if got != "id-first" {
		t.Fatalf("resolveImageStorageID=%q, want id-first", got)
	}
}

func TestGetPodByNameExtractsMetadataAndTagsPerServiceBaseImage(t *testing.T) {
	origList := listNamespacePods
	origTag := tagBaseImage
	origCrictl := runCrictlInspect
	t.Cleanup(func() {
		listNamespacePods = origList
		tagBaseImage = origTag
		runCrictlInspect = origCrictl
	})
	t.Setenv("CR_DAEMON_BASE_RESTORE_TAG", "")

	var seenSelector string
	listNamespacePods = func(_ context.Context, ns, selector string) ([]v1.Pod, error) {
		seenSelector = selector
		return []v1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "other-pod", Namespace: ns},
				Spec:       v1.PodSpec{Containers: []v1.Container{{Name: "other", Image: "busybox"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "redis-svc-7d9c", Namespace: ns},
				Spec:       v1.PodSpec{Containers: []v1.Container{{Name: "redis", Image: "reg/redis:spec"}}},
				Status: v1.PodStatus{
					Phase: v1.PodRunning,
					ContainerStatuses: []v1.ContainerStatus{
						{
							Name:    "redis",
							Image:   "reg/redis:running",
							ImageID: "docker-pullable://reg/redis@sha256:112233",
						},
					},
				},
			},
		}, nil
	}
	runCrictlInspect = func(ref string) ([]byte, error) {
		if ref == "sha256:112233" {
			return []byte(`{"status":{"id":"local-storage-id","repoTags":["reg/redis:running"]}}`), nil
		}
		return nil, errors.New("not found")
	}

	var taggedID, taggedRef string
	tagBaseImage = func(imageID, targetTag string) ([]byte, error) {
		taggedID = imageID
		taggedRef = targetTag
		return nil, nil
	}

	got, err := GetPodByName(context.Background(), entity.SnapshotRequest{
		Namespace:     "default",
		ServiceName:   "redis-svc",
		RegistryName:  "10.0.0.1:5000",
		LabelSelector: "app=redis-svc",
	})
	if err != nil {
		t.Fatalf("GetPodByName error: %v", err)
	}
	if seenSelector != "app=redis-svc" {
		t.Fatalf("label selector=%q, want app=redis-svc", seenSelector)
	}
	if got.PodName != "redis-svc-7d9c" || got.ContainerName != "redis" || got.RegistryName != "10.0.0.1:5000" {
		t.Fatalf("unexpected pod/container metadata: %+v", got)
	}
	if got.ContainerImage != "reg/redis:running" {
		t.Fatalf("ContainerImage=%q, want reg/redis:running", got.ContainerImage)
	}
	if got.ContainerImageID != "local-storage-id" {
		t.Fatalf("ContainerImageID=%q, want local-storage-id", got.ContainerImageID)
	}
	if taggedID != "local-storage-id" || taggedRef != "localhost/redis-svc-base:restore" {
		t.Fatalf("unexpected base image tag call: (%q, %q)", taggedID, taggedRef)
	}
}

func TestGetPodByNameSelectsNamedContainerAndPrefersRunningPod(t *testing.T) {
	origList := listNamespacePods
	origTag := tagBaseImage
	origCrictl := runCrictlInspect
	t.Cleanup(func() {
		listNamespacePods = origList
		tagBaseImage = origTag
		runCrictlInspect = origCrictl
	})
	t.Setenv("CR_DAEMON_BASE_RESTORE_TAG", "localhost/custom-restore:v1")

	now := metav1.NewTime(time.Now())
	listNamespacePods = func(_ context.Context, ns, _ string) ([]v1.Pod, error) {
		return []v1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "whisper-old",
					Namespace:         ns,
					DeletionTimestamp: &now,
				},
				Spec:   v1.PodSpec{Containers: []v1.Container{{Name: "whisper", Image: "reg/whisper:old"}}},
				Status: v1.PodStatus{Phase: v1.PodRunning},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "whisper-new", Namespace: ns},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{Name: "envoy-sidecar", Image: "envoy:v1"},
						{Name: "whisper", Image: "reg/whisper:v2"},
					},
				},
				Status: v1.PodStatus{
					Phase: v1.PodRunning,
					ContainerStatuses: []v1.ContainerStatus{
						{Name: "envoy-sidecar", Image: "envoy:v1", ImageID: "sha256:sidecar"},
						{Name: "whisper", Image: "reg/whisper:v2", ImageID: "sha256:whisperid"},
					},
				},
			},
		}, nil
	}
	runCrictlInspect = func(ref string) ([]byte, error) { return nil, errors.New("skip") }
	var taggedRef string
	tagBaseImage = func(_, targetTag string) ([]byte, error) {
		taggedRef = targetTag
		return nil, nil
	}

	got, err := GetPodByName(context.Background(), entity.SnapshotRequest{
		Namespace:     "ai",
		ServiceName:   "whisper",
		ContainerName: "whisper",
	})
	if err != nil {
		t.Fatalf("GetPodByName error: %v", err)
	}
	if got.PodName != "whisper-new" {
		t.Fatalf("expected non-terminating running pod whisper-new, got %q", got.PodName)
	}
	if got.ContainerName != "whisper" || got.ContainerImage != "reg/whisper:v2" {
		t.Fatalf("expected named container whisper, got %+v", got)
	}
	if taggedRef != "localhost/custom-restore:v1" {
		t.Fatalf("expected custom base restore tag override, got %q", taggedRef)
	}

	if _, err := GetPodByName(context.Background(), entity.SnapshotRequest{
		Namespace:     "ai",
		ServiceName:   "whisper",
		ContainerName: "does-not-exist",
	}); err == nil {
		t.Fatal("expected error when requested container name does not exist in pod")
	}
}

func TestResolveRegistryImage(t *testing.T) {
	if got := resolveRegistryImage("10.10.1.3:5000/", "", "redis", ""); got != "10.10.1.3:5000/redis:latest" {
		t.Fatalf("got %q, want 10.10.1.3:5000/redis:latest", got)
	}
	if got := resolveRegistryImage("10.10.1.3:5000/", "/team-a/", "whisper", "ckpt-1"); got != "10.10.1.3:5000/team-a/whisper:ckpt-1" {
		t.Fatalf("got %q, want 10.10.1.3:5000/team-a/whisper:ckpt-1", got)
	}
}

func TestGetClientsetReusesCachedInstance(t *testing.T) {
	origBuild := buildClientsetFn
	resetCachedClientset()
	t.Cleanup(func() {
		buildClientsetFn = origBuild
		resetCachedClientset()
	})

	builds := 0
	buildClientsetFn = func() (kubernetes.Interface, *rest.Config, error) {
		builds++
		return &kubernetes.Clientset{}, &rest.Config{}, nil
	}

	cs1, _, err := getClientset()
	if err != nil {
		t.Fatalf("first getClientset error: %v", err)
	}
	cs2, _, err := getClientset()
	if err != nil {
		t.Fatalf("second getClientset error: %v", err)
	}
	if builds != 1 {
		t.Fatalf("expected clientset to be built once and reused, got %d builds", builds)
	}
	if cs1 != cs2 {
		t.Fatal("expected identical cached clientset instance")
	}
}

func TestGetPodByNameNotFound(t *testing.T) {
	origList := listNamespacePods
	t.Cleanup(func() { listNamespacePods = origList })

	listNamespacePods = func(_ context.Context, _, _ string) ([]v1.Pod, error) {
		return []v1.Pod{}, nil
	}

	_, err := GetPodByName(context.Background(), entity.SnapshotRequest{
		Namespace:   "default",
		ServiceName: "missing-svc",
	})
	if err == nil {
		t.Fatal("expected error when target pod is not found")
	}
}
