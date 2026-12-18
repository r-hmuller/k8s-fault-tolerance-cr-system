package k8s

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestPublishCheckpointStreamingOCIEndToEnd(t *testing.T) {
	payload := []byte("faiss-hnsw-memory-pages-0123456789abcdef")
	tarPath := createTestTar(t, map[string][]byte{
		"./config.dump":          []byte(`{"id":"ctr-1","name":"faiss"}`),
		"checkpoint/pages-1.img": payload,
	})

	var (
		mu             sync.Mutex
		uploads        = make(map[string]*bytes.Buffer)
		blobs          = make(map[string][]byte)
		storedManifest []byte
		manifestCT     string
		uploadSeq      int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/blobs/uploads/"):
			uploadSeq++
			id := "u-" + string(rune('0'+uploadSeq))
			uploads[id] = &bytes.Buffer{}
			w.Header().Set("Location", "/v2/faiss-svc/blobs/uploads/"+id)
			w.WriteHeader(http.StatusAccepted)

		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/blobs/uploads/"):
			id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = io.Copy(uploads[id], r.Body)
			w.Header().Set("Location", r.URL.Path)
			w.WriteHeader(http.StatusAccepted)

		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/blobs/uploads/"):
			id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			digest := r.URL.Query().Get("digest")
			data := uploads[id].Bytes()
			sum := sha256.Sum256(data)
			got := "sha256:" + hex.EncodeToString(sum[:])
			if digest != got {
				http.Error(w, "digest mismatch", http.StatusBadRequest)
				return
			}
			blobs[digest] = append([]byte(nil), data...)
			w.WriteHeader(http.StatusCreated)

		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/"):
			manifestCT = r.Header.Get("Content-Type")
			storedManifest, _ = io.ReadAll(r.Body)
			sum := sha256.Sum256(storedManifest)
			w.Header().Set("Docker-Content-Digest", "sha256:"+hex.EncodeToString(sum[:]))
			w.WriteHeader(http.StatusCreated)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")
	t.Setenv("CR_DAEMON_PRIVATE_REGISTRY_URL", host)
	t.Setenv("CR_DAEMON_REGISTRY_TLS_VERIFY", "false")
	t.Setenv("CR_DAEMON_REGISTRY_TAG", "latest")

	digest, err := publishCheckpointStreamingOCI(context.Background(), tarPath, KubeletSnapshot{
		Namespace:        "default",
		PodName:          "faiss-pod",
		ContainerName:    "faiss",
		ServiceName:      "faiss-svc",
		ContainerImage:   host + "/faiss-msmarco:v1",
		ContainerImageID: "sha256:base123",
	})
	if err != nil {
		t.Fatalf("publishCheckpointStreamingOCI failed: %v", err)
	}
	if !strings.HasPrefix(digest, "sha256:") {
		t.Fatalf("unexpected digest: %s", digest)
	}
	if manifestCT != ociManifestMediaType {
		t.Fatalf("manifest Content-Type=%q, want %q", manifestCT, ociManifestMediaType)
	}

	var m ociManifest
	if err := json.Unmarshal(storedManifest, &m); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if m.Annotations["io.kubernetes.cri-o.annotations.checkpoint.name"] != "faiss" {
		t.Fatalf("missing checkpoint.name annotation: %+v", m.Annotations)
	}
	if m.Annotations["io.kubernetes.cri-o.annotations.checkpoint.image.name"] != host+"/faiss-msmarco:v1" {
		t.Fatalf("missing checkpoint.image.name annotation: %+v", m.Annotations)
	}
	if len(m.Layers) != 1 || m.Layers[0].MediaType != ociLayerTarMediaType {
		t.Fatalf("unexpected layers: %+v", m.Layers)
	}

	// Verify the streamed layer tar has patched config.dump and untouched pages-1.img
	layerBytes := blobs[m.Layers[0].Digest]
	tr := tar.NewReader(bytes.NewReader(layerBytes))
	foundCfg := false
	foundPages := false
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read streamed layer tar: %v", err)
		}
		data, _ := io.ReadAll(tr)
		if strings.TrimPrefix(hdr.Name, "./") == "config.dump" {
			var cfg map[string]any
			if err := json.Unmarshal(data, &cfg); err != nil {
				t.Fatalf("unmarshal streamed config.dump: %v", err)
			}
			if cfg["rootfsImage"] != host+"/faiss-msmarco:v1" || cfg["rootfsImageRef"] != "sha256:base123" {
				t.Fatalf("unexpected streamed config.dump: %+v", cfg)
			}
			foundCfg = true
		}
		if hdr.Name == "checkpoint/pages-1.img" {
			if !bytes.Equal(data, payload) {
				t.Fatalf("pages-1.img corrupted in stream")
			}
			foundPages = true
		}
	}
	if !foundCfg || !foundPages {
		t.Fatalf("missing entries in streamed tar: foundCfg=%v foundPages=%v", foundCfg, foundPages)
	}
}
