package k8s

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/r-hmuller/k8s-cr-daemon/config"
	"github.com/rs/zerolog/log"
)

type ociIndex struct {
	SchemaVersion int             `json:"schemaVersion"`
	Manifests     []ociDescriptor `json:"manifests"`
}

type tier1CommitPayload struct {
	Generation       uint64 `json:"generation"`
	Watermark        uint64 `json:"watermark"`
	LocalImage       string `json:"local_image"`
	LocalNode        string `json:"local_node"`
	CommitDurationMs int64  `json:"commit_duration_ms"`
}

var (
	tier1PrevMu    sync.Mutex
	tier1PrevImage = make(map[string]string)

	runSkopeoImport = func(ctx context.Context, layoutDir, localTag string) ([]byte, error) {
		return exec.CommandContext(ctx, "ionice", "-c", "3", "nice", "-n", "19", "skopeo", "copy", "oci:"+layoutDir, "containers-storage:"+localTag).CombinedOutput()
	}
	removeLocalImage = func(imageRef string) {
		_ = exec.Command("crictl", "rmi", imageRef).Run()
	}
)

func sanitizeLocalSegment(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	res := strings.Trim(b.String(), "-")
	if res == "" {
		return "workload"
	}
	return res
}

// notifyTier1LocalCommit posts the newly committed Tier-1 local NVMe OCI tag to
// interceptor-grpc's /_internal/commit_local endpoint. Returns true if accepted.
func notifyTier1LocalCommit(ctx context.Context, payload tier1CommitPayload) (bool, error) {
	baseURL := config.GetInterceptorHTTPURL()
	if baseURL == "" {
		return false, fmt.Errorf("CR_DAEMON_INTERCEPTOR_HTTP_URL is not configured")
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	url := baseURL + "/_internal/commit_local"
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
		if err != nil {
			return false, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
			continue
		}
		respBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			var parsed struct {
				Committed bool `json:"committed"`
			}
			_ = json.Unmarshal(respBody, &parsed)
			return parsed.Committed, nil
		}
		lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
	}
	return false, lastErr
}

// publishTwoLevelRuncOCI flattens the incremental runc chain once into an NVMe
// OCI layout directory, then concurrently:
//   - Tier-1: imports the layout into local containers-storage via skopeo and
//     notifies interceptor-grpc (enabling zero-pull same-node restore);
//   - Tier-2: streams the exact same layer + manifest to the remote OCI registry
//     for cross-node durability.
func publishTwoLevelRuncOCI(ctx context.Context, leafDir string, data KubeletSnapshot) (string, int64, error) {
	tStart := time.Now()
	svcSeg := sanitizeLocalSegment(data.ServiceName)
	stageDir := filepath.Join(
		config.GetRuncCheckpointBaseDir(),
		"tier1-stage",
		fmt.Sprintf("%s-gen%d-%d", svcSeg, data.SnapshotGeneration, time.Now().UnixNano()),
	)
	blobsDir := filepath.Join(stageDir, "blobs", "sha256")
	if err := os.MkdirAll(blobsDir, 0o755); err != nil {
		return "", 0, fmt.Errorf("create tier1 stage dir: %w", err)
	}
	defer os.RemoveAll(stageDir)

	// Step 1: Single-pass flatten into local NVMe OCI layer blob while hashing.
	tmpLayerPath := filepath.Join(blobsDir, "layer.tmp")
	layerFile, err := os.Create(tmpLayerPath)
	if err != nil {
		return "", 0, fmt.Errorf("create staged layer file: %w", err)
	}
	hasher := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(layerFile, hasher)}
	flattenErr := streamFlattenedCRIOCheckpointTar(leafDir, data, cw)
	closeErr := layerFile.Close()
	if flattenErr != nil {
		return "", 0, fmt.Errorf("flatten checkpoint layer for two-level publish: %w", flattenErr)
	}
	if closeErr != nil {
		return "", 0, fmt.Errorf("close staged layer file: %w", closeErr)
	}

	layerHex := hex.EncodeToString(hasher.Sum(nil))
	layerDigest := "sha256:" + layerHex
	layerSize := cw.n
	layerBlobPath := filepath.Join(blobsDir, layerHex)
	if err := os.Rename(tmpLayerPath, layerBlobPath); err != nil {
		return "", layerSize, fmt.Errorf("rename staged layer blob: %w", err)
	}

	imgCfg := ociImageConfig{
		Created:      time.Now().UTC().Format(time.RFC3339Nano),
		Architecture: runtime.GOARCH,
		OS:           "linux",
	}
	imgCfg.RootFS.Type = "layers"
	imgCfg.RootFS.DiffIDs = []string{layerDigest}
	cfgBytes, err := json.Marshal(imgCfg)
	if err != nil {
		return "", layerSize, fmt.Errorf("marshal OCI config: %w", err)
	}
	cfgSum := sha256.Sum256(cfgBytes)
	cfgHex := hex.EncodeToString(cfgSum[:])
	cfgDigest := "sha256:" + cfgHex
	if err := os.WriteFile(filepath.Join(blobsDir, cfgHex), cfgBytes, 0o644); err != nil {
		return "", layerSize, fmt.Errorf("write OCI config blob: %w", err)
	}

	manifest := ociManifest{
		SchemaVersion: 2,
		MediaType:     ociManifestMediaType,
		Config: ociDescriptor{
			MediaType: ociConfigMediaType,
			Digest:    cfgDigest,
			Size:      int64(len(cfgBytes)),
		},
		Layers: []ociDescriptor{
			{
				MediaType: ociLayerTarMediaType,
				Digest:    layerDigest,
				Size:      layerSize,
			},
		},
		Annotations: map[string]string{
			"io.kubernetes.cri-o.annotations.checkpoint.name":       data.ContainerName,
			"io.kubernetes.cri-o.annotations.checkpoint.image.name": data.ContainerImage,
		},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return "", layerSize, fmt.Errorf("marshal OCI manifest: %w", err)
	}
	manifestSum := sha256.Sum256(manifestBytes)
	manifestHex := hex.EncodeToString(manifestSum[:])
	manifestDigestLocal := "sha256:" + manifestHex
	if err := os.WriteFile(filepath.Join(blobsDir, manifestHex), manifestBytes, 0o644); err != nil {
		return "", layerSize, fmt.Errorf("write OCI manifest blob: %w", err)
	}

	idxBytes, _ := json.Marshal(ociIndex{
		SchemaVersion: 2,
		Manifests: []ociDescriptor{
			{
				MediaType: ociManifestMediaType,
				Digest:    manifestDigestLocal,
				Size:      int64(len(manifestBytes)),
			},
		},
	})
	if err := os.WriteFile(filepath.Join(stageDir, "index.json"), idxBytes, 0o644); err != nil {
		return "", layerSize, fmt.Errorf("write OCI index.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(stageDir, "oci-layout"), []byte(`{"imageLayoutVersion":"1.0.0"}`), 0o644); err != nil {
		return "", layerSize, fmt.Errorf("write oci-layout: %w", err)
	}

	flattenMs := time.Since(tStart).Milliseconds()
	log.Info().
		Str("service", data.ServiceName).
		Uint64("generation", data.SnapshotGeneration).
		Int64("layer_size_bytes", layerSize).
		Int64("flatten_nvme_ms", flattenMs).
		Msg("Staged flattened OCI layout on NVMe; starting concurrent Tier-1 local commit and Tier-2 remote push")

	// Step 2: Run Tier-1 local import and Tier-2 remote registry upload concurrently.
	var (
		wg          sync.WaitGroup
		tier2Digest string
		tier2Err    error
	)

	// Goroutine 1: Tier-1 local NVMe containers-storage commit.
	wg.Add(1)
	go func() {
		defer wg.Done()
		localTag := fmt.Sprintf("localhost/cr-local-%s:gen-%d", svcSeg, data.SnapshotGeneration)
		removeLocalImage(localTag)
		t1Start := time.Now()
		out, err := runSkopeoImport(ctx, stageDir, localTag)
		if err != nil {
			log.Warn().Err(err).Str("local_tag", localTag).Str("output", string(out)).
				Msg("Tier-1 skopeo local import failed (Tier-2 remote durability unaffected)")
			return
		}
		commitMs := time.Since(tStart).Milliseconds()
		importMs := time.Since(t1Start).Milliseconds()

		nodeName := strings.TrimSpace(data.NodeName)
		if nodeName == "" {
			nodeName = config.GetNodeName()
		}
		if nodeName == "" {
			nodeName, _ = os.Hostname()
		}

		committed, nerr := notifyTier1LocalCommit(ctx, tier1CommitPayload{
			Generation:       data.SnapshotGeneration,
			Watermark:        data.LatestRequest,
			LocalImage:       localTag,
			LocalNode:        nodeName,
			CommitDurationMs: commitMs,
		})
		if nerr != nil {
			log.Warn().Err(nerr).Str("local_tag", localTag).
				Msg("Tier-1 commit_local notification failed")
			return
		}

		log.Info().
			Str("service", data.ServiceName).
			Uint64("generation", data.SnapshotGeneration).
			Uint64("watermark", data.LatestRequest).
			Str("local_tag", localTag).
			Str("local_node", nodeName).
			Bool("committed", committed).
			Int64("skopeo_import_ms", importMs).
			Int64("tier1_total_ms", commitMs).
			Msg("Tier-1 local NVMe commit finished")

		// Bounded NVMe hygiene: if accepted, prune the superseded local image;
		// if fenced (restore already active on previous gen), prune the unused new tag.
		tier1PrevMu.Lock()
		prev := tier1PrevImage[svcSeg]
		if committed {
			tier1PrevImage[svcSeg] = localTag
			tier1PrevMu.Unlock()
			if prev != "" && prev != localTag {
				removeLocalImage(prev)
			}
		} else {
			tier1PrevMu.Unlock()
			removeLocalImage(localTag)
		}
	}()

	// Goroutine 2: Tier-2 remote OCI registry upload (streaming directly from NVMe blob).
	wg.Add(1)
	go func() {
		defer wg.Done()
		registryServer := config.GetRegistryURL()
		if registryServer == "" {
			registryServer = strings.TrimRight(strings.TrimSpace(data.RegistryName), "/")
		}
		registryImage := resolveRegistryImage(
			registryServer,
			config.GetRegistryNamespace(),
			data.ServiceName,
			config.GetRegistryTag(),
		)
		tlsVerify := config.GetRegistryTLSVerify()
		scheme, host, repo, tag, err := parseRegistryRef(registryImage, tlsVerify)
		if err != nil {
			tier2Err = err
			return
		}
		client := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: !tlsVerify},
				WriteBufferSize: 1024 * 1024,
				ReadBufferSize:  1024 * 1024,
			},
		}

		_, _, err = uploadBlobStream(ctx, client, scheme, host, repo, func(dst io.Writer) error {
			f, oerr := os.Open(layerBlobPath)
			if oerr != nil {
				return oerr
			}
			defer f.Close()
			buf := make([]byte, 4*1024*1024)
			_, cerr := io.CopyBuffer(dst, f, buf)
			return cerr
		})
		if err != nil {
			tier2Err = fmt.Errorf("tier-2 remote layer upload: %w", err)
			return
		}

		_, _, err = uploadBlobStream(ctx, client, scheme, host, repo, func(dst io.Writer) error {
			_, werr := dst.Write(cfgBytes)
			return werr
		})
		if err != nil {
			tier2Err = fmt.Errorf("tier-2 remote config upload: %w", err)
			return
		}

		manifestURL := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, host, repo, tag)
		mReq, err := http.NewRequestWithContext(ctx, http.MethodPut, manifestURL, bytes.NewReader(manifestBytes))
		if err != nil {
			tier2Err = err
			return
		}
		mReq.Header.Set("Content-Type", ociManifestMediaType)
		mResp, err := client.Do(mReq)
		if err != nil {
			tier2Err = fmt.Errorf("tier-2 push OCI manifest: %w", err)
			return
		}
		mBody, _ := io.ReadAll(mResp.Body)
		mResp.Body.Close()
		if mResp.StatusCode != http.StatusCreated && mResp.StatusCode != http.StatusOK {
			tier2Err = fmt.Errorf("tier-2 manifest PUT returned %d: %s", mResp.StatusCode, string(mBody))
			return
		}

		tier2Digest = resolveManifestDigest(mResp.Header.Get("Docker-Content-Digest"), manifestBytes)
		log.Info().
			Str("service", data.ServiceName).
			Uint64("generation", data.SnapshotGeneration).
			Str("image_digest", tier2Digest).
			Int64("layer_size_bytes", layerSize).
			Msg("Tier-2 remote OCI registry push finished")
	}()

	wg.Wait()
	return tier2Digest, layerSize, tier2Err
}
