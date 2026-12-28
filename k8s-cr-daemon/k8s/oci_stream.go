package k8s

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/r-hmuller/k8s-cr-daemon/config"
	"github.com/rs/zerolog/log"
)

const (
	ociManifestMediaType = "application/vnd.oci.image.manifest.v1+json"
	ociConfigMediaType   = "application/vnd.oci.image.config.v1+json"
	ociLayerTarMediaType = "application/vnd.oci.image.layer.v1.tar"
)

type ociDescriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

type ociManifest struct {
	SchemaVersion int               `json:"schemaVersion"`
	MediaType     string            `json:"mediaType"`
	Config        ociDescriptor     `json:"config"`
	Layers        []ociDescriptor   `json:"layers"`
	Annotations   map[string]string `json:"annotations,omitempty"`
}

type ociImageConfig struct {
	Created      string `json:"created"`
	Architecture string `json:"architecture"`
	OS           string `json:"os"`
	Config       struct {
		Labels map[string]string `json:"Labels,omitempty"`
	} `json:"config"`
	RootFS struct {
		Type    string   `json:"type"`
		DiffIDs []string `json:"diff_ids"`
	} `json:"rootfs"`
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func parseRegistryRef(registryImage string, tlsVerify bool) (scheme, host, repo, tag string, err error) {
	ref := strings.TrimSpace(registryImage)
	if strings.HasPrefix(ref, "http://") {
		scheme = "http"
		ref = strings.TrimPrefix(ref, "http://")
	} else if strings.HasPrefix(ref, "https://") {
		scheme = "https"
		ref = strings.TrimPrefix(ref, "https://")
	} else if tlsVerify {
		scheme = "https"
	} else {
		scheme = "http"
	}

	slashIdx := strings.Index(ref, "/")
	if slashIdx <= 0 || slashIdx == len(ref)-1 {
		return "", "", "", "", fmt.Errorf("invalid registry image reference: %q", registryImage)
	}
	host = ref[:slashIdx]
	rest := ref[slashIdx+1:]

	colonIdx := strings.LastIndex(rest, ":")
	if colonIdx > 0 {
		repo = rest[:colonIdx]
		tag = rest[colonIdx+1:]
	} else {
		repo = rest
		tag = "latest"
	}
	return scheme, host, repo, tag, nil
}

func resolveManifestDigest(headerDigest string, manifestBytes []byte) string {
	if d := strings.TrimSpace(headerDigest); d != "" {
		return d
	}
	sum := sha256.Sum256(manifestBytes)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func resolveUploadURL(baseScheme, baseHost, location string) (string, error) {
	u, err := url.Parse(location)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" {
		u.Scheme = baseScheme
	}
	if u.Host == "" {
		u.Host = baseHost
	}
	return u.String(), nil
}

// streamPatchedCheckpointTar reads checkpointPath sequentially once, patches
// config.dump in memory, and writes the uncompressed OCI tar layer into dst.
func streamPatchedCheckpointTar(checkpointPath, imageName, imageID string, dst io.Writer) error {
	origFile, err := os.Open(checkpointPath)
	if err != nil {
		return fmt.Errorf("failed to open checkpoint tar: %w", err)
	}
	defer origFile.Close()

	tr := tar.NewReader(origFile)
	tw := tar.NewWriter(dst)
	modified := false
	buf := make([]byte, 4*1024*1024) // 4 MiB streaming copy buffer

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to read checkpoint tar entry: %w", err)
		}

		name := strings.TrimPrefix(hdr.Name, "./")
		if name == "config.dump" {
			data, err := io.ReadAll(tr)
			if err != nil {
				return fmt.Errorf("failed to read config.dump: %w", err)
			}
			modifiedData, err := patchConfigDumpBytes(data, imageName, imageID)
			if err != nil {
				return err
			}
			hdrCopy := *hdr
			hdrCopy.Size = int64(len(modifiedData))
			if err := tw.WriteHeader(&hdrCopy); err != nil {
				return fmt.Errorf("failed to write config.dump header: %w", err)
			}
			if _, err := tw.Write(modifiedData); err != nil {
				return fmt.Errorf("failed to write config.dump body: %w", err)
			}
			modified = true
		} else {
			hdrCopy := *hdr
			if err := tw.WriteHeader(&hdrCopy); err != nil {
				return fmt.Errorf("failed to write tar header %s: %w", hdr.Name, err)
			}
			if _, err := io.CopyBuffer(tw, tr, buf); err != nil {
				return fmt.Errorf("failed to stream tar entry %s: %w", hdr.Name, err)
			}
		}
	}

	if err := tw.Close(); err != nil {
		return fmt.Errorf("failed to finalize checkpoint tar stream: %w", err)
	}
	if !modified {
		return fmt.Errorf("config.dump not found in checkpoint tar")
	}
	return nil
}

func uploadBlobStream(ctx context.Context, client *http.Client, scheme, host, repo string, writeFn func(dst io.Writer) error) (string, int64, error) {
	initURL := fmt.Sprintf("%s://%s/v2/%s/blobs/uploads/", scheme, host, repo)
	initReq, err := http.NewRequestWithContext(ctx, http.MethodPost, initURL, nil)
	if err != nil {
		return "", 0, err
	}
	initResp, err := client.Do(initReq)
	if err != nil {
		return "", 0, fmt.Errorf("registry upload init failed: %w", err)
	}
	initBody, _ := io.ReadAll(initResp.Body)
	initResp.Body.Close()
	if initResp.StatusCode != http.StatusAccepted {
		return "", 0, fmt.Errorf("registry upload init returned %d: %s", initResp.StatusCode, string(initBody))
	}

	patchURL, err := resolveUploadURL(scheme, host, initResp.Header.Get("Location"))
	if err != nil {
		return "", 0, fmt.Errorf("invalid upload location: %w", err)
	}

	pr, pw := io.Pipe()
	hasher := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(pw, hasher)}

	streamErrCh := make(chan error, 1)
	go func() {
		err := writeFn(cw)
		_ = pw.CloseWithError(err)
		streamErrCh <- err
	}()

	patchReq, err := http.NewRequestWithContext(ctx, http.MethodPatch, patchURL, pr)
	if err != nil {
		_ = pr.Close()
		return "", 0, err
	}
	patchReq.Header.Set("Content-Type", "application/octet-stream")

	patchResp, err := client.Do(patchReq)
	streamErr := <-streamErrCh
	if err != nil {
		return "", 0, fmt.Errorf("registry blob stream PATCH failed: %w", err)
	}
	patchBody, _ := io.ReadAll(patchResp.Body)
	patchResp.Body.Close()
	if streamErr != nil {
		return "", 0, streamErr
	}
	if patchResp.StatusCode != http.StatusAccepted && patchResp.StatusCode != http.StatusNoContent && patchResp.StatusCode != http.StatusCreated {
		return "", 0, fmt.Errorf("registry blob stream PATCH returned %d: %s", patchResp.StatusCode, string(patchBody))
	}

	digest := "sha256:" + hex.EncodeToString(hasher.Sum(nil))
	putBase, err := resolveUploadURL(scheme, host, patchResp.Header.Get("Location"))
	if err != nil {
		return "", 0, fmt.Errorf("invalid commit location: %w", err)
	}
	sep := "?"
	if strings.Contains(putBase, "?") {
		sep = "&"
	}
	putURL := fmt.Sprintf("%s%sdigest=%s", putBase, sep, url.QueryEscape(digest))

	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, nil)
	if err != nil {
		return "", 0, err
	}
	putReq.Header.Set("Content-Type", "application/octet-stream")
	putResp, err := client.Do(putReq)
	if err != nil {
		return "", 0, fmt.Errorf("registry blob commit PUT failed: %w", err)
	}
	putBody, _ := io.ReadAll(putResp.Body)
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated {
		return "", 0, fmt.Errorf("registry blob commit PUT returned %d: %s", putResp.StatusCode, string(putBody))
	}

	return digest, cw.n, nil
}

// publishCheckpointStreamingOCI streams the CRIU checkpoint tar directly to the
// OCI registry without buildah, overlayfs extraction, or temporary disk copies.
func publishCheckpointStreamingOCI(ctx context.Context, snapshotPath string, data KubeletSnapshot) (string, error) {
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
		return "", err
	}

	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: !tlsVerify},
			WriteBufferSize: 1024 * 1024,
			ReadBufferSize:  1024 * 1024,
		},
	}

	log.Info().
		Str("service", data.ServiceName).
		Str("snapshot_file", snapshotPath).
		Str("registry_image", registryImage).
		Msg("Streaming OCI checkpoint layer directly to registry (zero-buildah)")

	// 1. Stream patched uncompressed .tar directly to Registry (1 sequential disk read, 0 extra disk writes)
	layerDigest, layerSize, err := uploadBlobStream(ctx, client, scheme, host, repo, func(dst io.Writer) error {
		return streamPatchedCheckpointTar(snapshotPath, data.ContainerImage, data.ContainerImageID, dst)
	})
	if err != nil {
		return "", fmt.Errorf("failed to stream checkpoint layer: %w", err)
	}

	// 2. Upload tiny OCI config blob
	imgCfg := ociImageConfig{
		Created:      time.Now().UTC().Format(time.RFC3339Nano),
		Architecture: runtime.GOARCH,
		OS:           "linux",
	}
	imgCfg.RootFS.Type = "layers"
	imgCfg.RootFS.DiffIDs = []string{layerDigest}
	cfgBytes, err := json.Marshal(imgCfg)
	if err != nil {
		return "", fmt.Errorf("failed to marshal OCI image config: %w", err)
	}

	cfgDigest, cfgSize, err := uploadBlobStream(ctx, client, scheme, host, repo, func(dst io.Writer) error {
		_, werr := dst.Write(cfgBytes)
		return werr
	})
	if err != nil {
		return "", fmt.Errorf("failed to upload OCI image config: %w", err)
	}

	// 3. Upload OCI image manifest with CRI-O checkpoint annotations
	manifest := ociManifest{
		SchemaVersion: 2,
		MediaType:     ociManifestMediaType,
		Config: ociDescriptor{
			MediaType: ociConfigMediaType,
			Digest:    cfgDigest,
			Size:      cfgSize,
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
		return "", fmt.Errorf("failed to marshal OCI manifest: %w", err)
	}

	manifestURL := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, host, repo, tag)
	mReq, err := http.NewRequestWithContext(ctx, http.MethodPut, manifestURL, bytes.NewReader(manifestBytes))
	if err != nil {
		return "", err
	}
	mReq.Header.Set("Content-Type", ociManifestMediaType)

	mResp, err := client.Do(mReq)
	if err != nil {
		return "", fmt.Errorf("failed to push OCI manifest: %w", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusCreated && mResp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("registry manifest PUT returned %d: %s", mResp.StatusCode, string(mBody))
	}

	manifestDigest := resolveManifestDigest(mResp.Header.Get("Docker-Content-Digest"), manifestBytes)

	log.Info().
		Str("service", data.ServiceName).
		Str("registry_image", registryImage).
		Str("image_digest", manifestDigest).
		Int64("layer_size_bytes", layerSize).
		Msg("Streamed OCI checkpoint image directly to registry successfully")

	return manifestDigest, nil
}
