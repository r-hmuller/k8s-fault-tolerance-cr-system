package k8s

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/r-hmuller/k8s-cr-daemon/config"
	"github.com/r-hmuller/k8s-cr-daemon/entity"
	"github.com/rs/zerolog/log"
)

const runcChainPrefix = "runc-chain:"

func shortCID(cid string) string {
	if len(cid) > 12 {
		return cid[:12]
	}
	return cid
}

type containerChainState struct {
	mu          sync.Mutex
	cid         string
	baseDir     string
	lastDir     string
	lastTracked bool
	seq         int
	lastOpTime  time.Time
	lastLogPath string
	publishing  bool
}

func isParentChainError(out string) bool {
	return strings.Contains(out, "parent inventory has no uptime") ||
		strings.Contains(out, "Pid-reuse detection failed") ||
		strings.Contains(out, "Can't open parent")
}

func isTransientInetError(out string) bool {
	return strings.Contains(out, "sk-inet.c") ||
		strings.Contains(out, "In-flight connection") ||
		strings.Contains(out, "Connected TCP socket")
}

var (
	chainStatesMu     sync.Mutex
	chainStates       = make(map[string]*containerChainState)
	forcePreDumpCheck atomic.Bool
)

func getOrCreateChainState(cid string) *containerChainState {
	chainStatesMu.Lock()
	defer chainStatesMu.Unlock()

	if st, ok := chainStates[cid]; ok {
		return st
	}

	// Clean up stale chains for previous containers so NVMe never fills up.
	baseRoot := config.GetRuncCheckpointBaseDir()
	for oldCID, oldSt := range chainStates {
		if oldCID != cid {
			oldSt.mu.Lock()
			_ = os.RemoveAll(oldSt.baseDir)
			oldSt.mu.Unlock()
			delete(chainStates, oldCID)
		}
	}
	if entries, err := os.ReadDir(baseRoot); err == nil {
		keepName := "runc-" + cid
		for _, e := range entries {
			if e.IsDir() && strings.HasPrefix(e.Name(), "runc-") && e.Name() != keepName {
				_ = os.RemoveAll(filepath.Join(baseRoot, e.Name()))
			}
		}
	}

	st := &containerChainState{
		cid:     cid,
		baseDir: filepath.Join(baseRoot, "runc-"+cid),
	}
	chainStates[cid] = st
	return st
}

// IsRuncChainPath reports whether snapshotPath refers to an incremental runc
// checkpoint directory rather than a kubelet .tar file.
func IsRuncChainPath(snapshotPath string) bool {
	return strings.HasPrefix(snapshotPath, runcChainPrefix)
}

func runcDirFromPath(snapshotPath string) string {
	return strings.TrimPrefix(snapshotPath, runcChainPrefix)
}

// RunPreDump performs a non-blocking CRIU pre-dump for the given container,
// chaining off the previous checkpoint/pre-dump if one exists.
func RunPreDump(ctx context.Context, data KubeletSnapshot) error {
	if data.ContainerID == "" {
		return fmt.Errorf("missing ContainerID for pod %s/%s", data.Namespace, data.PodName)
	}
	st := getOrCreateChainState(data.ContainerID)
	if !st.mu.TryLock() {
		log.Debug().Str("cid", data.ContainerID).Msg("Skipping background pre-dump: checkpoint already in progress")
		return nil
	}
	defer st.mu.Unlock()

	if st.publishing {
		log.Debug().Str("cid", data.ContainerID).Msg("Skipping background pre-dump: OCI publish in progress")
		return nil
	}

	// Never chain off an untracked layer (e.g., a root dump created without
	// --pre-dump or --parent-path, whose inventory.img lacks uptime).
	if st.lastDir != "" && !st.lastTracked {
		reclaimed := pruneAllLayersLocked(st)
		log.Info().
			Str("cid", data.ContainerID[:min(12, len(data.ContainerID))]).
			Int64("reclaimed_bytes", reclaimed).
			Msg("Cleared untracked runc dump layer before starting fresh pre-dump chain")
	}

	// If an unrotated chain already exceeds maxChainBytes before another pre-dump
	// (e.g., multiple pre-dumps on a growing workload), reset to a fresh root so
	// NVMe usage stays bounded.
	if st.lastDir != "" {
		totalBytes, _ := measureChainDiskUsage(st.baseDir)
		if totalBytes >= config.GetMaxRuncChainBytes() {
			reclaimed := pruneAllLayersLocked(st)
			log.Info().
				Str("cid", data.ContainerID[:min(12, len(data.ContainerID))]).
				Int64("reclaimed_bytes", reclaimed).
				Msg("Rotated incremental runc chain before pre-dump to bound NVMe footprint")
		}
	}

	if err := os.MkdirAll(st.baseDir, 0700); err != nil {
		return fmt.Errorf("mkdir %s: %w", st.baseDir, err)
	}

	var imgDir string
	var dur time.Duration
	for attempt := 0; attempt < 2; attempt++ {
		st.seq++
		imgDir = filepath.Join(st.baseDir, fmt.Sprintf("pre-%03d", st.seq))
		_ = os.RemoveAll(imgDir)

		hadParent := st.lastDir != ""
		args := []string{
			"--root", config.GetRuncRoot(),
			"--systemd-cgroup",
			"checkpoint",
			"--pre-dump",
			"--image-path", imgDir,
			"--manage-cgroups-mode=soft",
			"--file-locks",
		}
		if hadParent {
			relParent := filepath.Join("..", filepath.Base(st.lastDir))
			args = append(args, "--parent-path", relParent)
		}
		args = append(args, data.ContainerID)

		start := time.Now()
		cmd := exec.CommandContext(ctx, config.GetRuncBinary(), args...)
		out, err := cmd.CombinedOutput()
		dur = time.Since(start)
		if err == nil {
			break
		}
		_ = os.RemoveAll(imgDir)
		outStr := strings.TrimSpace(string(out))
		if attempt == 0 && hadParent && isParentChainError(outStr) {
			reclaimed := pruneAllLayersLocked(st)
			log.Warn().
				Str("pod", data.PodName).
				Str("cid", data.ContainerID[:min(12, len(data.ContainerID))]).
				Int64("reclaimed_bytes", reclaimed).
				Msg("Parent chain incompatible with CRIU pre-dump; pruned chain and retrying standalone root pre-dump")
			continue
		}
		return fmt.Errorf("runc pre-dump failed (%v): %s", err, outStr)
	}

	st.lastDir = imgDir
	st.lastTracked = true
	st.lastOpTime = time.Now()
	log.Info().
		Str("pod", data.PodName).
		Str("cid", shortCID(data.ContainerID)).
		Str("dir", imgDir).
		Int64("predump_wall_ms", dur.Milliseconds()).
		Msg("Background CRIU pre-dump completed")
	return nil
}

// GenerateRuncIncrementalSnapshot executes an incremental CRIU dump via runc
// (--leave-running, chained off any prior pre-dump or dump) and returns a
// "runc-chain:<dir>" path immediately after unfreezing the container.
func GenerateRuncIncrementalSnapshot(ctx context.Context, data KubeletSnapshot) (string, error) {
	if data.ContainerID == "" {
		return "", fmt.Errorf("missing ContainerID for pod %s/%s", data.Namespace, data.PodName)
	}
	st := getOrCreateChainState(data.ContainerID)
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.lastDir != "" && !st.lastTracked {
		reclaimed := pruneAllLayersLocked(st)
		log.Info().
			Str("cid", data.ContainerID[:min(12, len(data.ContainerID))]).
			Int64("reclaimed_bytes", reclaimed).
			Msg("Cleared untracked runc dump layer before checkpoint")
	}

	if err := os.MkdirAll(st.baseDir, 0700); err != nil {
		return "", fmt.Errorf("mkdir %s: %w", st.baseDir, err)
	}

	var imgDir string
	var hadParent bool
	const maxAttempts = 4
	for attempt := 0; attempt < maxAttempts; attempt++ {
		st.seq++
		imgDir = filepath.Join(st.baseDir, fmt.Sprintf("dump-%03d", st.seq))
		_ = os.RemoveAll(imgDir)

		hadParent = st.lastDir != ""
		args := []string{
			"--root", config.GetRuncRoot(),
			"--systemd-cgroup",
			"checkpoint",
			"--image-path", imgDir,
			"--leave-running",
			"--manage-cgroups-mode=soft",
			"--file-locks",
			"--tcp-skip-in-flight",
		}
		if hadParent {
			relParent := filepath.Join("..", filepath.Base(st.lastDir))
			args = append(args, "--parent-path", relParent)
		}
		args = append(args, data.ContainerID)

		log.Info().
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Str("cid", shortCID(data.ContainerID)).
			Str("parent", st.lastDir).
			Str("image_path", imgDir).
			Int("attempt", attempt+1).
			Msg("Initiating incremental runc checkpoint")

		cmd := exec.CommandContext(ctx, config.GetRuncBinary(), args...)
		out, err := cmd.CombinedOutput()
		if err == nil {
			break
		}
		_ = os.RemoveAll(imgDir)
		outStr := strings.TrimSpace(string(out))

		if attempt < maxAttempts-1 && hadParent && isParentChainError(outStr) {
			reclaimed := pruneAllLayersLocked(st)
			log.Warn().
				Str("pod", data.PodName).
				Str("cid", data.ContainerID[:min(12, len(data.ContainerID))]).
				Int64("reclaimed_bytes", reclaimed).
				Msg("Parent chain incompatible with CRIU checkpoint; pruned chain and retrying standalone dump")
			continue
		}
		if attempt < maxAttempts-1 && isTransientInetError(outStr) {
			log.Warn().
				Str("pod", data.PodName).
				Str("cid", data.ContainerID[:min(12, len(data.ContainerID))]).
				Int("attempt", attempt+1).
				Msg("Transient TCP socket collision during CRIU dump; retrying after 250ms")
			select {
			case <-ctx.Done():
				return "", fmt.Errorf("runc incremental checkpoint cancelled during retry: %w", ctx.Err())
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		return "", fmt.Errorf("runc incremental checkpoint failed (%v): %s", err, outStr)
	}

	st.lastDir = imgDir
	st.lastTracked = hadParent
	st.lastOpTime = time.Now()
	log.Info().
		Str("namespace", data.Namespace).
		Str("pod", data.PodName).
		Str("cid", shortCID(data.ContainerID)).
		Str("image_path", imgDir).
		Msg("Incremental runc checkpoint created (container unfrozen)")

	return runcChainPrefix + imgDir, nil
}

// StartPreDumpLoop runs a background goroutine that periodically executes
// CRIU pre-dumps for the configured target pod when CR_DAEMON_CHECKPOINT_MODE=runc-predump
// and CR_DAEMON_PREDUMP_INTERVAL_SEC > 0.
func StartPreDumpLoop(ctx context.Context) {
	if config.GetCheckpointMode() != "runc-predump" {
		return
	}
	intervalSec := config.GetPreDumpIntervalSec()
	if intervalSec <= 0 {
		return
	}
	warmupSec := config.GetPreDumpWarmupSec()
	ns := config.GetPreDumpNamespace()
	svc := config.GetPreDumpService()
	interval := time.Duration(intervalSec) * time.Second
	warmup := time.Duration(warmupSec) * time.Second

	log.Info().
		Str("namespace", ns).
		Str("service", svc).
		Int("interval_sec", intervalSec).
		Int("warmup_sec", warmupSec).
		Msg("Starting background CRIU pre-dump loop")

	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()

		var lastRun time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				forced := forcePreDumpCheck.Load()
				if !forced && !lastRun.IsZero() && time.Since(lastRun) < interval {
					continue
				}
				req := entity.SnapshotRequest{
					Namespace:     ns,
					ServiceName:   svc,
					ContainerName: config.GetDefaultContainerName(),
					LabelSelector: config.GetDefaultLabelSelector(),
				}
				podInfo, err := GetPodByName(ctx, req)
				if err != nil || podInfo.ContainerID == "" {
					continue
				}
				if !podInfo.ContainerStartedAt.IsZero() && time.Since(podInfo.ContainerStartedAt) < warmup {
					continue
				}
				st := getOrCreateChainState(podInfo.ContainerID)
				st.mu.Lock()
				lastOp := st.lastOpTime
				isPub := st.publishing
				st.mu.Unlock()
				if isPub {
					continue
				}
				if !forced && !lastOp.IsZero() && time.Since(lastOp) < interval {
					lastRun = lastOp
					continue
				}
				if err := RunPreDump(ctx, podInfo); err != nil {
					log.Warn().Err(err).Str("pod", podInfo.PodName).Msg("Background pre-dump failed (non-fatal)")
					forcePreDumpCheck.Store(false)
					// Back off at least 60s on failure so we never hammer CRIU every 15s.
					if interval > 60*time.Second {
						lastRun = time.Now().Add(-interval + 60*time.Second)
					} else {
						lastRun = time.Now()
					}
				} else {
					forcePreDumpCheck.Store(false)
					lastRun = time.Now()
				}
			}
		}
	}()
}

// ociSpecSubset extracts the fields we need from runc's config.json (spec.dump).
type ociSpecSubset struct {
	Root struct {
		Path string `json:"path"`
	} `json:"root"`
	Mounts []struct {
		Destination string   `json:"destination"`
		Type        string   `json:"type,omitempty"`
		Source      string   `json:"source,omitempty"`
		Options     []string `json:"options,omitempty"`
	} `json:"mounts"`
	Annotations map[string]string `json:"annotations"`
}

func buildRootfsDiffTar(diffDir string) ([]byte, error) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if info, err := os.Stat(diffDir); err == nil && info.IsDir() {
		err = filepath.Walk(diffDir, func(path string, fi os.FileInfo, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(diffDir, path)
			if err != nil || rel == "." {
				return nil
			}
			linkTarget := ""
			if fi.Mode()&os.ModeSymlink != 0 {
				linkTarget, _ = os.Readlink(path)
			}
			hdr, err := tar.FileInfoHeader(fi, linkTarget)
			if err != nil {
				return err
			}
			hdr.Name = rel
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			if fi.Mode().IsRegular() {
				f, err := os.Open(path)
				if err != nil {
					return err
				}
				_, copyErr := io.Copy(tw, f)
				_ = f.Close()
				if copyErr != nil {
					return copyErr
				}
			}
			return nil
		})
		if err != nil {
			_ = tw.Close()
			return nil, fmt.Errorf("walk rootfs diff %s: %w", diffDir, err)
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeTarBytes(tw *tar.Writer, name string, mode int64, data []byte) error {
	hdr := &tar.Header{
		Name:    name,
		Mode:    mode,
		Size:    int64(len(data)),
		ModTime: time.Now(),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := tw.Write(data)
	return err
}

func writeTarFile(tw *tar.Writer, tarName, diskPath string) error {
	fi, err := os.Stat(diskPath)
	if err != nil {
		return err
	}
	hdr := &tar.Header{
		Name:    tarName,
		Mode:    int64(fi.Mode().Perm()),
		Size:    fi.Size(),
		ModTime: fi.ModTime(),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	f, err := os.Open(diskPath)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(tw, f)
	return err
}

// streamFlattenedCRIOCheckpointTar builds a 100% standard CRI-O OCI checkpoint
// tar stream on-the-fly from an incremental runc checkpoint chain, flattening
// pagemap-*.img + pages-*.img directly into dst with zero extra disk copies.
func streamFlattenedCRIOCheckpointTar(leafDir string, data KubeletSnapshot, dst io.Writer) error {
	bundleConfigPath := filepath.Join("/run/containers/storage/overlay-containers", data.ContainerID, "userdata", "config.json")
	specBytes, err := os.ReadFile(bundleConfigPath)
	if err != nil {
		return fmt.Errorf("read container config.json %s: %w", bundleConfigPath, err)
	}
	var spec ociSpecSubset
	if err := json.Unmarshal(specBytes, &spec); err != nil {
		return fmt.Errorf("parse container config.json: %w", err)
	}

	// Build bind.mounts matching CRI-O's format (bind mounts from OCI spec)
	type crioBindMount struct {
		Destination string   `json:"destination"`
		Type        string   `json:"type,omitempty"`
		Source      string   `json:"source,omitempty"`
		Options     []string `json:"options,omitempty"`
	}
	var bindMounts []crioBindMount
	for _, m := range spec.Mounts {
		if m.Type == "bind" {
			bindMounts = append(bindMounts, crioBindMount{
				Destination: m.Destination,
				Type:        m.Type,
				Source:      m.Source,
				Options:     m.Options,
			})
		}
	}
	bindMountsBytes, err := json.Marshal(bindMounts)
	if err != nil {
		return err
	}

	// Build config.dump matching CRI-O's checkpoint metadata schema
	crioName := spec.Annotations["io.kubernetes.cri-o.Name"]
	if crioName == "" {
		crioName = fmt.Sprintf("k8s_%s_%s_%s_%s_0", data.ContainerName, data.PodName, data.Namespace, data.PodUID)
	}
	createdTime := data.ContainerStartedAt.UTC().Format(time.RFC3339Nano)
	if data.ContainerStartedAt.IsZero() {
		createdTime = time.Now().UTC().Format(time.RFC3339Nano)
	}
	restoreTag := config.GetBaseRestoreTag(data.ServiceName)
	imageName := data.ContainerImage
	if restoreTag != "" {
		imageName = restoreTag
	}
	cfgMap := map[string]interface{}{
		"id":               data.ContainerID,
		"name":             crioName,
		"rootfsImage":      imageName,
		"rootfsImageRef":   data.ContainerImageID,
		"rootfsImageName":  imageName,
		"image":            map[string]interface{}{"image": imageName},
		"runtime":          "runc",
		"createdTime":      createdTime,
		"checkpointedTime": time.Now().Format(time.RFC3339Nano),
		"restoredTime":     "0001-01-01T00:00:00Z",
		"restored":         false,
	}
	configDumpBytes, err := json.MarshalIndent(cfgMap, "", "  ")
	if err != nil {
		return err
	}

	// Build rootfs-diff.tar from container overlay diff/
	diffDir := ""
	if spec.Root.Path != "" {
		diffDir = filepath.Join(filepath.Dir(spec.Root.Path), "diff")
	}
	rootfsDiffBytes, err := buildRootfsDiffTar(diffDir)
	if err != nil {
		return err
	}

	logPath := spec.Annotations["io.kubernetes.cri-o.LogPath"]

	// Discover all files in leafDir; flatten every pagemap-*.img
	dirEntries, err := os.ReadDir(leafDir)
	if err != nil {
		return fmt.Errorf("readdir %s: %w", leafDir, err)
	}
	sort.Slice(dirEntries, func(i, j int) bool {
		return dirEntries[i].Name() < dirEntries[j].Name()
	})

	flattenedByPagemap := make(map[string]*FlattenedPagemap)
	slicesByPagesID := make(map[uint32][]PageSlice)
	sizeByPagesID := make(map[uint32]int64)
	var pagesIDs []uint32

	for _, e := range dirEntries {
		name := e.Name()
		if strings.HasPrefix(name, "pagemap-") && strings.HasSuffix(name, ".img") {
			flat, err := FlattenPagemapChain(leafDir, name)
			if err != nil {
				return err
			}
			flattenedByPagemap[name] = flat
			if _, exists := slicesByPagesID[flat.PagesID]; !exists {
				pagesIDs = append(pagesIDs, flat.PagesID)
			}
			slicesByPagesID[flat.PagesID] = append(slicesByPagesID[flat.PagesID], flat.Slices...)
			sizeByPagesID[flat.PagesID] += flat.TotalBytes
		}
	}
	sort.Slice(pagesIDs, func(i, j int) bool { return pagesIDs[i] < pagesIDs[j] })

	tw := tar.NewWriter(dst)

	// 1. Optional root stats-dump & dump.log (same layout as CRI-O)
	for _, rootDiag := range []string{"stats-dump", "dump.log"} {
		p := filepath.Join(leafDir, rootDiag)
		if _, err := os.Stat(p); err == nil {
			if err := writeTarFile(tw, rootDiag, p); err != nil {
				return err
			}
		}
	}

	// 2. checkpoint/ directory header
	if err := tw.WriteHeader(&tar.Header{
		Name:     "checkpoint/",
		Typeflag: tar.TypeDir,
		Mode:     0700,
		ModTime:  time.Now(),
	}); err != nil {
		return err
	}

	// 3. All non-pages checkpoint files + flattened pagemap-*.img
	for _, e := range dirEntries {
		name := e.Name()
		if name == "parent" || name == "stats-dump" || name == "dump.log" || name == "restore.log" || name == "stats-restore" {
			continue
		}
		if strings.HasPrefix(name, "pages-") && strings.HasSuffix(name, ".img") {
			continue // streamed from flattened slices below
		}
		if flat, ok := flattenedByPagemap[name]; ok {
			if err := writeTarBytes(tw, "checkpoint/"+name, 0644, flat.PagemapBytes); err != nil {
				return err
			}
			continue
		}
		if !e.Type().IsRegular() {
			continue
		}
		if err := writeTarFile(tw, "checkpoint/"+name, filepath.Join(leafDir, name)); err != nil {
			return err
		}
	}

	// 4. Stream flattened checkpoint/pages-<id>.img directly from parent chain slices
	for _, pid := range pagesIDs {
		hdr := &tar.Header{
			Name:    fmt.Sprintf("checkpoint/pages-%d.img", pid),
			Mode:    0644,
			Size:    sizeByPagesID[pid],
			ModTime: time.Now(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if err := StreamPageSlices(tw, slicesByPagesID[pid]); err != nil {
			return err
		}
	}

	// 5. CRI-O top-level metadata files
	if err := writeTarBytes(tw, "config.dump", 0600, configDumpBytes); err != nil {
		return err
	}
	if err := writeTarBytes(tw, "spec.dump", 0600, specBytes); err != nil {
		return err
	}
	if err := writeTarBytes(tw, "bind.mounts", 0600, bindMountsBytes); err != nil {
		return err
	}
	if err := writeTarBytes(tw, "rootfs-diff.tar", 0644, rootfsDiffBytes); err != nil {
		return err
	}
	if logPath != "" {
		if err := writeTarBytes(tw, "io.kubernetes.cri-o.LogPath", 0644, []byte(logPath)); err != nil {
			return err
		}
	}

	return tw.Close()
}

// measureChainDiskUsage returns total bytes and layer directory count inside baseDir.
func measureChainDiskUsage(baseDir string) (int64, int) {
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		return 0, 0
	}
	var total int64
	layers := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		layers++
		_ = filepath.Walk(filepath.Join(baseDir, e.Name()), func(_ string, fi os.FileInfo, werr error) error {
			if werr == nil && fi != nil && fi.Mode().IsRegular() {
				total += fi.Size()
			}
			return nil
		})
	}
	return total, layers
}

// pruneAllLayersLocked removes all layer subdirectories in st.baseDir and resets
// the chain head. Caller MUST hold st.mu and ensure no publish is active.
func pruneAllLayersLocked(st *containerChainState) int64 {
	total, _ := measureChainDiskUsage(st.baseDir)
	if entries, err := os.ReadDir(st.baseDir); err == nil {
		for _, e := range entries {
			if e.IsDir() {
				_ = os.RemoveAll(filepath.Join(st.baseDir, e.Name()))
			}
		}
	}
	st.lastDir = ""
	st.lastTracked = false
	st.lastOpTime = time.Time{}
	return total
}

// finishRuncPublishAndMaybeRotate marks OCI publish complete and rotates the
// incremental chain if the published leaf was an untracked standalone dump
// (no CRIU inventory uptime) or if disk usage / space amplification exceeds
// configured bounds. Static tracked workloads (e.g., LLM weights) retain their
// root layer without rotation; growing/high-churn workloads (e.g., FAISS HNSW)
// and untracked standalone dumps reclaim old layers immediately and trigger a
// fresh standalone background pre-dump.
func finishRuncPublishAndMaybeRotate(st *containerChainState, leafDir string, flattenedBytes int64) bool {
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.publishing = false

	totalBytes, layerCount := measureChainDiskUsage(st.baseDir)
	var wastedBytes int64
	if flattenedBytes > 0 && totalBytes > flattenedBytes {
		wastedBytes = totalBytes - flattenedBytes
	}

	maxChain := config.GetMaxRuncChainBytes()
	maxWaste := config.GetMaxRuncChainWasteBytes()
	untrackedLeaf := !st.lastTracked
	shouldRotate := st.lastDir == leafDir && (untrackedLeaf || (layerCount >= 2 && wastedBytes >= maxWaste) || totalBytes >= maxChain)
	if !shouldRotate {
		return false
	}

	reclaimed := pruneAllLayersLocked(st)
	forcePreDumpCheck.Store(true)
	log.Info().
		Str("cid", st.cid[:min(12, len(st.cid))]).
		Bool("untracked_leaf", untrackedLeaf).
		Int("layers", layerCount).
		Int64("total_bytes", totalBytes).
		Int64("flattened_bytes", flattenedBytes).
		Int64("wasted_bytes", wastedBytes).
		Int64("reclaimed_bytes", reclaimed).
		Msg("Rotated incremental runc chain after publish to bound NVMe footprint")
	return true
}

// publishRuncIncrementalStreamingOCI flattens the incremental runc chain on the
// fly and streams it as a standard CRI-O OCI checkpoint image directly to the registry.
func publishRuncIncrementalStreamingOCI(ctx context.Context, leafDir string, data KubeletSnapshot) (string, int64, error) {
	var st *containerChainState
	if data.ContainerID != "" {
		st = getOrCreateChainState(data.ContainerID)
		st.mu.Lock()
		st.publishing = true
		st.mu.Unlock()
	}
	var streamedLayerSize int64
	defer func() {
		finishRuncPublishAndMaybeRotate(st, leafDir, streamedLayerSize)
	}()

	if config.GetTier1LocalEnable() {
		digest, layerSize, err := publishTwoLevelRuncOCI(ctx, leafDir, data)
		streamedLayerSize = layerSize
		return digest, layerSize, err
	}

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
		return "", 0, err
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
		Str("leaf_dir", leafDir).
		Str("registry_image", registryImage).
		Msg("Streaming flattened incremental runc checkpoint to OCI registry (zero extra disk copy)")

	layerDigest, layerSize, err := uploadBlobStream(ctx, client, scheme, host, repo, func(dst io.Writer) error {
		return streamFlattenedCRIOCheckpointTar(leafDir, data, dst)
	})
	streamedLayerSize = layerSize
	if err != nil {
		return "", 0, fmt.Errorf("failed to stream flattened checkpoint layer: %w", err)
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

	cfgDigest, cfgSize, err := uploadBlobStream(ctx, client, scheme, host, repo, func(dst io.Writer) error {
		_, werr := dst.Write(cfgBytes)
		return werr
	})
	if err != nil {
		return "", layerSize, fmt.Errorf("upload OCI config: %w", err)
	}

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
		return "", layerSize, fmt.Errorf("marshal OCI manifest: %w", err)
	}

	manifestURL := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, host, repo, tag)
	mReq, err := http.NewRequestWithContext(ctx, http.MethodPut, manifestURL, bytes.NewReader(manifestBytes))
	if err != nil {
		return "", layerSize, err
	}
	mReq.Header.Set("Content-Type", ociManifestMediaType)

	mResp, err := client.Do(mReq)
	if err != nil {
		return "", layerSize, fmt.Errorf("push OCI manifest: %w", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusCreated && mResp.StatusCode != http.StatusOK {
		return "", layerSize, fmt.Errorf("registry manifest PUT returned %d: %s", mResp.StatusCode, string(mBody))
	}

	manifestDigest := resolveManifestDigest(mResp.Header.Get("Docker-Content-Digest"), manifestBytes)

	log.Info().
		Str("service", data.ServiceName).
		Str("registry_image", registryImage).
		Str("image_digest", manifestDigest).
		Int64("layer_size_bytes", layerSize).
		Msg("Streamed flattened incremental OCI checkpoint image successfully")

	return manifestDigest, layerSize, nil
}
