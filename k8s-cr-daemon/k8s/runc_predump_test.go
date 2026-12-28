package k8s

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeDummyLayerFile(t *testing.T, dir, name string, size int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	data := make([]byte, size)
	if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

func TestFinishRuncPublishAndMaybeRotate_StaticWorkloadRetained(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("CR_DAEMON_MAX_CHAIN_BYTES", "25165824")       // 24 MiB
	t.Setenv("CR_DAEMON_MAX_CHAIN_WASTE_BYTES", "2097152")  // 2 MiB

	preDir := filepath.Join(baseDir, "pre-001")
	dumpDir := filepath.Join(baseDir, "dump-002")
	writeDummyLayerFile(t, preDir, "pages-1.img", 18<<20)  // 18 MiB
	writeDummyLayerFile(t, dumpDir, "pages-2.img", 256<<10) // 256 KiB

	st := &containerChainState{
		cid:         "abcdef1234567890",
		baseDir:     baseDir,
		lastDir:     dumpDir,
		lastTracked: true,
		lastOpTime:  time.Now(),
		publishing:  true,
	}
	forcePreDumpCheck.Store(false)

	rotated := finishRuncPublishAndMaybeRotate(st, dumpDir, 18<<20)
	if rotated {
		t.Fatalf("expected static workload chain NOT to rotate")
	}
	if st.publishing {
		t.Fatalf("expected publishing=false after finish")
	}
	if st.lastDir != dumpDir {
		t.Fatalf("expected lastDir preserved, got %q", st.lastDir)
	}
	if forcePreDumpCheck.Load() {
		t.Fatalf("expected forcePreDumpCheck=false when not rotated")
	}
	if _, err := os.Stat(preDir); err != nil {
		t.Fatalf("expected pre-001 retained: %v", err)
	}
}

func TestFinishRuncPublishAndMaybeRotate_HighChurnRotated(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("CR_DAEMON_MAX_CHAIN_BYTES", "25165824")      // 24 MiB
	t.Setenv("CR_DAEMON_MAX_CHAIN_WASTE_BYTES", "2097152") // 2 MiB

	preDir := filepath.Join(baseDir, "pre-001")
	dumpDir := filepath.Join(baseDir, "dump-002")
	writeDummyLayerFile(t, preDir, "pages-1.img", 8<<20)   // 8 MiB
	writeDummyLayerFile(t, dumpDir, "pages-2.img", 14<<20) // 14 MiB (total 22 MiB, flattened 15 MiB -> waste 7 MiB >= 2 MiB)

	st := &containerChainState{
		cid:         "1234567890abcdef",
		baseDir:     baseDir,
		lastDir:     dumpDir,
		lastTracked: true,
		lastOpTime:  time.Now(),
		publishing:  true,
	}
	forcePreDumpCheck.Store(false)

	rotated := finishRuncPublishAndMaybeRotate(st, dumpDir, 15<<20)
	if !rotated {
		t.Fatalf("expected high-churn workload chain to rotate")
	}
	if st.publishing {
		t.Fatalf("expected publishing=false")
	}
	if st.lastDir != "" || !st.lastOpTime.IsZero() {
		t.Fatalf("expected lastDir cleared and lastOpTime zeroed, got dir=%q time=%v", st.lastDir, st.lastOpTime)
	}
	if !forcePreDumpCheck.Load() {
		t.Fatalf("expected forcePreDumpCheck=true after rotation")
	}
	total, layers := measureChainDiskUsage(baseDir)
	if total != 0 || layers != 0 {
		t.Fatalf("expected 0 bytes and 0 layers after rotation, got bytes=%d layers=%d", total, layers)
	}
}

func TestFinishRuncPublishAndMaybeRotate_GuardNewerLeaf(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("CR_DAEMON_MAX_CHAIN_BYTES", "1048576") // 1 MiB

	dumpDir := filepath.Join(baseDir, "dump-002")
	newerDir := filepath.Join(baseDir, "pre-003")
	writeDummyLayerFile(t, dumpDir, "pages-2.img", 2<<20)
	writeDummyLayerFile(t, newerDir, "pages-3.img", 1<<20)

	st := &containerChainState{
		cid:         "9999999999999999",
		baseDir:     baseDir,
		lastDir:     newerDir, // newer layer exists!
		lastTracked: true,
		lastOpTime:  time.Now(),
		publishing:  true,
	}

	if finishRuncPublishAndMaybeRotate(st, dumpDir, 2<<20) {
		t.Fatalf("must NOT rotate when st.lastDir != leafDir")
	}
	if _, err := os.Stat(dumpDir); err != nil {
		t.Fatalf("expected dump-002 preserved for newer child layer: %v", err)
	}
}

func TestFinishRuncPublishAndMaybeRotate_UntrackedRootDumpRotated(t *testing.T) {
	baseDir := t.TempDir()
	t.Setenv("CR_DAEMON_MAX_CHAIN_BYTES", "25165824")      // 24 MiB
	t.Setenv("CR_DAEMON_MAX_CHAIN_WASTE_BYTES", "2097152") // 2 MiB

	// Single standalone dump-001 created without --pre-dump or --parent-path:
	// small (<24 MiB, 1 layer, 0 waste), yet lastTracked==false so CRIU inventory
	// has no uptime and subsequent --parent-path passes would fail.
	dumpDir := filepath.Join(baseDir, "dump-001")
	writeDummyLayerFile(t, dumpDir, "pages-1.img", 5<<20)

	st := &containerChainState{
		cid:         "fedcba0987654321",
		baseDir:     baseDir,
		lastDir:     dumpDir,
		lastTracked: false,
		lastOpTime:  time.Now(),
		publishing:  true,
	}
	forcePreDumpCheck.Store(false)

	if !finishRuncPublishAndMaybeRotate(st, dumpDir, 5<<20) {
		t.Fatalf("expected untracked standalone dump-001 to rotate after publish")
	}
	if st.lastDir != "" || st.lastTracked {
		t.Fatalf("expected chain reset, got dir=%q tracked=%v", st.lastDir, st.lastTracked)
	}
	if !forcePreDumpCheck.Load() {
		t.Fatalf("expected forcePreDumpCheck=true to trigger fresh tracked root pre-dump")
	}
	if _, err := os.Stat(dumpDir); !os.IsNotExist(err) {
		t.Fatalf("expected untracked dump-001 pruned, stat err=%v", err)
	}
}

func TestErrorMatchers(t *testing.T) {
	if !isParentChainError("Error (criu/mem.c:417): Pid-reuse detection failed: parent inventory has no uptime") {
		t.Fatalf("expected parent chain error match")
	}
	if !isTransientInetError("Error (criu/sk-inet.c:186): inet: In-flight connection (l) for a968fc") {
		t.Fatalf("expected in-flight inet error match")
	}
	if !isTransientInetError("Error (criu/sk-inet.c:201): inet: Connected TCP socket, consider using --tcp-established option.") {
		t.Fatalf("expected connected TCP socket error match")
	}
}

func TestShortCIDAndManifestDigestFallback(t *testing.T) {
	if got := shortCID("abc"); got != "abc" {
		t.Fatalf("shortCID short input = %q, want abc", got)
	}
	if got := shortCID("0123456789abcdef"); got != "0123456789ab" {
		t.Fatalf("shortCID long input = %q, want 0123456789ab", got)
	}

	manifest := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}`)
	if got := resolveManifestDigest("sha256:fromheader", manifest); got != "sha256:fromheader" {
		t.Fatalf("expected header digest, got %q", got)
	}
	fallback := resolveManifestDigest("", manifest)
	if fallback == "" || fallback == "sha256:fromheader" {
		t.Fatalf("unexpected fallback manifest digest %q", fallback)
	}
	if fallback != resolveManifestDigest("   ", manifest) {
		t.Fatalf("whitespace header should trigger deterministic manifest sha256 fallback")
	}
}
