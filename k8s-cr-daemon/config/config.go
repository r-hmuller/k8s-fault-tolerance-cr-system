package config

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
)

type KubeletCertificate struct {
	Cert string
	Key  string
	CA   string
}

func CheckConfig() {
	if os.Getenv("CR_DAEMON_KUBECONFIG_PATH") == "" && os.Getenv("KUBERNETES_SERVICE_HOST") == "" {
		log.Fatalf("CR_DAEMON_KUBECONFIG_PATH is not set (and not running in-cluster)")
	}
	if os.Getenv("CR_DAEMON_KUBELET_API") == "" {
		log.Fatalf("CR_DAEMON_KUBELET_API is not set")
	}
	if os.Getenv("CR_DAEMON_GRPC_PORT") == "" {
		log.Fatalf("CR_DAEMON_GRPC_PORT is not set")
	}
	if os.Getenv("CR_DAEMON_KUBELET_CERT") == "" {
		log.Fatalf("CR_DAEMON_KUBELET_CERT is not set")
	}
	if os.Getenv("CR_DAEMON_KUBELET_KEY") == "" {
		log.Fatalf("CR_DAEMON_KUBELET_KEY is not set")
	}
	if os.Getenv("CR_DAEMON_KUBELET_CA") == "" {
		log.Fatalf("CR_DAEMON_KUBELET_CA is not set")
	}
	if os.Getenv("CR_DAEMON_PRIVATE_REGISTRY_URL") == "" {
		log.Fatalf("CR_DAEMON_PRIVATE_REGISTRY_URL is not set")
	}
	if os.Getenv("CR_DAEMON_REPLY_TARGET") == "" {
		log.Fatalf("CR_DAEMON_REPLY_TARGET is not set")
	}
}

func SendReplyMessage() bool {
	val := os.Getenv("SEND_REPLY_MESSAGE")
	return val != "false"
}

func GetKubeletCertificate() *KubeletCertificate {
	return &KubeletCertificate{
		Cert: os.Getenv("CR_DAEMON_KUBELET_CERT"),
		Key:  os.Getenv("CR_DAEMON_KUBELET_KEY"),
		CA:   os.Getenv("CR_DAEMON_KUBELET_CA"),
	}
}

func GetRegistryURL() string {
	return strings.TrimRight(strings.TrimSpace(os.Getenv("CR_DAEMON_PRIVATE_REGISTRY_URL")), "/")
}

func GetRegistryNamespace() string {
	return strings.Trim(strings.TrimSpace(os.Getenv("CR_DAEMON_REGISTRY_NAMESPACE")), "/")
}

func GetRegistryTag() string {
	tag := strings.TrimSpace(os.Getenv("CR_DAEMON_REGISTRY_TAG"))
	if tag == "" {
		return "latest"
	}
	return tag
}

func GetRegistryTLSVerify() bool {
	v, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("CR_DAEMON_REGISTRY_TLS_VERIFY")))
	if err != nil {
		return false
	}
	return v
}

func GetKubeletInsecureSkipVerify() bool {
	v, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("CR_DAEMON_KUBELET_INSECURE_SKIP_VERIFY")))
	if err != nil {
		return false
	}
	return v
}

func GetDefaultContainerName() string {
	return strings.TrimSpace(os.Getenv("CR_DAEMON_CONTAINER_NAME"))
}

func GetDefaultLabelSelector() string {
	return strings.TrimSpace(os.Getenv("CR_DAEMON_LABEL_SELECTOR"))
}

func GetBaseRestoreTag(serviceName string) string {
	if custom := strings.TrimSpace(os.Getenv("CR_DAEMON_BASE_RESTORE_TAG")); custom != "" {
		return custom
	}
	sanitized := sanitizeImageSegment(serviceName)
	if sanitized == "" {
		sanitized = "workload"
	}
	return fmt.Sprintf("localhost/%s-base:restore", sanitized)
}

func sanitizeImageSegment(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-.")
}

func GetCheckpointMode() string {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("CR_DAEMON_CHECKPOINT_MODE")))
	if mode == "" {
		return "kubelet"
	}
	return mode
}

func GetRuncBinary() string {
	bin := strings.TrimSpace(os.Getenv("CR_DAEMON_RUNC_BINARY"))
	if bin == "" {
		return "/usr/libexec/crio/runc"
	}
	return bin
}

func GetRuncRoot() string {
	root := strings.TrimSpace(os.Getenv("CR_DAEMON_RUNC_ROOT"))
	if root == "" {
		return "/run/runc"
	}
	return root
}

func GetRuncCheckpointBaseDir() string {
	dir := strings.TrimSpace(os.Getenv("CR_DAEMON_RUNC_CHECKPOINT_DIR"))
	if dir == "" {
		return "/mnt/nvme/checkpoints"
	}
	return dir
}

func GetPreDumpIntervalSec() int {
	v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("CR_DAEMON_PREDUMP_INTERVAL_SEC")))
	if err != nil || v < 0 {
		return 0
	}
	return v
}

func GetPreDumpWarmupSec() int {
	v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("CR_DAEMON_PREDUMP_WARMUP_SEC")))
	if err != nil || v <= 0 {
		return 25
	}
	return v
}

func GetPreDumpNamespace() string {
	ns := strings.TrimSpace(os.Getenv("CR_DAEMON_PREDUMP_NAMESPACE"))
	if ns == "" {
		return "default"
	}
	return ns
}

func GetPreDumpService() string {
	return strings.TrimSpace(os.Getenv("CR_DAEMON_PREDUMP_SERVICE"))
}

// GetMaxRuncChainBytes returns the maximum total disk footprint (bytes) allowed
// for a container's incremental runc pre-dump/dump chain before rotating after
// publish. Default: 24 GiB (retains 17.8 GiB static LLM chains without rotation
// while bounding growing workloads like FAISS).
func GetMaxRuncChainBytes() int64 {
	v, err := strconv.ParseInt(strings.TrimSpace(os.Getenv("CR_DAEMON_MAX_CHAIN_BYTES")), 10, 64)
	if err != nil || v <= 0 {
		return 24 << 30
	}
	return v
}

// GetMaxRuncChainWasteBytes returns the maximum superseded-page space
// amplification (totalChainBytes - flattenedLeafBytes) allowed across a
// multi-layer runc chain before rotating after publish. Default: 2 GiB.
func GetMaxRuncChainWasteBytes() int64 {
	v, err := strconv.ParseInt(strings.TrimSpace(os.Getenv("CR_DAEMON_MAX_CHAIN_WASTE_BYTES")), 10, 64)
	if err != nil || v <= 0 {
		return 2 << 30
	}
	return v
}

// GetTier1LocalEnable enables two-level publishing: alongside the remote OCI
// registry (Tier-2), k8s-cr-daemon commits the flattened checkpoint into local
// containers-storage (Tier-1 NVMe) and notifies interceptor-grpc via HTTP.
func GetTier1LocalEnable() bool {
	v, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("CR_DAEMON_TIER1_LOCAL_ENABLE")))
	if err != nil {
		return false
	}
	return v
}

// GetInterceptorHTTPURL returns the base HTTP URL of interceptor-grpc
// (e.g. http://10.10.1.10:30080) used for Tier-1 /_internal/commit_local notifications.
func GetInterceptorHTTPURL() string {
	return strings.TrimRight(strings.TrimSpace(os.Getenv("CR_DAEMON_INTERCEPTOR_HTTP_URL")), "/")
}

// GetNodeName returns the explicit Kubernetes node name override, if set.
func GetNodeName() string {
	return strings.TrimSpace(os.Getenv("CR_DAEMON_NODE_NAME"))
}
