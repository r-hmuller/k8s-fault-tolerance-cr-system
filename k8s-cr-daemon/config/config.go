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
