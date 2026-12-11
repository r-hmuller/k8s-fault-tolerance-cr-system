package config

import (
	"os"
	"strconv"
	"strings"
	"sync"
)

var SnapshotLock = &sync.Mutex{}
var IsSnapshotBeingTaken = false

// VerifyEnvVars Env vars:
// - APPLICATION_URL: Full application URL, with port
// - INTERCEPTOR_PORT: Port to listen to
// - HEARTBEAT_ENABLED: Enable or disable the heartbeat
// - CHECKPOINT_ENABLED: Enable or disable the checkpoint
func VerifyEnvVars() {
	applicationUrl, ok := os.LookupEnv("APPLICATION_URL")
	if !ok {
		panic("Couldn't find the APPLICATION_URL variable")
	}

	if applicationUrl == "" {
		panic("APPLICATION_URL can't be empty")
	}

	interceptorPort, ok := os.LookupEnv("INTERCEPTOR_PORT")

	if !ok {
		panic("Couldn't find the INTERCEPTOR_PORT variable")
	}

	if interceptorPort == "" {
		panic("INTERCEPTOR_PORT can't be empty")
	}

	_, err := strconv.Atoi(interceptorPort)
	if err != nil {
		panic("INTERCEPTOR_PORT must be a number")
	}

	heartBeatEnabled, ok := os.LookupEnv("HEARTBEAT_ENABLED")
	if !ok {
		panic("Couldn't find the HEARTBEAT_ENABLED variable")
	}

	if _, err := strconv.ParseBool(heartBeatEnabled); err != nil {
		panic("HEARTBEAT_ENABLED must be a boolean")
	}

	checkpointEnabled, ok := os.LookupEnv("CHECKPOINT_ENABLED")
	if !ok {
		panic("Couldn't find the CHECKPOINT_ENABLED variable")
	}

	if _, err := strconv.ParseBool(checkpointEnabled); err != nil {
		panic("CHECKPOINT_ENABLED must be a boolean")
	}

	nameSpace, ok := os.LookupEnv("NAMESPACE")
	if !ok {
		panic("Couldn't find the NAMESPACE variable")
	}
	if nameSpace == "" {
		panic("NAMESPACE can't be empty")
	}

	serviceName, ok := os.LookupEnv("SERVICE_NAME")
	if !ok {
		panic("Couldn't find the SERVICE_NAME variable")
	}
	if serviceName == "" {
		panic("SERVICE_NAME can't be empty")
	}

	registryName, ok := os.LookupEnv("REGISTRY_NAME")
	if !ok {
		panic("Couldn't find the REGISTRY_NAME variable")
	}
	if registryName == "" {
		panic("REGISTRY_NAME can't be empty")
	}

	heartBeathPath, ok := os.LookupEnv("HEARTBEAT_PATH")
	if !ok {
		panic("Couldn't find the HEARTBEAT_PATH variable")
	}
	if heartBeathPath == "" {
		panic("HEARTBEAT_PATH can't be empty")
	}

	daemonGrpcUrl, ok := os.LookupEnv("DAEMON_GRPC_URL")
	if !ok {
		panic("Couldn't find the DAEMON_GRPC_URL variable")
	}
	if daemonGrpcUrl == "" {
		panic("DAEMON_GRPC_URL can't be empty")
	}

	selfGrpcUrl, ok := os.LookupEnv("GRPC_URL")
	if !ok {
		panic("Couldn't find the GRPC_URL variable")
	}
	if selfGrpcUrl == "" {
		panic("GRPC_URL can't be empty")
	}

	checkpointInterval, ok := os.LookupEnv("CHECKPOINT_INTERVAL")
	if !ok {
		panic("Couldn't find the CHECKPOINT_INTERVAL variable")
	}
	if checkpointInterval == "" {
		panic("CHECKPOINT_INTERVAL can't be empty")
	}
	_, err = strconv.Atoi(checkpointInterval)
	if err != nil {
		panic("CHECKPOINT_INTERVAL must be a number")
	}
}

func GetApplicationURL() string {
	return os.Getenv("APPLICATION_URL")
}

func GetInterceptorPort() string {
	interceptorPort := os.Getenv("INTERCEPTOR_PORT")
	if interceptorPort[0] != ':' {
		interceptorPort = ":" + interceptorPort
	}
	return interceptorPort
}

func GetHeartBeatPath() string {
	return os.Getenv("HEARTBEAT_PATH")
}

func GetNamespace() string {
	return os.Getenv("NAMESPACE")
}

func GetServiceName() string {
	return os.Getenv("SERVICE_NAME")
}

func GetRegistryName() string {
	return os.Getenv("REGISTRY_NAME")
}

func GetHeartBeatEnabled() bool {
	heartBeatEnabled, err := strconv.ParseBool(os.Getenv("HEARTBEAT_ENABLED"))
	if err != nil {
		panic("HEARTBEAT_ENABLED must be a boolean")
	}
	return heartBeatEnabled
}

func GetCheckpointEnabled() bool {
	checkpointEnabled, err := strconv.ParseBool(os.Getenv("CHECKPOINT_ENABLED"))
	if err != nil {
		panic("CHECKPOINT_ENABLED must be a boolean")
	}
	return checkpointEnabled
}

func GetEnableTrace() bool {
	enableTrace, err := strconv.ParseBool(os.Getenv("ENABLE_TRACE"))
	if err != nil {
		return false
	}
	return enableTrace
}

func GetDaemonGrpcUrl() string {
	return os.Getenv("DAEMON_GRPC_URL")
}

func GetSelfGrpcUrl() string {
	return os.Getenv("GRPC_URL")
}

func GetDirectApplicationURL() string {
	return os.Getenv("DIRECT_APPLICATION_URL")
}

// GetMaxBufferedRequests returns the cap on entries held in the request buffer
// (env MAX_BUFFERED_REQUESTS). 0, absent or invalid means unlimited. Above the
// cap, new state-changing requests are refused with 503 instead of growing the
// buffer until the interceptor, and with it the only copy of the log, runs out
// of memory.
func GetMaxBufferedRequests() int64 {
	n, err := strconv.ParseInt(os.Getenv("MAX_BUFFERED_REQUESTS"), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func GetCheckpointInterval() int {
	checkpointInterval, err := strconv.Atoi(os.Getenv("CHECKPOINT_INTERVAL"))
	if err != nil {
		panic("CHECKPOINT_INTERVAL must be a number")
	}
	return checkpointInterval
}

// GetSnapshotDrainTimeout retorna o tempo (segundos) que o snapshot espera as
// requisicoes em voo drenarem antes de prosseguir. Env SNAPSHOT_DRAIN_TIMEOUT;
// default 30 se ausente/invalido.
func GetSnapshotDrainTimeout() int {
	v := os.Getenv("SNAPSHOT_DRAIN_TIMEOUT")
	if v == "" {
		return 30
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 30
	}
	return n
}

// GetRecoveryDetectorMode returns how state regression / backend restarts are
// detected: "k8s" (Kubernetes Pod UID/containerID), "canary" (legacy kv-test
// key), or "none" (external controller via gRPC). Defaults to "canary" when
// unset for backwards compatibility with existing kv-test deployments.
func GetRecoveryDetectorMode() string {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("RECOVERY_DETECTOR_MODE")))
	switch mode {
	case "k8s", "canary", "none":
		return mode
	default:
		return "canary"
	}
}

func GetTargetContainerName() string {
	return strings.TrimSpace(os.Getenv("TARGET_CONTAINER_NAME"))
}

func GetTargetLabelSelector() string {
	return strings.TrimSpace(os.Getenv("TARGET_LABEL_SELECTOR"))
}

func GetK8sAPIURL() string {
	return strings.TrimRight(strings.TrimSpace(os.Getenv("K8S_API_URL")), "/")
}

func GetK8sBearerToken() string {
	return strings.TrimSpace(os.Getenv("K8S_BEARER_TOKEN"))
}

// GetHandlerWaitTimeout returns how long an incoming request waits for the gate
// or recovery queue before timing out (env HANDLER_WAIT_TIMEOUT, seconds).
// Defaults to 300s (5 minutes).
func GetHandlerWaitTimeout() int {
	v := strings.TrimSpace(os.Getenv("HANDLER_WAIT_TIMEOUT"))
	if v == "" {
		return 300
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 300
	}
	return n
}

// GetUpstreamTimeout returns the HTTP client timeout (seconds) when forwarding
// requests to the backend (env UPSTREAM_TIMEOUT). 0 means no client timeout.
func GetUpstreamTimeout() int {
	v := strings.TrimSpace(os.Getenv("UPSTREAM_TIMEOUT"))
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0
	}
	return n
}
