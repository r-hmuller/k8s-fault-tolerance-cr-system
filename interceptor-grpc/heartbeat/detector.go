package heartbeat

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"interceptor-grpc/config"

	"github.com/rs/zerolog/log"
)

// Verdict represents the outcome of a regression / restart check against the backend.
type Verdict int

const (
	// VerdictUnknown means the detector could not determine backend state (e.g.
	// pod not ready yet or probe error). Pending gate verdicts remain pending.
	VerdictUnknown Verdict = iota
	// VerdictClean means backend state/identity matches the last known baseline.
	VerdictClean
	// VerdictRegression means the backend restarted or rolled back to an older
	// checkpoint and buffered post-snapshot requests must be replayed.
	VerdictRegression
)

// RecoveryDetector decouples failure/restart detection from any specific
// application workload (e.g. Kubernetes Pod UID/containerID vs. legacy kv-test canary).
type RecoveryDetector interface {
	Name() string
	Check(ctx context.Context) (Verdict, error)
	OnSnapshotCompleted(ctx context.Context) bool
}

// PodIdentity summarizes the runtime identity of the target workload container.
type PodIdentity struct {
	PodUID        string
	PodName       string
	ContainerName string
	ContainerID   string
	RestartCount  int32
	Ready         bool
}

// PodInspector fetches the current runtime identity of the target pod.
type PodInspector interface {
	InspectTargetPod(ctx context.Context, namespace, serviceName, containerName, labelSelector string) (PodIdentity, bool, error)
}

// K8sPodDetector detects workload restarts and checkpoint restores by watching
// Pod UID, container ID, restart count, and readiness via the Kubernetes API.
// It is completely agnostic to the application protocol (works for Redis, AI
// inference, HTTP services, etc.).
type K8sPodDetector struct {
	mu            sync.Mutex
	inspector     PodInspector
	namespace     string
	serviceName   string
	containerName string
	labelSelector string
	healthCheckFn func(ctx context.Context) bool
	hasBaseline   bool
	baseline      PodIdentity
}

func NewK8sPodDetector(inspector PodInspector, namespace, serviceName, containerName, labelSelector string) *K8sPodDetector {
	return &K8sPodDetector{
		inspector:     inspector,
		namespace:     namespace,
		serviceName:   serviceName,
		containerName: containerName,
		labelSelector: labelSelector,
	}
}

func (d *K8sPodDetector) Name() string { return "k8s" }

func (d *K8sPodDetector) Check(ctx context.Context) (Verdict, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.inspector == nil {
		return VerdictUnknown, fmt.Errorf("k8s pod inspector is not configured")
	}

	id, found, err := d.inspector.InspectTargetPod(ctx, d.namespace, d.serviceName, d.containerName, d.labelSelector)
	if err != nil {
		return VerdictUnknown, err
	}
	if !found || !id.Ready {
		return VerdictUnknown, nil
	}

	if !d.hasBaseline {
		d.baseline = id
		d.hasBaseline = true
		log.Info().
			Str("pod", id.PodName).
			Str("uid", id.PodUID).
			Str("container_id", id.ContainerID).
			Int32("restarts", id.RestartCount).
			Msg("K8s recovery detector baseline established")
		return VerdictClean, nil
	}

	changed := id.PodUID != d.baseline.PodUID ||
		id.ContainerID != d.baseline.ContainerID ||
		id.RestartCount > d.baseline.RestartCount

	if changed {
		// Ensure the backend HTTP server AND kube-proxy NodePort/Service route
		// are actually accepting traffic before firing ReplayBufferedRequests(),
		// preventing dropped replays during container startup or iptables lag.
		if d.healthCheckFn != nil && !d.healthCheckFn(ctx) {
			log.Info().
				Str("new_pod", id.PodName).
				Str("new_uid", id.PodUID).
				Msg("K8s pod identity changed; waiting for backend HTTP health 200 before replay")
			return VerdictUnknown, nil
		}
		log.Warn().
			Str("old_pod", d.baseline.PodName).
			Str("old_uid", d.baseline.PodUID).
			Str("old_container_id", d.baseline.ContainerID).
			Int32("old_restarts", d.baseline.RestartCount).
			Str("new_pod", id.PodName).
			Str("new_uid", id.PodUID).
			Str("new_container_id", id.ContainerID).
			Int32("new_restarts", id.RestartCount).
			Msg("K8s pod identity changed: backend restart/restore detected")
		d.baseline = id
		return VerdictRegression, nil
	}

	return VerdictClean, nil
}

// OnSnapshotCompleted is a no-op for Kubernetes identity detection: checkpoint
// restores always produce a new Pod UID, container ID, or restart count.
func (d *K8sPodDetector) OnSnapshotCompleted(_ context.Context) bool {
	return true
}

// HTTPK8sPodInspector queries the Kubernetes Pod list REST API directly using
// either an explicit API URL/token or the in-cluster ServiceAccount credentials.
type HTTPK8sPodInspector struct {
	baseURL string
	token   string
	client  *http.Client
}

const (
	serviceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	serviceAccountCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

func NewHTTPK8sPodInspectorFromEnv() (*HTTPK8sPodInspector, error) {
	baseURL := config.GetK8sAPIURL()
	token := config.GetK8sBearerToken()
	tlsCfg := &tls.Config{}

	if baseURL == "" {
		host := os.Getenv("KUBERNETES_SERVICE_HOST")
		port := os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, fmt.Errorf("neither K8S_API_URL nor in-cluster KUBERNETES_SERVICE_HOST/PORT is set")
		}
		baseURL = fmt.Sprintf("https://%s:%s", host, port)
		if token == "" {
			rawToken, err := os.ReadFile(serviceAccountTokenPath)
			if err != nil {
				return nil, fmt.Errorf("read service account token: %w", err)
			}
			token = strings.TrimSpace(string(rawToken))
		}
		if caPEM, err := os.ReadFile(serviceAccountCAPath); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(caPEM) {
				tlsCfg.RootCAs = pool
			}
		}
	}

	return &HTTPK8sPodInspector{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		client: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig:   tlsCfg,
				DisableKeepAlives: true,
			},
		},
	}, nil
}

func (k *HTTPK8sPodInspector) InspectTargetPod(ctx context.Context, namespace, serviceName, containerName, labelSelector string) (PodIdentity, bool, error) {
	endpoint := fmt.Sprintf("%s/api/v1/namespaces/%s/pods", k.baseURL, url.PathEscape(namespace))
	if labelSelector != "" {
		endpoint += "?labelSelector=" + url.QueryEscape(labelSelector)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return PodIdentity{}, false, err
	}
	req.Header.Set("Accept", "application/json")
	if k.token != "" {
		req.Header.Set("Authorization", "Bearer "+k.token)
	}

	resp, err := k.client.Do(req)
	if err != nil {
		return PodIdentity{}, false, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return PodIdentity{}, false, err
	}
	if resp.StatusCode != http.StatusOK {
		return PodIdentity{}, false, fmt.Errorf("k8s api returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	return parseTargetPodIdentity(body, serviceName, containerName)
}

type k8sPodList struct {
	Items []k8sPodItem `json:"items"`
}

type k8sPodItem struct {
	Metadata struct {
		Name              string `json:"name"`
		UID               string `json:"uid"`
		DeletionTimestamp string `json:"deletionTimestamp"`
	} `json:"metadata"`
	Status struct {
		Phase             string `json:"phase"`
		ContainerStatuses []struct {
			Name         string `json:"name"`
			ContainerID  string `json:"containerID"`
			RestartCount int32  `json:"restartCount"`
			Ready        bool   `json:"ready"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func parseTargetPodIdentity(raw []byte, serviceName, containerName string) (PodIdentity, bool, error) {
	var list k8sPodList
	if err := json.Unmarshal(raw, &list); err != nil {
		return PodIdentity{}, false, fmt.Errorf("decode k8s pod list: %w", err)
	}

	var fallback *PodIdentity
	for _, pod := range list.Items {
		if serviceName != "" && !strings.Contains(pod.Metadata.Name, serviceName) {
			continue
		}
		if len(pod.Status.ContainerStatuses) == 0 {
			continue
		}

		csIdx := -1
		if containerName == "" {
			csIdx = 0
		} else {
			for i, cs := range pod.Status.ContainerStatuses {
				if cs.Name == containerName {
					csIdx = i
					break
				}
			}
		}
		if csIdx < 0 {
			continue
		}

		cs := pod.Status.ContainerStatuses[csIdx]
		id := PodIdentity{
			PodUID:        pod.Metadata.UID,
			PodName:       pod.Metadata.Name,
			ContainerName: cs.Name,
			ContainerID:   cs.ContainerID,
			RestartCount:  cs.RestartCount,
			Ready:         pod.Status.Phase == "Running" && pod.Metadata.DeletionTimestamp == "" && cs.Ready,
		}

		if id.Ready {
			return id, true, nil
		}
		if fallback == nil {
			copyID := id
			fallback = &copyID
		}
	}

	if fallback != nil {
		return *fallback, true, nil
	}
	return PodIdentity{}, false, nil
}

// CanaryDetector is the legacy workload-specific adapter for kv-test that stores
// a monotonic counter at key 999999999 and detects state rollback when it regresses.
type CanaryDetector struct {
	mu     sync.Mutex
	appURL string
	last   *uint64
	getFn  func(appURL string) (uint64, bool, error)
	postFn func(appURL string, val uint64) error
}

func NewCanaryDetector(appURL string) *CanaryDetector {
	var localLast uint64
	return &CanaryDetector{
		appURL: appURL,
		last:   &localLast,
		getFn:  canaryGet,
		postFn: canaryPost,
	}
}

func (c *CanaryDetector) Name() string { return "canary" }

func (c *CanaryDetector) checkAndAdvance() (Verdict, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	cur, found, err := c.getFn(c.appURL)
	if err != nil {
		return VerdictUnknown, false, err
	}

	verdict := VerdictClean
	if found {
		if *c.last == 0 {
			*c.last = cur
		} else if cur < *c.last {
			verdict = VerdictRegression
		}
	} else if *c.last > 0 {
		verdict = VerdictRegression
	}

	*c.last++
	if err := c.postFn(c.appURL, *c.last); err != nil {
		*c.last--
		return verdict, false, nil
	}
	return verdict, true, nil
}

func (c *CanaryDetector) Check(_ context.Context) (Verdict, error) {
	verdict, _, err := c.checkAndAdvance()
	return verdict, err
}

func (c *CanaryDetector) OnSnapshotCompleted(_ context.Context) bool {
	verdict, advanced, err := c.checkAndAdvance()
	if err != nil {
		log.Warn().Err(err).Msg("Canary read failed on snapshot completion")
		return false
	}
	if verdict == VerdictRegression {
		stateRegressionRecovery()
	}
	return advanced
}

// NoopDetector disables built-in regression probing when an external controller
// or Kubernetes Operator manages recovery explicitly via gRPC.
type NoopDetector struct{}

func (NoopDetector) Name() string                         { return "none" }
func (NoopDetector) Check(_ context.Context) (Verdict, error) { return VerdictClean, nil }
func (NoopDetector) OnSnapshotCompleted(_ context.Context) bool { return true }

func makeHTTPHealthChecker(healthURL string) func(ctx context.Context) bool {
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
		},
	}
	return func(ctx context.Context) bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
		if err != nil {
			return false
		}
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}
}

// NewRecoveryDetector constructs the configured RecoveryDetector for Monitor.
func NewRecoveryDetector(mode, appURL string) RecoveryDetector {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "k8s":
		inspector, err := NewHTTPK8sPodInspectorFromEnv()
		if err != nil {
			log.Error().Err(err).Msg("Failed to initialize K8s pod inspector; falling back to noop detector")
			return NoopDetector{}
		}
		det := NewK8sPodDetector(
			inspector,
			config.GetNamespace(),
			config.GetServiceName(),
			config.GetTargetContainerName(),
			config.GetTargetLabelSelector(),
		)
		if strings.TrimSpace(appURL) != "" {
			hbPath := strings.TrimLeft(config.GetHeartBeatPath(), "/")
			fullHealthURL := strings.TrimRight(appURL, "/") + "/" + hbPath
			det.healthCheckFn = makeHTTPHealthChecker(fullHealthURL)
		}
		return det
	case "none":
		return NoopDetector{}
	default:
		return &CanaryDetector{
			appURL: appURL,
			last:   &lastCanary,
			getFn:  canaryGet,
			postFn: canaryPost,
		}
	}
}
