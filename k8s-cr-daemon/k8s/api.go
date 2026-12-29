package k8s

import (
	"archive/tar"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/r-hmuller/k8s-cr-daemon/config"
	"github.com/r-hmuller/k8s-cr-daemon/entity"
	"github.com/rs/zerolog/log"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type SnapshotResponse struct {
	Items []string `json:"items"`
}

var (
	listNamespacePods = getPods
	tagBaseImage      = func(imageID, targetTag string) ([]byte, error) {
		return exec.Command("buildah", "tag", imageID, targetTag).CombinedOutput()
	}

	k8sClientMu      sync.Mutex
	cachedClientset  kubernetes.Interface
	cachedRestConfig *rest.Config
	buildClientsetFn = buildKubernetesClientset
)

func buildKubernetesClientset() (kubernetes.Interface, *rest.Config, error) {
	kubeconfig := strings.TrimSpace(os.Getenv("CR_DAEMON_KUBECONFIG_PATH"))
	var (
		restCfg *rest.Config
		err     error
	)
	if kubeconfig != "" {
		restCfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		restCfg, err = rest.InClusterConfig()
		if err != nil {
			fallback := filepath.Join(os.Getenv("CR_DAEMON_HOME"), ".kube", "configFromFlags")
			restCfg, err = clientcmd.BuildConfigFromFlags("", fallback)
		}
	}
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build kubernetes config: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create kubernetes clientset: %w", err)
	}
	return clientset, restCfg, nil
}

func getClientset() (kubernetes.Interface, *rest.Config, error) {
	k8sClientMu.Lock()
	defer k8sClientMu.Unlock()
	if cachedClientset != nil {
		return cachedClientset, cachedRestConfig, nil
	}
	cs, cfg, err := buildClientsetFn()
	if err != nil {
		return nil, nil, err
	}
	cachedClientset = cs
	cachedRestConfig = cfg
	return cachedClientset, cachedRestConfig, nil
}

func resetCachedClientset() {
	k8sClientMu.Lock()
	cachedClientset = nil
	cachedRestConfig = nil
	k8sClientMu.Unlock()
}

func selectTargetPod(pods []v1.Pod, serviceName string) (v1.Pod, bool) {
	var fallback *v1.Pod
	for i := range pods {
		pod := &pods[i]
		if serviceName != "" && !strings.Contains(pod.Name, serviceName) {
			continue
		}
		if pod.Status.Phase == v1.PodRunning && pod.DeletionTimestamp == nil {
			return *pod, true
		}
		if fallback == nil {
			fallback = pod
		}
	}
	if fallback != nil {
		return *fallback, true
	}
	return v1.Pod{}, false
}

func selectTargetContainer(pod v1.Pod, requestedContainer string) (v1.Container, error) {
	if len(pod.Spec.Containers) == 0 {
		return v1.Container{}, fmt.Errorf("pod %s has no containers in spec", pod.Name)
	}
	target := strings.TrimSpace(requestedContainer)
	if target == "" {
		target = config.GetDefaultContainerName()
	}
	if target == "" {
		return pod.Spec.Containers[0], nil
	}
	for _, c := range pod.Spec.Containers {
		if c.Name == target {
			return c, nil
		}
	}
	return v1.Container{}, fmt.Errorf("container %q not found in pod %s", target, pod.Name)
}

func resolveRegistryImage(registryServer, registryNamespace, serviceName, tag string) string {
	server := strings.TrimRight(strings.TrimSpace(registryServer), "/")
	ns := strings.Trim(strings.TrimSpace(registryNamespace), "/")
	if strings.TrimSpace(tag) == "" {
		tag = "latest"
	}
	if ns != "" {
		return fmt.Sprintf("%s/%s/%s:%s", server, ns, serviceName, tag)
	}
	return fmt.Sprintf("%s/%s:%s", server, serviceName, tag)
}

func GetPodByName(ctx context.Context, snapshotRequest entity.SnapshotRequest) (KubeletSnapshot, error) {
	labelSelector := strings.TrimSpace(snapshotRequest.LabelSelector)
	if labelSelector == "" {
		labelSelector = config.GetDefaultLabelSelector()
	}

	pods, err := listNamespacePods(ctx, snapshotRequest.Namespace, labelSelector)
	if err != nil {
		return KubeletSnapshot{}, err
	}

	pod, ok := selectTargetPod(pods, snapshotRequest.ServiceName)
	if !ok {
		return KubeletSnapshot{}, fmt.Errorf("pod %s not found", snapshotRequest.ServiceName)
	}

	container, err := selectTargetContainer(pod, snapshotRequest.ContainerName)
	if err != nil {
		return KubeletSnapshot{}, err
	}

	containerName := container.Name
	containerImage := container.Image
	containerImageID := ""
	containerID := ""
	var containerStartedAt time.Time
	restoreTag := config.GetBaseRestoreTag(snapshotRequest.ServiceName)

	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName {
			containerID = strings.TrimPrefix(cs.ContainerID, "cri-o://")
			containerID = strings.TrimPrefix(containerID, "containerd://")
			if cs.State.Running != nil {
				containerStartedAt = cs.State.Running.StartedAt.Time
			}
			if cs.Image != "" {
				containerImage = cs.Image
			}
			containerImageID = strings.TrimPrefix(cs.ImageID, "docker-pullable://")
			if idx := strings.LastIndex(containerImageID, "@"); idx >= 0 {
				containerImageID = containerImageID[idx+1:]
			}
			if id := resolveImageStorageID(cs.Image, cs.ImageID, containerImageID); id != "" {
				containerImageID = id
			}
			// Garante um repoTag estável na imagem-base (alvo do rootfsImageRef)
			// e a pina no storage até o restore. Sem isso, o push do checkpoint
			// pra :latest rouba o único nome da base -> no restore o cri-o não
			// resolve someNameOfTheImage -> ContainerStatus.Image vazio -> pod
			// NotReady. buildah tag é só metadado (compartilha containers/storage
			// com o cri-o), não mexe em layer.
			if containerImageID != "" {
				if out, terr := tagBaseImage(containerImageID, restoreTag); terr != nil {
					log.Warn().Err(terr).Str("id", containerImageID).Str("tag", restoreTag).Str("output", string(out)).Msg("Falha ao taguear imagem-base p/ restore (não-fatal)")
				} else {
					log.Info().Str("id", containerImageID).Str("tag", restoreTag).Msg("Imagem-base tagueada p/ restore")
				}
			}
			break
		}
	}

	return KubeletSnapshot{
		Namespace:          pod.Namespace,
		PodName:            pod.Name,
		PodUID:             string(pod.UID),
		NodeName:           pod.Spec.NodeName,
		ContainerName:      containerName,
		ContainerID:        containerID,
		ContainerStartedAt: containerStartedAt,
		ServiceName:        snapshotRequest.ServiceName,
		RegistryName:       snapshotRequest.RegistryName,
		ContainerImage:     containerImage,
		ContainerImageID:   containerImageID,
		SnapshotGeneration: snapshotRequest.SnapshotGeneration,
		LatestRequest:      snapshotRequest.LatestRequest,
	}, nil
}

func getPods(ctx context.Context, namespace, labelSelector string) ([]v1.Pod, error) {
	clientset, _, err := getClientset()
	if err != nil {
		return nil, err
	}
	pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labelSelector,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list pods in namespace %s: %w", namespace, err)
	}

	return pods.Items, nil
}

func GenerateKubeletSnapshot(ctx context.Context, data KubeletSnapshot) (string, error) {
	if config.GetCheckpointMode() == "runc-predump" {
		return GenerateRuncIncrementalSnapshot(ctx, data)
	}
	kubeletApi := os.Getenv("CR_DAEMON_KUBELET_API")
	ckptTimeout := strings.TrimSpace(os.Getenv("CR_DAEMON_CHECKPOINT_TIMEOUT"))
	if ckptTimeout == "" {
		ckptTimeout = "300"
	}
	url := fmt.Sprintf("https://%s/checkpoint/%s/%s/%s?timeout=%s", kubeletApi, data.Namespace, data.PodName, data.ContainerName, ckptTimeout)

	log.Info().
		Str("namespace", data.Namespace).
		Str("pod", data.PodName).
		Str("container", data.ContainerName).
		Msg("Initiating kubelet checkpoint request")

	kubeletCert := config.GetKubeletCertificate()
	clientTLSCert, err := tls.LoadX509KeyPair(kubeletCert.Cert, kubeletCert.Key)
	if err != nil {
		log.Error().Err(err).
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Msg("Failed to load client TLS certificate")
		return "", fmt.Errorf("failed to load client TLS cert: %w", err)
	}

	certPool, err := x509.SystemCertPool()
	if err != nil {
		log.Error().Err(err).
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Msg("Failed to load system cert pool")
		return "", fmt.Errorf("failed to load system cert pool: %w", err)
	}

	caCertPEM, err := os.ReadFile(kubeletCert.CA)
	if err != nil {
		log.Error().Err(err).
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Msg("Failed to read CA certificate")
		return "", fmt.Errorf("failed to read CA cert: %w", err)
	}
	if ok := certPool.AppendCertsFromPEM(caCertPEM); !ok {
		log.Error().
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Msg("Failed to append CA cert to pool")
		return "", fmt.Errorf("failed to append CA cert to pool")
	}

	tlsConfig := &tls.Config{
		RootCAs:            certPool,
		Certificates:       []tls.Certificate{clientTLSCert},
		InsecureSkipVerify: config.GetKubeletInsecureSkipVerify(),
	}
	tr := &http.Transport{
		TLSClientConfig: tlsConfig,
	}
	client := &http.Client{Transport: tr}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return "", fmt.Errorf("failed to build kubelet checkpoint request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		log.Error().Err(err).
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Str("url", url).
			Msg("Failed to send checkpoint request to kubelet")
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			log.Error().Err(err).Msg("Failed to read response body")
		}
		log.Error().
			Int("status_code", resp.StatusCode).
			Str("namespace", data.Namespace).
			Str("pod", data.PodName).
			Str("response_body", string(body)).
			Msg("Kubelet checkpoint request failed")
		return "", fmt.Errorf("kubelet checkpoint failed with status %d", resp.StatusCode)
	}

	snapshotResponse := &SnapshotResponse{}
	if err := json.NewDecoder(resp.Body).Decode(snapshotResponse); err != nil {
		return "", fmt.Errorf("failed to decode kubelet checkpoint response: %w", err)
	}
	if len(snapshotResponse.Items) == 0 || snapshotResponse.Items[0] == "" {
		return "", fmt.Errorf("kubelet checkpoint response returned no checkpoint file")
	}

	log.Info().
		Str("namespace", data.Namespace).
		Str("pod", data.PodName).
		Str("snapshot_file", snapshotResponse.Items[0]).
		Msg("Kubelet checkpoint created successfully")

	return snapshotResponse.Items[0], nil
}

func patchConfigDumpBytes(data []byte, imageName, imageID string) ([]byte, error) {
	var cfg map[string]interface{}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config.dump: %w", err)
	}

	cfg["rootfsImage"] = imageName
	cfg["rootfsImageName"] = imageName
	if imageID != "" {
		cfg["rootfsImageRef"] = imageID
	}
	cfg["image"] = map[string]interface{}{"image": imageName}

	modifiedData, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize config.dump: %w", err)
	}
	return modifiedData, nil
}

func injectImageNameIntoCheckpoint(checkpointPath, imageName, imageID string) error {
	origFile, err := os.Open(checkpointPath)
	if err != nil {
		return fmt.Errorf("failed to open checkpoint: %w", err)
	}

	dir := filepath.Dir(checkpointPath)
	tmpFile, err := os.CreateTemp(dir, "checkpoint-modified-*")
	if err != nil {
		origFile.Close()
		return fmt.Errorf("failed to create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()

	tr := tar.NewReader(origFile)
	tw := tar.NewWriter(tmpFile)
	modified := false

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			origFile.Close()
			tmpFile.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("failed to read tar: %w", err)
		}

		name := strings.TrimPrefix(hdr.Name, "./")

		if name == "config.dump" {
			data, err := io.ReadAll(tr)
			if err != nil {
				origFile.Close()
				tmpFile.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("failed to read config.dump: %w", err)
			}

			modifiedData, err := patchConfigDumpBytes(data, imageName, imageID)
			if err != nil {
				origFile.Close()
				tmpFile.Close()
				os.Remove(tmpPath)
				return err
			}

			hdr.Size = int64(len(modifiedData))
			if err := tw.WriteHeader(hdr); err != nil {
				origFile.Close()
				tmpFile.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("failed to write tar header: %w", err)
			}
			if _, err := tw.Write(modifiedData); err != nil {
				origFile.Close()
				tmpFile.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("failed to write config.dump: %w", err)
			}
			modified = true
		} else {
			if err := tw.WriteHeader(hdr); err != nil {
				origFile.Close()
				tmpFile.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("failed to write tar header: %w", err)
			}
			if _, err := io.Copy(tw, tr); err != nil {
				origFile.Close()
				tmpFile.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("failed to copy tar entry: %w", err)
			}
		}
	}

	if err := tw.Close(); err != nil {
		origFile.Close()
		tmpFile.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("failed to close tar writer: %w", err)
	}

	origFile.Close()
	tmpFile.Close()

	if !modified {
		os.Remove(tmpPath)
		return fmt.Errorf("config.dump not found in checkpoint tar")
	}

	if err := os.Rename(tmpPath, checkpointPath); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to replace checkpoint: %w", err)
	}

	return nil
}

// GenerateOCIImageFromSnapshotFile publica o checkpoint CRIU diretamente no
// registry OCI via streaming HTTP (Nível 2 — zero buildah, zero escrita extra em disco).
func GenerateOCIImageFromSnapshotFile(ctx context.Context, snapshot string, data KubeletSnapshot) (string, error) {
	digest, _, err := GenerateOCIImageFromSnapshotFileWithSize(ctx, snapshot, data)
	return digest, err
}

// GenerateOCIImageFromSnapshotFileWithSize publica o checkpoint CRIU no registry OCI
// e retorna também o tamanho real em bytes da camada OCI enviada (importante no modo
// runc-predump, onde o tamanho achatado difere do delta local em dump-NNN).
func GenerateOCIImageFromSnapshotFileWithSize(ctx context.Context, snapshot string, data KubeletSnapshot) (string, int64, error) {
	if IsRuncChainPath(snapshot) {
		return publishRuncIncrementalStreamingOCI(ctx, runcDirFromPath(snapshot), data)
	}
	digest, err := publishCheckpointStreamingOCI(ctx, snapshot, data)
	return digest, 0, err
}
