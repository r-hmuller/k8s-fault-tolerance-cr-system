package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/r-hmuller/k8s-cr-operator/pkg/types"
	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// Reconciler reconciles CheckpointWorkload custom resources, autonomously
// coordinating atomic BeginRestore() calls and immutable @sha256 Pod restores.
type Reconciler struct {
	KubeClient    kubernetes.Interface
	DynamicClient dynamic.Interface
	HTTPClient    *http.Client
	// RecreateDelay overrides the default 1500ms delay before creating a
	// replacement Pod (set to a negative value to disable in unit tests).
	RecreateDelay time.Duration
}

func NewReconciler(kubeClient kubernetes.Interface, dynClient dynamic.Interface) *Reconciler {
	return &Reconciler{
		KubeClient:    kubeClient,
		DynamicClient: dynClient,
		HTTPClient: &http.Client{
			Timeout: 15 * time.Second,
		},
		RecreateDelay: 1500 * time.Millisecond,
	}
}

func unstructuredToWorkload(u *unstructured.Unstructured) (*types.CheckpointWorkload, error) {
	raw, err := json.Marshal(u.Object)
	if err != nil {
		return nil, fmt.Errorf("marshal unstructured workload: %w", err)
	}
	var cw types.CheckpointWorkload
	if err := json.Unmarshal(raw, &cw); err != nil {
		return nil, fmt.Errorf("unmarshal CheckpointWorkload: %w", err)
	}
	return &cw, nil
}

func (r *Reconciler) updateStatus(ctx context.Context, u *unstructured.Unstructured, st types.CheckpointWorkloadStatus) error {
	stBytes, err := json.Marshal(st)
	if err != nil {
		return err
	}
	var stMap map[string]interface{}
	if err := json.Unmarshal(stBytes, &stMap); err != nil {
		return err
	}
	updated := u.DeepCopy()
	updated.Object["status"] = stMap
	_, err = r.DynamicClient.Resource(types.GVR).Namespace(u.GetNamespace()).UpdateStatus(ctx, updated, metav1.UpdateOptions{})
	if err != nil {
		// Fallback for fake dynamic clients without status subresource routing.
		if apierrors.IsNotFound(err) {
			_, err = r.DynamicClient.Resource(types.GVR).Namespace(u.GetNamespace()).Update(ctx, updated, metav1.UpdateOptions{})
		}
	}
	return err
}

func (r *Reconciler) callBeginRestore(ctx context.Context, interceptorURL, targetNode string) (types.RestoreReservation, error) {
	reqURL := strings.TrimRight(strings.TrimSpace(interceptorURL), "/") + "/_internal/begin_restore"
	if strings.TrimSpace(targetNode) != "" {
		reqURL += "?node=" + url.QueryEscape(strings.TrimSpace(targetNode))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, nil)
	if err != nil {
		return types.RestoreReservation{}, err
	}
	resp, err := r.HTTPClient.Do(req)
	if err != nil {
		return types.RestoreReservation{}, fmt.Errorf("POST %s: %w", reqURL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return types.RestoreReservation{}, fmt.Errorf("read %s response: %w", reqURL, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return types.RestoreReservation{}, fmt.Errorf("POST %s returned HTTP %d: %s", reqURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var res types.RestoreReservation
	if err := json.Unmarshal(body, &res); err != nil {
		return types.RestoreReservation{}, fmt.Errorf("decode BeginRestore JSON (%s): %w", string(body), err)
	}
	return res, nil
}

func (r *Reconciler) isNodeReady(ctx context.Context, nodeName string) bool {
	if strings.TrimSpace(nodeName) == "" {
		return false
	}
	node, err := r.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return false
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func isOwnedBy(pod *corev1.Pod, cw *types.CheckpointWorkload) bool {
	for _, ref := range pod.OwnerReferences {
		if ref.UID == cw.UID && ref.Kind == types.Kind {
			return true
		}
	}
	return false
}

func isPodReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func isPodDead(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return true
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated != nil {
			return true
		}
	}
	return false
}

const (
	annRestoreGen        = "cr.ufsc.br/restore-gen"
	annUsedCheckpoint    = "cr.ufsc.br/used-checkpoint"
	annRestoreTier       = "cr.ufsc.br/restore-tier"
	annRestoredDigest    = "cr.ufsc.br/restored-digest"
	annRestoredWatermark = "cr.ufsc.br/restored-watermark"
)

func buildPod(cw *types.CheckpointWorkload, podName, image string, pullPolicy corev1.PullPolicy, stripArgs bool, restoreAnns map[string]string) *corev1.Pod {
	tpl := cw.Spec.Template.DeepCopy()
	labels := make(map[string]string, len(tpl.Labels)+1)
	for k, v := range tpl.Labels {
		labels[k] = v
	}
	labels["cr.ufsc.br/workload"] = cw.Name

	annotations := make(map[string]string, len(tpl.Annotations)+len(restoreAnns))
	for k, v := range tpl.Annotations {
		annotations[k] = v
	}
	for k, v := range restoreAnns {
		annotations[k] = v
	}

	spec := tpl.Spec
	spec.RestartPolicy = corev1.RestartPolicyNever

	targetName := cw.Spec.ContainerName
	for i := range spec.Containers {
		if targetName == "" || spec.Containers[i].Name == targetName {
			spec.Containers[i].Image = image
			spec.Containers[i].ImagePullPolicy = pullPolicy
			if stripArgs {
				spec.Containers[i].Command = nil
				spec.Containers[i].Args = nil
			}
			break
		}
	}

	isCtrl := true
	blockDel := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName,
			Namespace:   cw.Namespace,
			Labels:      labels,
			Annotations: annotations,
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion:         types.Group + "/" + types.Version,
					Kind:               types.Kind,
					Name:               cw.Name,
					UID:                cw.UID,
					Controller:         &isCtrl,
					BlockOwnerDeletion: &blockDel,
				},
			},
		},
		Spec: spec,
	}
}

func podContainerImage(pod *corev1.Pod, targetName string) string {
	for _, c := range pod.Spec.Containers {
		if targetName == "" || c.Name == targetName {
			return c.Image
		}
	}
	return ""
}

// Reconcile brings the cluster state in line with a CheckpointWorkload CR.
// Returns requeueAfter > 0 when the caller should re-enqueue the key.
func (r *Reconciler) Reconcile(ctx context.Context, namespace, name string) (time.Duration, error) {
	u, err := r.DynamicClient.Resource(types.GVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}

	cw, err := unstructuredToWorkload(u)
	if err != nil {
		return 0, err
	}

	// Never recreate Pods while the CheckpointWorkload itself is being deleted.
	if cw.DeletionTimestamp != nil {
		return 0, nil
	}

	podList, err := r.KubeClient.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: fmt.Sprintf("cr.ufsc.br/workload=%s", cw.Name),
	})
	if err != nil {
		return 0, err
	}

	var activePod *corev1.Pod
	var deadPods []*corev1.Pod
	var terminatingPods []*corev1.Pod

	for i := range podList.Items {
		p := &podList.Items[i]
		if !isOwnedBy(p, cw) {
			continue
		}
		if p.DeletionTimestamp != nil {
			terminatingPods = append(terminatingPods, p)
			continue
		}
		if isPodDead(p) {
			deadPods = append(deadPods, p)
			continue
		}
		if activePod == nil || p.CreationTimestamp.After(activePod.CreationTimestamp.Time) {
			activePod = p
		}
	}

	// Case 1: Active healthy or pending Pod exists -> sync status (including
	// any restore metadata stamped on the Pod in case a prior UpdateStatus failed).
	if activePod != nil {
		newPhase := cw.Status.Phase
		if isPodReady(activePod) {
			newPhase = "Running"
		} else if newPhase == "" {
			newPhase = "Starting"
		}
		st := cw.Status
		activeNode := activePod.Spec.NodeName
		statusDirty := st.ActivePodUID != string(activePod.UID) || st.ActivePodName != activePod.Name || st.Phase != newPhase || (activeNode != "" && st.LastActiveNode != activeNode)
		st.Phase = newPhase
		st.ActivePodName = activePod.Name
		st.ActivePodUID = string(activePod.UID)
		if activeNode != "" {
			st.LastActiveNode = activeNode
		}
		st.LastError = ""

		if genStr := activePod.Annotations[annRestoreGen]; genStr != "" {
			if podGen, perr := strconv.ParseInt(genStr, 10, 64); perr == nil && podGen > st.RestoreCount {
				st.RestoreCount = podGen
				st.UsedCheckpointOnLastRestore = activePod.Annotations[annUsedCheckpoint] == "true"
				st.LastRestoredTier = activePod.Annotations[annRestoreTier]
				st.LastRestoredDigest = activePod.Annotations[annRestoredDigest]
				if wm, werr := strconv.ParseUint(activePod.Annotations[annRestoredWatermark], 10, 64); werr == nil {
					st.LastRestoredWatermark = wm
				}
				if img := podContainerImage(activePod, cw.Spec.ContainerName); img != "" {
					st.LastRestoredImage = img
				}
				statusDirty = true
			}
		}

		if statusDirty {
			if err := r.updateStatus(ctx, u, st); err != nil {
				return 0, err
			}
		}
		// Garbage-collect any leftover dead pods from earlier generations.
		for _, dp := range deadPods {
			zero := int64(0)
			_ = r.KubeClient.CoreV1().Pods(namespace).Delete(ctx, dp.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
		}
		return 0, nil
	}

	// Case 2: Initial Pod creation (no prior incarnation ever existed).
	if cw.Status.ActivePodUID == "" && len(deadPods) == 0 && len(terminatingPods) == 0 {
		podName := fmt.Sprintf("%s-0", cw.Name)
		pod := buildPod(cw, podName, cw.Spec.BaseImage, corev1.PullIfNotPresent, false, nil)
		created, err := r.KubeClient.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{})
		if err != nil {
			if apierrors.IsAlreadyExists(err) {
				return 500 * time.Millisecond, nil
			}
			return 0, fmt.Errorf("create initial pod %s: %w", podName, err)
		}
		log.Info().
			Str("workload", cw.Name).
			Str("pod", created.Name).
			Str("uid", string(created.UID)).
			Str("image", cw.Spec.BaseImage).
			Msg("Created initial CheckpointWorkload Pod")
		st := cw.Status
		st.Phase = "Starting"
		st.ActivePodName = created.Name
		st.ActivePodUID = string(created.UID)
		st.LastError = ""
		return 0, r.updateStatus(ctx, u, st)
	}

	// Case 3: Failure / Deletion / Eviction detected!
	// Step 3a: Check if the target node is Ready (Tier-1 local NVMe eligible) and
	// atomically reserve the pinned checkpoint & fence late callbacks.
	candidateNode := strings.TrimSpace(cw.Spec.Template.Spec.NodeName)
	if candidateNode == "" {
		candidateNode = strings.TrimSpace(cw.Status.LastActiveNode)
	}
	targetNode := ""
	if candidateNode != "" && r.isNodeReady(ctx, candidateNode) {
		targetNode = candidateNode
	}

	res, err := r.callBeginRestore(ctx, cw.Spec.InterceptorURL, targetNode)
	if err != nil {
		log.Error().Err(err).Str("workload", cw.Name).Msg("BeginRestore call failed; will retry")
		st := cw.Status
		st.Phase = "Restoring"
		st.LastError = err.Error()
		_ = r.updateStatus(ctx, u, st)
		return 1 * time.Second, err
	}

	// Step 3b: Clean up any Failed/Succeeded dead pods first.
	for _, dp := range deadPods {
		zero := int64(0)
		_ = r.KubeClient.CoreV1().Pods(namespace).Delete(ctx, dp.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	}

	// If a Pod is still terminating gracefully, wait briefly while reservation is already pinned.
	if len(terminatingPods) > 0 {
		st := cw.Status
		st.Phase = "Restoring"
		st.LastRestoreReservation = &res
		_ = r.updateStatus(ctx, u, st)
		return 500 * time.Millisecond, nil
	}

	// Optional brief settle delay so worker kubelet releases old container resources.
	delay := r.RecreateDelay
	if cw.Spec.RecreateDelayMs > 0 {
		delay = time.Duration(cw.Spec.RecreateDelayMs) * time.Millisecond
	}
	if delay > 0 {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(delay):
		}
	}

	// Step 3c: Select Tier-1 local NVMe image, Tier-2 immutable @sha256 digest,
	// or base image fallback.
	usedCkpt := false
	chosenImage := cw.Spec.BaseImage
	pullPolicy := corev1.PullIfNotPresent
	stripArgs := false
	tier := res.Tier
	if !res.UseBaseImage && res.Tier == "tier1-local" && res.LocalImage != "" && res.Watermark > 0 {
		usedCkpt = true
		chosenImage = res.LocalImage
		pullPolicy = corev1.PullNever
		stripArgs = cw.Spec.StripArgsOnRestore
	} else if !res.UseBaseImage && res.ImageDigest != "" && res.Watermark > 0 {
		usedCkpt = true
		tier = "tier2-remote"
		chosenImage = fmt.Sprintf("%s@%s", strings.TrimRight(cw.Spec.CheckpointRepo, "/"), res.ImageDigest)
		pullPolicy = corev1.PullAlways
		stripArgs = cw.Spec.StripArgsOnRestore
	} else if tier == "" {
		tier = "base"
	}

	nextGen := cw.Status.RestoreCount + 1
	podName := fmt.Sprintf("%s-%d", cw.Name, nextGen)
	restoreAnns := map[string]string{
		annRestoreGen:        strconv.FormatInt(nextGen, 10),
		annUsedCheckpoint:    strconv.FormatBool(usedCkpt),
		annRestoreTier:       tier,
		annRestoredDigest:    res.ImageDigest,
		annRestoredWatermark: strconv.FormatUint(res.Watermark, 10),
	}
	replacement := buildPod(cw, podName, chosenImage, pullPolicy, stripArgs, restoreAnns)
	if tier == "tier1-local" && res.LocalNode != "" && replacement.Spec.NodeName == "" {
		replacement.Spec.NodeName = res.LocalNode
	}
	created, err := r.KubeClient.CoreV1().Pods(namespace).Create(ctx, replacement, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return 500 * time.Millisecond, nil
		}
		return 0, fmt.Errorf("create replacement pod %s: %w", podName, err)
	}

	log.Info().
		Str("workload", cw.Name).
		Str("pod", created.Name).
		Str("uid", string(created.UID)).
		Bool("used_checkpoint", usedCkpt).
		Str("tier", tier).
		Str("digest", res.ImageDigest).
		Uint64("watermark", res.Watermark).
		Str("image", chosenImage).
		Int64("restore_count", nextGen).
		Msg("Autonomously created replacement Pod from pinned restore reservation")

	st := cw.Status
	st.Phase = "Restoring"
	st.ActivePodName = created.Name
	st.ActivePodUID = string(created.UID)
	st.RestoreCount = nextGen
	st.UsedCheckpointOnLastRestore = usedCkpt
	st.LastRestoredTier = tier
	st.LastRestoredDigest = res.ImageDigest
	st.LastRestoredImage = chosenImage
	st.LastRestoredWatermark = res.Watermark
	st.LastRestoreTime = time.Now().UTC().Format(time.RFC3339Nano)
	st.LastRestoreReservation = &res
	st.LastError = ""
	return 0, r.updateStatus(ctx, u, st)
}
