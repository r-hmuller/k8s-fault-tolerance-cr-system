package types

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	Group   = "cr.ufsc.br"
	Version = "v1alpha1"
	Kind    = "CheckpointWorkload"
	Plural  = "checkpointworkloads"
)

var GVR = schema.GroupVersionResource{
	Group:    Group,
	Version:  Version,
	Resource: Plural,
}

var GVK = schema.GroupVersionKind{
	Group:   Group,
	Version: Version,
	Kind:    Kind,
}

// RestoreReservation matches the JSON returned by interceptor-grpc's
// POST /_internal/begin_restore endpoint.
type RestoreReservation struct {
	Active       bool   `json:"active"`
	RestoreID    uint64 `json:"restore_id"`
	ImageDigest  string `json:"image_digest"`
	Watermark    uint64 `json:"watermark"`
	Generation   uint64 `json:"generation"`
	UseBaseImage bool   `json:"use_base_image"`
	LocalImage   string `json:"local_image,omitempty"`
	LocalNode    string `json:"local_node,omitempty"`
	Tier         string `json:"tier,omitempty"`
}

// CheckpointWorkloadSpec defines the desired state of a checkpoint-protected
// stateful Pod managed by k8s-cr-operator.
type CheckpointWorkloadSpec struct {
	// BaseImage is used on initial start and when no committed checkpoint exists.
	BaseImage string `json:"baseImage"`
	// CheckpointRepo is the OCI repository (e.g. 10.10.1.20:5000/llama-server)
	// combined with @sha256:... on checkpoint restore.
	CheckpointRepo string `json:"checkpointRepo"`
	// InterceptorURL is the base HTTP URL of interceptor-grpc (e.g. http://10.10.1.10:30080).
	InterceptorURL string `json:"interceptorURL"`
	// ContainerName identifies the container in Template whose image is swapped on restore.
	ContainerName string `json:"containerName"`
	// StripArgsOnRestore clears command/args when restoring from an OCI checkpoint image,
	// since CRI-O restores the frozen process arguments from CRIU metadata.
	StripArgsOnRestore bool `json:"stripArgsOnRestore,omitempty"`
	// RecreateDelayMs is an optional brief delay (default 1500 ms) between deleting/observing
	// a vanished Pod and creating the replacement Pod so the node runtime finishes releasing resources.
	RecreateDelayMs int `json:"recreateDelayMs,omitempty"`
	// Template defines the Pod specification (labels, nodeName, runtimeClassName, containers, volumes).
	Template corev1.PodTemplateSpec `json:"template"`
}

// CheckpointWorkloadStatus records the observed lifecycle and latest recovery metadata.
type CheckpointWorkloadStatus struct {
	Phase                       string              `json:"phase,omitempty"`
	ActivePodName               string              `json:"activePodName,omitempty"`
	ActivePodUID                string              `json:"activePodUID,omitempty"`
	LastActiveNode              string              `json:"lastActiveNode,omitempty"`
	RestoreCount                int64               `json:"restoreCount,omitempty"`
	UsedCheckpointOnLastRestore bool                `json:"usedCheckpointOnLastRestore,omitempty"`
	LastRestoredTier            string              `json:"lastRestoredTier,omitempty"`
	LastRestoredDigest          string              `json:"lastRestoredDigest,omitempty"`
	LastRestoredImage           string              `json:"lastRestoredImage,omitempty"`
	LastRestoredWatermark       uint64              `json:"lastRestoredWatermark,omitempty"`
	LastRestoreTime             string              `json:"lastRestoreTime,omitempty"`
	LastRestoreReservation      *RestoreReservation `json:"lastRestoreReservation,omitempty"`
	LastError                   string              `json:"lastError,omitempty"`
}

// CheckpointWorkload is the typed Go view of the CheckpointWorkload CRD.
type CheckpointWorkload struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              CheckpointWorkloadSpec   `json:"spec"`
	Status            CheckpointWorkloadStatus `json:"status,omitempty"`
}
