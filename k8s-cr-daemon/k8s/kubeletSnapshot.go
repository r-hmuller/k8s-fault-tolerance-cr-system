package k8s

import "time"

type KubeletSnapshot struct {
	Namespace          string
	PodName            string
	PodUID             string
	NodeName           string
	ContainerName      string
	ContainerID        string
	ContainerStartedAt time.Time
	ServiceName        string
	RegistryName       string
	ContainerImage     string
	ContainerImageID   string
	SnapshotGeneration uint64
	LatestRequest      uint64
}
