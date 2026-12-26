package snapshot

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"

	pb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"

	"github.com/r-hmuller/k8s-cr-daemon/config"
	"github.com/r-hmuller/k8s-cr-daemon/entity"
	"github.com/r-hmuller/k8s-cr-daemon/k8s"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type snapshotOps struct {
	getPod             func(ctx context.Context, req entity.SnapshotRequest) (k8s.KubeletSnapshot, error)
	createDump         func(ctx context.Context, data k8s.KubeletSnapshot) (string, error)
	statFileSize       func(path string) int64
	publishOCI         func(ctx context.Context, snapshotPath string, data k8s.KubeletSnapshot) (string, error)
	publishOCIWithSize func(ctx context.Context, snapshotPath string, data k8s.KubeletSnapshot) (string, int64, error)
	removeFile         func(path string)
	shouldSendReply    func() bool
	sendDumpFrozen     func(ctx context.Context, req entity.SnapshotRequest, status string, freezeDurationMs int64)
	sendCompleteReply  func(ctx context.Context, req entity.SnapshotRequest, status string, imageDigest string, artifactSizeBytes int64, publishDurationMs int64)
}

var defaultOps = snapshotOps{
	getPod:             k8s.GetPodByName,
	createDump:         k8s.GenerateKubeletSnapshot,
	statFileSize:       getCheckpointFileSize,
	publishOCI:         k8s.GenerateOCIImageFromSnapshotFile,
	publishOCIWithSize: k8s.GenerateOCIImageFromSnapshotFileWithSize,
	removeFile:         removeCheckpointFile,
	shouldSendReply:    config.SendReplyMessage,
	sendDumpFrozen:     sendDumpFrozenMessage,
	sendCompleteReply:  sendCompleteMessage,
}

var (
	inFlightMu   sync.Mutex
	inFlightPods = make(map[string]struct{})
)

func acquirePodSlot(namespace, service string) bool {
	key := namespace + "/" + service
	inFlightMu.Lock()
	defer inFlightMu.Unlock()
	if _, exists := inFlightPods[key]; exists {
		return false
	}
	inFlightPods[key] = struct{}{}
	return true
}

func releasePodSlot(namespace, service string) {
	key := namespace + "/" + service
	inFlightMu.Lock()
	delete(inFlightPods, key)
	inFlightMu.Unlock()
}

func GenerateSnapshot(ctx context.Context, wg *sync.WaitGroup, snapshotRequest <-chan entity.SnapshotRequest) {
	for i := range snapshotRequest {
		wg.Add(1)
		go executeSnapshot(ctx, wg, i)
	}
	wg.Done()
}

func executeSnapshot(ctx context.Context, wg *sync.WaitGroup, snapshotRequest entity.SnapshotRequest) {
	defer wg.Done()
	executeSnapshotWithOps(ctx, snapshotRequest, defaultOps)
}

func executeSnapshotWithOps(ctx context.Context, snapshotRequest entity.SnapshotRequest, ops snapshotOps) {
	if !acquirePodSlot(snapshotRequest.Namespace, snapshotRequest.ServiceName) {
		log.Warn().
			Str("namespace", snapshotRequest.Namespace).
			Str("service", snapshotRequest.ServiceName).
			Uint64("generation", snapshotRequest.SnapshotGeneration).
			Msg("Snapshot already in progress for target service, rejecting concurrent request")
		if ops.shouldSendReply() {
			ops.sendDumpFrozen(ctx, snapshotRequest, "failed", 0)
		}
		return
	}
	defer releasePodSlot(snapshotRequest.Namespace, snapshotRequest.ServiceName)

	log.Info().
		Str("namespace", snapshotRequest.Namespace).
		Str("service", snapshotRequest.ServiceName).
		Str("registry", snapshotRequest.RegistryName).
		Uint64("generation", snapshotRequest.SnapshotGeneration).
		Msg("Processing snapshot request")

	startTime := time.Now()

	kubeletSnapshot, err := ops.getPod(ctx, snapshotRequest)
	if err != nil {
		log.Error().Err(err).
			Str("namespace", snapshotRequest.Namespace).
			Str("service", snapshotRequest.ServiceName).
			Msg("Failed to find pod")
		if ops.shouldSendReply() {
			ops.sendDumpFrozen(ctx, snapshotRequest, "failed", 0)
		}
		return
	}

	log.Info().
		Str("namespace", kubeletSnapshot.Namespace).
		Str("pod", kubeletSnapshot.PodName).
		Str("container", kubeletSnapshot.ContainerName).
		Msg("Pod found for snapshot")

	freezeStart := time.Now()
	snapshotFilePath, err := ops.createDump(ctx, kubeletSnapshot)
	freezeDurationMs := time.Since(freezeStart).Milliseconds()
	if err != nil {
		log.Error().Err(err).
			Str("namespace", kubeletSnapshot.Namespace).
			Str("pod", kubeletSnapshot.PodName).
			Int64("freeze_duration_ms", freezeDurationMs).
			Msg("Failed to generate kubelet snapshot")
		if ops.shouldSendReply() {
			ops.sendDumpFrozen(ctx, snapshotRequest, "failed", freezeDurationMs)
		}
		return
	}

	// Fase 1 concluída: o CRIU já gravou o .tar em disco e descongelou o
	// contêiner. Libera o tráfego imediatamente no interceptor enquanto o
	// empacotamento OCI e o push acontecem em segundo plano.
	if ops.shouldSendReply() {
		ops.sendDumpFrozen(ctx, snapshotRequest, "frozen", freezeDurationMs)
	}

	var artifactSizeBytes int64
	if ops.statFileSize != nil {
		artifactSizeBytes = ops.statFileSize(snapshotFilePath)
	}

	publishStart := time.Now()
	var digest string
	var publishedBytes int64
	if ops.publishOCIWithSize != nil {
		digest, publishedBytes, err = ops.publishOCIWithSize(ctx, snapshotFilePath, kubeletSnapshot)
	} else {
		digest, err = ops.publishOCI(ctx, snapshotFilePath, kubeletSnapshot)
	}
	if publishedBytes > 0 {
		artifactSizeBytes = publishedBytes
	}
	publishDurationMs := time.Since(publishStart).Milliseconds()
	if err != nil {
		log.Error().Err(err).
			Str("namespace", kubeletSnapshot.Namespace).
			Str("pod", kubeletSnapshot.PodName).
			Str("service", snapshotRequest.ServiceName).
			Int64("artifact_size_bytes", artifactSizeBytes).
			Int64("publish_duration_ms", publishDurationMs).
			Msg("Failed to generate OCI image from snapshot file")
		// O tar não tem mais uso (o próximo intervalo gera um novo): sem esta
		// remoção, builds/pushes falhando em série (ex.: registry cheio)
		// acumulam tars de centenas de MB em /var/lib/kubelet/checkpoints até
		// derrubar o worker em DiskPressure (medido: 35 tars = 20GB).
		ops.removeFile(snapshotFilePath)
		if ops.shouldSendReply() {
			ops.sendCompleteReply(ctx, snapshotRequest, "failed", "", artifactSizeBytes, publishDurationMs)
		}
		return
	}

	ops.removeFile(snapshotFilePath)

	log.Info().
		Str("namespace", snapshotRequest.Namespace).
		Str("service", snapshotRequest.ServiceName).
		Uint64("generation", snapshotRequest.SnapshotGeneration).
		Int64("freeze_duration_ms", freezeDurationMs).
		Int64("publish_duration_ms", publishDurationMs).
		Int64("artifact_size_bytes", artifactSizeBytes).
		Str("image_digest", digest).
		Str("duration", time.Since(startTime).String()).
		Msg("Snapshot request completed successfully")

	// Fase 2 concluída: artefato durável no registry; o interceptor pode
	// avançar o watermark e registrar o digest imutável.
	if ops.shouldSendReply() {
		ops.sendCompleteReply(ctx, snapshotRequest, "completed", digest, artifactSizeBytes, publishDurationMs)
	}
}

func getCheckpointFileSize(path string) int64 {
	if k8s.IsRuncChainPath(path) {
		dir := strings.TrimPrefix(path, "runc-chain:")
		var total int64
		if entries, err := os.ReadDir(dir); err == nil {
			for _, e := range entries {
				if fi, err := e.Info(); err == nil && fi.Mode().IsRegular() {
					total += fi.Size()
				}
			}
		}
		return total
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}

func removeCheckpointFile(path string) {
	if k8s.IsRuncChainPath(path) {
		// Retain incremental chain directories on NVMe so the next checkpoint
		// generation can reference --parent-path; stale container chains are
		// purged automatically when a new ContainerID starts.
		log.Info().
			Str("snapshot_dir", path).
			Msg("Retaining incremental runc chain directory for next generation")
		return
	}
	if err := os.Remove(path); err != nil {
		log.Warn().Err(err).
			Str("snapshot_file", path).
			Msg("Failed to delete kubelet checkpoint file")
	} else {
		log.Info().
			Str("snapshot_file", path).
			Msg("Kubelet checkpoint file deleted")
	}
}

func sendDumpFrozenMessage(ctx context.Context, snapshot entity.SnapshotRequest, status string, freezeDurationMs int64) {
	maxRetries := 5
	baseRetryDelay := time.Second

	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := trySendDumpFrozenMessage(ctx, snapshot, status, freezeDurationMs)
		if err == nil {
			return
		}

		log.Warn().Err(err).
			Int("attempt", attempt).
			Int("maxRetries", maxRetries).
			Str("service", snapshot.ServiceName).
			Msg("Failed to send DumpFrozen notification, retrying...")

		if attempt < maxRetries {
			retryDelay := baseRetryDelay * time.Duration(1<<(attempt-1))
			time.Sleep(retryDelay)
		}
	}

	log.Error().
		Str("service", snapshot.ServiceName).
		Str("status", status).
		Msg("Failed to send DumpFrozen notification after all retries")
}

func trySendDumpFrozenMessage(ctx context.Context, snapshot entity.SnapshotRequest, status string, freezeDurationMs int64) error {
	replyTarget := os.Getenv("CR_DAEMON_REPLY_TARGET")

	connCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(replyTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewSnapshotRPCServiceClient(conn)
	reply, err := client.DumpFrozen(connCtx, &pb.DumpFrozenRequest{
		Namespace:          snapshot.Namespace,
		ServiceName:        snapshot.ServiceName,
		RegistryName:       snapshot.RegistryName,
		Status:             status,
		LatestRequest:      snapshot.LatestRequest,
		SnapshotGeneration: snapshot.SnapshotGeneration,
		FreezeDurationMs:   freezeDurationMs,
	})
	if err != nil {
		return err
	}

	log.Info().
		Str("service", snapshot.ServiceName).
		Str("status", status).
		Uint64("generation", snapshot.SnapshotGeneration).
		Int64("freeze_duration_ms", freezeDurationMs).
		Bool("ack", reply.Response).
		Msg("DumpFrozen notification sent")

	return nil
}

func sendCompleteMessage(ctx context.Context, snapshot entity.SnapshotRequest, status string, imageDigest string, artifactSizeBytes int64, publishDurationMs int64) {
	maxRetries := 5
	baseRetryDelay := time.Second

	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := trySendCompleteMessage(ctx, snapshot, status, imageDigest, artifactSizeBytes, publishDurationMs)
		if err == nil {
			return
		}

		log.Warn().Err(err).
			Int("attempt", attempt).
			Int("maxRetries", maxRetries).
			Str("service", snapshot.ServiceName).
			Msg("Failed to send snapshot reply, retrying...")

		if attempt < maxRetries {
			// Exponential backoff: 1s, 2s, 4s, 8s
			retryDelay := baseRetryDelay * time.Duration(1<<(attempt-1))
			time.Sleep(retryDelay)
		}
	}

	log.Error().
		Str("service", snapshot.ServiceName).
		Str("status", status).
		Msg("Failed to send snapshot reply after all retries - interceptor may be stuck")
}

func trySendCompleteMessage(ctx context.Context, snapshot entity.SnapshotRequest, status string, imageDigest string, artifactSizeBytes int64, publishDurationMs int64) error {
	replyTarget := os.Getenv("CR_DAEMON_REPLY_TARGET")

	// Create connection with timeout
	connCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(replyTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Error().Err(err).
			Str("target", replyTarget).
			Str("service", snapshot.ServiceName).
			Msg("Failed to connect to reply target")
		return err
	}
	defer conn.Close()

	client := pb.NewSnapshotRPCServiceClient(conn)
	reply, err := client.Reply(connCtx, &pb.ReplySnapshotRequest{
		Namespace:          snapshot.Namespace,
		ServiceName:        snapshot.ServiceName,
		RegistryName:       snapshot.RegistryName,
		SnapshotStatus:     status,
		LatestRequest:      snapshot.LatestRequest,
		SnapshotGeneration: snapshot.SnapshotGeneration,
		ImageDigest:        imageDigest,
		ArtifactSizeBytes:  artifactSizeBytes,
		PublishDurationMs:  publishDurationMs,
	})
	if err != nil {
		log.Error().Err(err).
			Str("target", replyTarget).
			Str("service", snapshot.ServiceName).
			Msg("Failed to send snapshot reply")
		return err
	}

	log.Info().
		Str("service", snapshot.ServiceName).
		Str("status", status).
		Uint64("generation", snapshot.SnapshotGeneration).
		Str("image_digest", imageDigest).
		Int64("artifact_size_bytes", artifactSizeBytes).
		Int64("publish_duration_ms", publishDurationMs).
		Bool("ack", reply.Response).
		Msg("Snapshot reply sent")

	return nil
}
