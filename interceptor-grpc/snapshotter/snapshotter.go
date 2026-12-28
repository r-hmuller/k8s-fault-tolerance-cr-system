package snapshotter

import (
	"context"
	"interceptor-grpc/config"
	"interceptor-grpc/crController"
	"interceptor-grpc/interceptor"
	protos "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Espera máxima pela drenagem da fila de recuperação antes de um snapshot.
// Snapshot no meio da drenagem empilha bloqueio sobre o backlog do replay e
// estica a janela efetiva de recuperação; melhor esperar a fila zerar —
// mas com teto, pra cadência e durabilidade não ficarem reféns da fila.
var maxQueueWait = 2 * time.Minute
var queuePollInterval = 2 * time.Second

var snapshotStartTime time.Time
var freezeTimeout = 2 * time.Minute
var replyTimeout = 5 * time.Minute

var createSnapshotRPC = sendCreateSnapshotRPC

// snapshotGeneration identifies which snapshot a safety-net goroutine was armed for.
// Without it, the goroutine from snapshot N (sleeping replyTimeout, which can coincide
// with the checkpoint interval) wakes up exactly when snapshot N+1 starts, sees the
// global IsDoingSnapshot flag set and releases N+1's locks, unblocking traffic while
// the daemon is still dumping/pushing.
var snapshotGeneration atomic.Uint64

func GenerateSnapshots(ctx context.Context) {
	tick := time.Tick(time.Duration(config.GetCheckpointInterval()) * time.Second)
	maxSnapshotDuration := 5 * time.Minute
	for range tick {
		// NUNCA snapshotar com o gate fechado (outage/recuperação em curso):
		// um checkpoint entre o restore e o replay captura o estado REVERTIDO
		// e marca o buffer como Snapshoted sem que os writes estejam nele —
		// perda permanente (medido no v5, quando a detecção do canário atrasou).
		if crController.IsContainerUnavailable.Load() {
			log.Warn().Msg("Snapshot skipped: container unavailable (outage/recovery in progress)")
			continue
		}
		if crController.CanaryVerdictPending.Load() {
			// Houve fechamento de gate (possível restore) e o canário ainda não
			// deu veredito: snapshotar agora poderia capturar estado revertido
			// e lavar o buffer (writes perdidos). Espera o veredito.
			log.Warn().Msg("Snapshot skipped: canary verdict pending after gate closure")
			continue
		}

		// Lock before checking to prevent race condition
		config.SnapshotLock.Lock()
		if config.IsSnapshotBeingTaken {
			elapsed := time.Since(snapshotStartTime)
			if elapsed > maxSnapshotDuration {
				config.SnapshotLock.Unlock()
				log.Warn().
					Dur("elapsed", elapsed).
					Dur("max_duration", maxSnapshotDuration).
					Msg("Snapshot has been in progress for too long, forcing lock release")
				releaseSnapshotLocks()
				continue
			}
			config.SnapshotLock.Unlock()
			continue
		}
		config.IsSnapshotBeingTaken = true
		snapshotStartTime = time.Now()
		gen := snapshotGeneration.Add(1)
		crController.BeginSnapshot(gen)
		config.SnapshotLock.Unlock()

		if waited := waitRecoveryQueueDrain(); waited > 0 {
			log.Info().Dur("waited", waited).Msg("Snapshot deferred until recovery queue drained")
		}

		log.Info().Uint64("generation", gen).Msg("Starting snapshot")
		generateSnapshot(ctx, gen)
	}
}

// waitRecoveryQueueDrain segura o início do snapshot enquanto a fila de
// recuperação (replay pós-restore) ainda tem itens, até maxQueueWait.
// Retorna quanto tempo esperou.
func waitRecoveryQueueDrain() time.Duration {
	start := time.Now()
	for interceptor.QueueLength.Load() > 0 && time.Since(start) < maxQueueWait {
		time.Sleep(queuePollInterval)
	}
	return time.Since(start).Round(time.Second)
}

// releaseSnapshotLocks releases all snapshot-related locks in case of failure
func releaseSnapshotLocks() {
	crController.ReleaseSnapshotCycle()
}

func generateSnapshot(ctx context.Context, gen uint64) {
	// Block new requests atomically under TrafficGate's admission lock so no
	// concurrent handler can slip past and race with in-flight draining.
	crController.CloseForSnapshot()
	log.Info().Uint64("generation", gen).Msg("Snapshot started: blocking new requests")

	maxWaitTime := time.Duration(config.GetSnapshotDrainTimeout()) * time.Second
	if crController.WaitForInFlight(maxWaitTime) {
		log.Info().Dur("drain_timeout", maxWaitTime).Msg("All in-flight requests drained")
	} else {
		log.Warn().Dur("drain_timeout", maxWaitTime).Msg("Timeout waiting for in-flight requests, proceeding with snapshot")
	}

	// Close idle keep-alive sockets toward the backend: CRIU requires zero open
	// TCP connections on the target container at dump time.
	crController.DrainConnections()

	snapshotRequest := &protos.CreateSnapshotRequest{
		ServiceName:        config.GetServiceName(),
		RegistryName:       config.GetRegistryName(),
		Namespace:          config.GetNamespace(),
		LatestRequest:      config.GetLatestRequestNumber(),
		SnapshotGeneration: gen,
		ContainerName:      config.GetTargetContainerName(),
		LabelSelector:      config.GetTargetLabelSelector(),
	}
	// Mark the frozen watermark boundary before starting the 2-phase dump so
	// any request still in flight after drain timeout that finishes between
	// DumpFrozen and async Reply is tagged late across this snapshot's commit.
	config.SetPendingSnapshotWatermark(snapshotRequest.LatestRequest)

	log.Info().
		Str("service", snapshotRequest.ServiceName).
		Str("namespace", snapshotRequest.Namespace).
		Uint64("latestRequest", snapshotRequest.LatestRequest).
		Uint64("generation", gen).
		Msg("Sending snapshot request to daemon")

	response, err := createSnapshotRPC(ctx, snapshotRequest)
	if err != nil {
		log.Err(err).Msg("Failed to send snapshot request")
		releaseSnapshotLocks()
		return
	}
	if response.GetResponse() != true {
		log.Error().Str("error", response.GetError()).Msg("Daemon rejected snapshot request")
		releaseSnapshotLocks()
		return
	}

	log.Info().Uint64("generation", gen).Msg("Snapshot request accepted by daemon, waiting for DumpFrozen and Reply")

	// Safety net (fase 1): libera o gate de tráfego se DumpFrozen não chegar a tempo.
	ft := freezeTimeout
	go func(d time.Duration) {
		time.Sleep(d)
		if crController.IsDoingSnapshot.Load() && snapshotGeneration.Load() == gen {
			log.Warn().
				Dur("timeout", d).
				Uint64("generation", gen).
				Msg("DumpFrozen() not received in time, releasing traffic gate")
			crController.ReleaseFreezeGate()
		}
	}(ft)

	// Safety net (fase 2): libera o ciclo inteiro se Reply() não chegar a tempo,
	// sem avançar o watermark de durabilidade.
	rt := replyTimeout
	go func(d time.Duration) {
		time.Sleep(d)
		if crController.IsPublishingSnapshot.Load() && snapshotGeneration.Load() == gen {
			log.Warn().
				Dur("timeout", d).
				Uint64("generation", gen).
				Msg("Reply() not received in time, forcing snapshot cycle release")
			releaseSnapshotLocks()
		}
	}(rt)
}

func sendCreateSnapshotRPC(ctx context.Context, snapshotRequest *protos.CreateSnapshotRequest) (*protos.AckResponse, error) {
	connCtx, connCancel := context.WithTimeout(ctx, 10*time.Second)
	defer connCancel()

	conn, err := grpc.NewClient(config.GetDaemonGrpcUrl(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	c := protos.NewSnapshotRPCServiceClient(conn)
	return c.Create(connCtx, snapshotRequest)
}
