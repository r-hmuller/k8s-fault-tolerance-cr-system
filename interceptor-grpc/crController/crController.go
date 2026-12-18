package crController

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"interceptor-grpc/config"
	"interceptor-grpc/gate"

	failurepb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/failurepb"
	snapshotpb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
)

var IsRunningPendingRequestQueue atomic.Bool
var IsDoingSnapshot atomic.Bool
var IsPublishingSnapshot atomic.Bool
var IsRestoringSnapshot atomic.Bool
var IsContainerUnavailable atomic.Bool
var InFlightRequests sync.WaitGroup

// TrafficGate coordinates event-driven traffic admission and race-free
// in-flight draining across snapshot and recovery cycles.
var TrafficGate = gate.NewBarrier(isTrafficGateClosed)

func isTrafficGateClosed() bool {
	return IsDoingSnapshot.Load() || IsRestoringSnapshot.Load() || IsContainerUnavailable.Load()
}

// CloseForSnapshot closes the traffic gate under TrafficGate's admission lock
// so no concurrent TryAcquireInFlight can slip past and race with draining.
func CloseForSnapshot() {
	TrafficGate.Mutate(func() {
		IsDoingSnapshot.Store(true)
	})
}

// SetContainerUnavailable updates IsContainerUnavailable under the gate lock
// and wakes any goroutines waiting for the gate to reopen.
func SetContainerUnavailable(unavailable bool) {
	TrafficGate.Mutate(func() {
		IsContainerUnavailable.Store(unavailable)
	})
}

// WaitTrafficGateOpen waits until snapshot/restore/unavailable flags clear,
// waking immediately on gate notifications without a 50ms spin-loop.
func WaitTrafficGateOpen(ctx context.Context, timeout time.Duration) error {
	return TrafficGate.WaitOpen(ctx, timeout)
}

// TryAcquireInFlight atomically verifies the traffic gate is open and admits
// one in-flight request. Returns a release callback and true on success.
func TryAcquireInFlight() (func(), bool) {
	if !TrafficGate.TryAcquire() {
		return nil, false
	}
	InFlightRequests.Add(1)
	return func() {
		InFlightRequests.Done()
		TrafficGate.Release()
	}, true
}

// AcquireInFlightForQueue registers an already-admitted recovery queue item as
// in-flight so snapshot/recovery draining waits for it to complete.
func AcquireInFlightForQueue() func() {
	TrafficGate.AcquireUnconditional()
	InFlightRequests.Add(1)
	return func() {
		InFlightRequests.Done()
		TrafficGate.Release()
	}
}

var activeSnapshotGen atomic.Uint64
var canaryHookRanForCurrent atomic.Bool
var latestSnapshotDigest atomic.Value // stores string

// BeginSnapshot marks the start of a new 2-phase snapshot cycle (freeze + publish)
// identified by generation gen.
func BeginSnapshot(gen uint64) {
	activeSnapshotGen.Store(gen)
	canaryHookRanForCurrent.Store(false)
	IsPublishingSnapshot.Store(true)
}

// GetActiveSnapshotGeneration returns the generation of the snapshot currently in progress.
func GetActiveSnapshotGeneration() uint64 {
	return activeSnapshotGen.Load()
}

// GetLatestSnapshotDigest returns the immutable image digest confirmed by the last
// published checkpoint, or an empty string if none has been reported yet.
func GetLatestSnapshotDigest() string {
	v := latestSnapshotDigest.Load()
	if v == nil {
		return ""
	}
	return v.(string)
}

// ReleaseFreezeGate unblocks client traffic after the CRIU dump finishes (or times out),
// without advancing the durability watermark or releasing the background publish lock.
func ReleaseFreezeGate() {
	TrafficGate.Mutate(func() {
		if IsDoingSnapshot.Swap(false) {
			LastTrafficRelease.Store(time.Now().UnixNano())
		}
	})
}

// ReleaseSnapshotCycle clears both the traffic gate (if still held) and the background
// publish lock so the next snapshot cycle can be scheduled.
func ReleaseSnapshotCycle() {
	ReleaseFreezeGate()
	IsPublishingSnapshot.Store(false)
	canaryHookRanForCurrent.Store(false)
	config.SnapshotLock.Lock()
	config.IsSnapshotBeingTaken = false
	config.SnapshotLock.Unlock()
}

func isStaleGeneration(gen uint64) bool {
	if gen == 0 {
		return false
	}
	active := activeSnapshotGen.Load()
	return active != 0 && gen != active
}

func runCanaryHookOnce() {
	if canaryHookRanForCurrent.Swap(true) {
		return
	}
	if hook := snapshotCompletedHook.Load(); hook != nil {
		(*hook)()
	}
}

// LastTrafficRelease marca (unix nano) o último desbloqueio de tráfego pós-
// snapshot — o início de uma janela de flush de backlog. O heartbeat usa como
// período de graça pra não confundir a sobrecarga do flush com pod morto.
var LastTrafficRelease atomic.Int64

// CanaryVerdictPending é setado quando o gate fecha (possível morte→restore)
// e só é limpo quando o canário completa uma leitura (veredito "limpo" ou
// "regressão+replay"). Enquanto pendente: o gate NÃO reabre e o snapshotter
// NÃO inicia snapshot — força a ordem restore → veredito → [replay] →
// tráfego → snapshot. Sem isso, um snapshot na fresta entre o restore e o
// veredito captura o estado revertido e marca o buffer como Snapshoted sem
// que os writes estejam nele (perda permanente — medido 2x com intervalo 180s).
var CanaryVerdictPending atomic.Bool

// ReprocessCallback is a function type for adding requests back to the queue.
// This callback is set by the interceptor package to avoid circular imports.
// It receives a request COPY: the live *http.Request/ResponseWriter die when
// the original handler returns and must never be stored or replayed.
type ReprocessCallback func(data config.RequestData)

var reprocessCallback ReprocessCallback
var drainConnectionsCallback atomic.Pointer[func()]

// snapshotCompletedHook roda quando um snapshot conclui (Reply "completed"),
// ainda com o tráfego bloqueado. Registrado pelo heartbeat (que importa este
// pacote, então o acoplamento é por callback, como o reprocessCallback).
var snapshotCompletedHook atomic.Pointer[func()]

// RegisterSnapshotCompletedHook registra a função chamada ao concluir um
// snapshot, antes de o tráfego ser liberado. O heartbeat usa para avançar o
// canário de regressão: ver heartbeat.checkCanary.
func RegisterSnapshotCompletedHook(fn func()) {
	snapshotCompletedHook.Store(&fn)
}

// RegisterReprocessCallback allows the interceptor package to register its AddRequestToQueue function
func RegisterReprocessCallback(callback ReprocessCallback) {
	reprocessCallback = callback
}

// RegisterDrainConnectionsCallback registra a função que fecha conexões keep-alive
// antes do checkpoint. Deve ser chamada antes do primeiro snapshot ou StopRequests.
func RegisterDrainConnectionsCallback(fn func()) {
	if fn == nil {
		drainConnectionsCallback.Store(nil)
		return
	}
	drainConnectionsCallback.Store(&fn)
}

// DrainConnections invokes the registered keep-alive connection drain callback,
// ensuring zero open TCP sockets remain toward the backend before a CRIU dump.
func DrainConnections() {
	if fn := drainConnectionsCallback.Load(); fn != nil && *fn != nil {
		(*fn)()
	}
}

type server struct {
	failurepb.UnimplementedFailureServiceServer
	snapshotpb.UnimplementedSnapshotRPCServiceServer
}

func (s *server) StopRequests(_ context.Context, _ *failurepb.RestoreRequest) (*failurepb.RestoreResponse, error) {
	TrafficGate.Mutate(func() {
		IsContainerUnavailable.Store(true)
		IsRestoringSnapshot.Store(true)
	})
	// Aguarda todos os requests em voo terminarem, depois drena o pool de conexões
	// keep-alive. O CRIU requer zero conexões TCP abertas no momento do dump.
	WaitForInFlight(0)
	DrainConnections()
	return &failurepb.RestoreResponse{Message: true}, nil
}

func (s *server) ReprocessRequests(_ context.Context, _ *failurepb.RestoreRequest) (*failurepb.RestoreResponse, error) {
	n := ReplayBufferedRequests()
	log.Info().Int("replayed", n).Msg("ReprocessRequests: buffered requests queued for replay")

	TrafficGate.Mutate(func() {
		IsRestoringSnapshot.Store(false)
		IsContainerUnavailable.Store(false)
	})

	return &failurepb.RestoreResponse{Message: true}, nil
}

// ReplayBufferedRequests re-enfileira (via callback do interceptor) todas as
// requests do buffer ainda não cobertas por um snapshot (Pending/Processed) —
// elas foram perdidas quando o backend restaurou um checkpoint anterior.
// Replay-only: o cliente original já foi respondido (ou desistiu), então o
// resultado é descartado. Cada entrada sai do buffer ao ser re-enfileirada
// (o replay re-registra sob um número novo). Retorna o total enfileirado.
// Chamado pelo gRPC ReprocessRequests e pelo heartbeat ao detectar recuperação.
func ReplayBufferedRequests() int {
	if reprocessCallback == nil {
		log.Warn().Msg("Reprocess callback not registered")
		return 0
	}
	// Take, não Get+Remove: tira as entradas do buffer atomicamente, então dois
	// replays concorrentes (gRPC + heartbeat) nunca enfileiram a mesma request
	// duas vezes e não há um Lock exclusivo por entrada.
	reprocessableRequests := config.TakeReprocessableRequests()
	for _, bufferedReq := range reprocessableRequests {
		reprocessCallback(bufferedReq.Data)
	}
	Metrics.ReplayedRequests.Add(uint64(len(reprocessableRequests)))
	return len(reprocessableRequests)
}

func (s *server) DumpFrozen(_ context.Context, req *snapshotpb.DumpFrozenRequest) (*snapshotpb.AckResponse, error) {
	log.Info().
		Str("status", req.Status).
		Str("service", req.ServiceName).
		Uint64("latestRequest", req.LatestRequest).
		Uint64("generation", req.SnapshotGeneration).
		Int64("freezeDurationMs", req.FreezeDurationMs).
		Msg("Snapshot DumpFrozen received from daemon")

	if isStaleGeneration(req.SnapshotGeneration) {
		Metrics.StaleSnapshotCallbacks.Add(1)
		log.Warn().
			Uint64("received_generation", req.SnapshotGeneration).
			Uint64("active_generation", activeSnapshotGen.Load()).
			Msg("Ignoring stale DumpFrozen callback")
		return &snapshotpb.AckResponse{Response: true, Error: ""}, nil
	}

	if req.Status == "frozen" {
		// Avança o canário com o gate ainda fechado: o .tar em disco capturou
		// o estado antes do avanço, então um restore futuro deste checkpoint
		// será detectado como regressão. O watermark de durabilidade NÃO avança
		// aqui — só quando o artefato for publicado no registry (Reply).
		runCanaryHookOnce()
		Metrics.SnapshotsFrozen.Add(1)
		Metrics.LastFreezeDurationMs.Store(req.FreezeDurationMs)
		ReleaseFreezeGate()
		log.Info().
			Uint64("generation", req.SnapshotGeneration).
			Int64("freezeDurationMs", req.FreezeDurationMs).
			Msg("Dump frozen: traffic unblocked while artifact uploads in background")
	} else {
		Metrics.SnapshotsFailed.Add(1)
		ReleaseSnapshotCycle()
		log.Warn().
			Str("status", req.Status).
			Uint64("generation", req.SnapshotGeneration).
			Msg("Dump freeze failed: buffered requests stay reprocessable")
	}

	return &snapshotpb.AckResponse{Response: true, Error: ""}, nil
}

func (s *server) Reply(_ context.Context, replySnapshot *snapshotpb.ReplySnapshotRequest) (*snapshotpb.AckResponse, error) {
	log.Info().
		Str("status", replySnapshot.SnapshotStatus).
		Str("service", replySnapshot.ServiceName).
		Uint64("latestRequest", replySnapshot.LatestRequest).
		Uint64("generation", replySnapshot.SnapshotGeneration).
		Str("imageDigest", replySnapshot.ImageDigest).
		Msg("Snapshot Reply received from daemon")

	if isStaleGeneration(replySnapshot.SnapshotGeneration) {
		Metrics.StaleSnapshotCallbacks.Add(1)
		log.Warn().
			Uint64("received_generation", replySnapshot.SnapshotGeneration).
			Uint64("active_generation", activeSnapshotGen.Load()).
			Msg("Ignoring stale Reply callback")
		return &snapshotpb.AckResponse{Response: true, Error: ""}, nil
	}

	// Só um snapshot publicado contém as requisições de forma durável. Num
	// "failed", marcá-las como Snapshoted faria o ClearRequestsMap descartá-las,
	// e um restore posterior (de um checkpoint mais antigo) as perderia sem replay.
	if replySnapshot.SnapshotStatus == "completed" || replySnapshot.SnapshotStatus == "published" {
		// No fluxo em 2 fases o hook já rodou em DumpFrozen; para compatibilidade
		// com chamadas legadas de 1 fase (sem DumpFrozen prévio), roda aqui antes
		// de liberar o tráfego.
		runCanaryHookOnce()
		if replySnapshot.ImageDigest != "" {
			latestSnapshotDigest.Store(replySnapshot.ImageDigest)
		}
		if replySnapshot.ArtifactSizeBytes > 0 {
			Metrics.LastArtifactSizeBytes.Store(replySnapshot.ArtifactSizeBytes)
		}
		if replySnapshot.PublishDurationMs > 0 {
			Metrics.LastPublishDurationMs.Store(replySnapshot.PublishDurationMs)
		}
		config.UpdateRequestsToSnapshoted(replySnapshot.LatestRequest)
		Metrics.SnapshotsCompleted.Add(1)
	} else {
		Metrics.SnapshotsFailed.Add(1)
		log.Warn().
			Str("status", replySnapshot.SnapshotStatus).
			Msg("Snapshot not completed: buffered requests stay reprocessable")
	}

	ReleaseSnapshotCycle()

	log.Info().Msg("Snapshot cycle finalized")

	return &snapshotpb.AckResponse{Response: true, Error: ""}, nil
}

func IsUnavailable() bool {
	// When checkpoint is disabled, IsRunningPendingRequestQueue is irrelevant:
	// the queue is only used during checkpoint/restore cycles. Including it here
	// when checkpoint is off causes a feedback loop where concurrent requests
	// pile into the queue faster than it drains (50ms/iteration).
	if !config.GetCheckpointEnabled() {
		return IsContainerUnavailable.Load()
	}
	return IsRunningPendingRequestQueue.Load() || IsDoingSnapshot.Load() || IsRestoringSnapshot.Load() || IsContainerUnavailable.Load()
}

func PodBeganRestarting(w http.ResponseWriter, _ *http.Request) {
	SetContainerUnavailable(true)
	w.WriteHeader(http.StatusNoContent)
}

func PodEndedRestarting(w http.ResponseWriter, _ *http.Request) {
	SetContainerUnavailable(false)
	w.WriteHeader(http.StatusNoContent)
}

func RunGRPCServer() {
	lis, err := net.Listen("tcp", config.GetSelfGrpcUrl())
	if err != nil {
		log.Fatal().Err(err).Str("port", config.GetSelfGrpcUrl()).Msg("Failed to listen on port")
	}

	s := grpc.NewServer()
	failurepb.RegisterFailureServiceServer(s, &server{})
	snapshotpb.RegisterSnapshotRPCServiceServer(s, &server{})
	if err := s.Serve(lis); err != nil {
		log.Fatal().Err(err).Msg("Failed to serve gRPC")
	}
}
