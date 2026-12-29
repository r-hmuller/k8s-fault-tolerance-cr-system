package crController

import (
	"context"
	"encoding/json"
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
// inFlightTracker delegates legacy WaitGroup-style Add/Done/Wait calls to
// TrafficGate so WaitForInFlight never triggers sync.WaitGroup's Add/Wait reuse
// panic after a drain timeout.
type inFlightTracker struct{}

func (inFlightTracker) Add(delta int) {
	for i := 0; i < delta; i++ {
		TrafficGate.AcquireUnconditional()
	}
}

func (inFlightTracker) Done() {
	TrafficGate.Release()
}

func (inFlightTracker) Wait() {
	TrafficGate.WaitDrained(0)
}

var InFlightRequests inFlightTracker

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
// When transitioning to unavailable=true after at least one committed snapshot,
// it locks in a restore reservation so late async Reply callbacks cannot advance
// the replay cut. When transitioning back to unavailable=false (e.g., initial
// startup probe recovery or after stateRegressionRecovery), any lingering
// reservation is cleared so subsequent snapshots commit normally.
func SetContainerUnavailable(unavailable bool) {
	if unavailable {
		if GetLatestSnapshotDigest() != "" || GetLatestLocalImage() != "" || config.GetSnapshotWatermark() > 0 {
			ensureRestoreReservationLocked(false, "")
		}
	} else {
		clearRestoreReservationLocked()
	}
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
	return func() {
		TrafficGate.Release()
	}, true
}

// AcquireInFlightForQueue registers an already-admitted recovery queue item as
// in-flight so snapshot/recovery draining waits for it to complete.
func AcquireInFlightForQueue() func() {
	TrafficGate.AcquireUnconditional()
	return func() {
		TrafficGate.Release()
	}
}

var activeSnapshotGen atomic.Uint64
var canaryHookRanForCurrent atomic.Bool
var latestSnapshotDigest atomic.Value // stores string

// RestoreReservation pins an immutable checkpoint (digest/local image, watermark,
// generation, tier) chosen at the start of recovery so that an in-flight async
// Reply or CommitLocal from a newer pre-crash snapshot can never advance the
// replay cut or trigger buffer GC.
type RestoreReservation struct {
	Active          bool   `json:"active"`
	RestoreID       uint64 `json:"restore_id"`
	ImageDigest     string `json:"image_digest"`
	Watermark       uint64 `json:"watermark"`
	Generation      uint64 `json:"generation"`
	UseBaseImage    bool   `json:"use_base_image"`
	LocalImage      string `json:"local_image,omitempty"`
	LocalNode       string `json:"local_node,omitempty"`
	Tier            string `json:"tier,omitempty"`
	operatorClaimed bool
}

// LocalCommitRequest is posted by k8s-cr-daemon to POST /_internal/commit_local
// when a Tier-1 local NVMe OCI checkpoint image is committed in containers-storage.
type LocalCommitRequest struct {
	Generation       uint64 `json:"generation"`
	Watermark        uint64 `json:"watermark"`
	LocalImage       string `json:"local_image"`
	LocalNode        string `json:"local_node"`
	CommitDurationMs int64  `json:"commit_duration_ms"`
}

var (
	restoreMu          sync.Mutex
	restoreSeq         uint64
	activeRestore      RestoreReservation
	latestCommittedGen uint64
	fencedMaxGen       uint64
	digestToWatermark  = make(map[string]uint64)

	latestLocalImage string
	latestLocalNode  string
	latestLocalWM    uint64
	latestLocalGen   uint64

	// Test-only ablation toggles used by B1 protocol verification to exercise
	// weakened variants directly against the production crController code path.
	// Always false in production; cleared by ResetRestoreStateForTest.
	disableDigestPinningForTest   atomic.Bool
	disableGenerationFenceForTest atomic.Bool
)

// GetLatestLocalImage returns the latest committed Tier-1 local NVMe image reference.
func GetLatestLocalImage() string {
	restoreMu.Lock()
	defer restoreMu.Unlock()
	return latestLocalImage
}

// GetLatestLocalWatermark returns the request watermark of the latest Tier-1 local commit.
func GetLatestLocalWatermark() uint64 {
	restoreMu.Lock()
	defer restoreMu.Unlock()
	return latestLocalWM
}

// SetProtocolAblationForTest toggles digest-cut pinning and/or generation
// fencing inside crController for deterministic ablation testing only.
func SetProtocolAblationForTest(disablePinning, disableFence bool) {
	disableDigestPinningForTest.Store(disablePinning)
	disableGenerationFenceForTest.Store(disableFence)
}

func ensureRestoreReservationLocked(raiseFence bool, targetNode string) RestoreReservation {
	restoreMu.Lock()
	defer restoreMu.Unlock()
	if raiseFence {
		if curGen := activeSnapshotGen.Load(); curGen > fencedMaxGen {
			fencedMaxGen = curGen
		}
	}
	if activeRestore.Active && (!raiseFence || activeRestore.operatorClaimed) {
		return activeRestore
	}
	if !activeRestore.Active {
		restoreSeq++
		config.SetBufferGCBlocked(true)
	}
	digest := GetLatestSnapshotDigest()
	remoteWM := config.GetSnapshotWatermark()
	if digest != "" {
		if mapped, ok := digestToWatermark[digest]; ok {
			remoteWM = mapped
		}
	}

	tier1Eligible := targetNode != "" &&
		latestLocalImage != "" &&
		latestLocalNode == targetNode &&
		latestLocalWM > 0 &&
		latestLocalWM >= remoteWM

	if tier1Eligible {
		activeRestore = RestoreReservation{
			Active:          true,
			RestoreID:       restoreSeq,
			ImageDigest:     digest,
			Watermark:       latestLocalWM,
			Generation:      latestLocalGen,
			UseBaseImage:    false,
			LocalImage:      latestLocalImage,
			LocalNode:       latestLocalNode,
			Tier:            "tier1-local",
			operatorClaimed: raiseFence,
		}
	} else if digest != "" && remoteWM > 0 {
		activeRestore = RestoreReservation{
			Active:          true,
			RestoreID:       restoreSeq,
			ImageDigest:     digest,
			Watermark:       remoteWM,
			Generation:      latestCommittedGen,
			UseBaseImage:    false,
			Tier:            "tier2-remote",
			operatorClaimed: raiseFence,
		}
	} else {
		activeRestore = RestoreReservation{
			Active:          true,
			RestoreID:       restoreSeq,
			ImageDigest:     digest,
			Watermark:       0,
			Generation:      latestCommittedGen,
			UseBaseImage:    true,
			Tier:            "base",
			operatorClaimed: raiseFence,
		}
	}
	return activeRestore
}

func clearRestoreReservationLocked() {
	restoreMu.Lock()
	defer restoreMu.Unlock()
	if activeRestore.Active {
		activeRestore = RestoreReservation{}
		config.SetBufferGCBlocked(false)
	}
}

// BeginRestore atomically reserves the currently committed immutable checkpoint
// digest and watermark (Tier-2 / node-agnostic), closes traffic admission,
// blocks buffer GC, and returns the reservation before Pod recreation.
func BeginRestore() RestoreReservation {
	return BeginRestoreForNode("")
}

// BeginRestoreForNode atomically reserves the best durable checkpoint for
// targetNode: Tier-1 local NVMe when targetNode matches the surviving node with
// a committed local checkpoint (>= remote watermark), or Tier-2 remote @sha256
// digest otherwise (preserving W_replay = W(d) across both tiers).
func BeginRestoreForNode(targetNode string) RestoreReservation {
	res := ensureRestoreReservationLocked(true, targetNode)
	CanaryVerdictPending.Store(true)
	TrafficGate.Mutate(func() {
		IsContainerUnavailable.Store(true)
	})
	DrainConnections()
	log.Info().
		Uint64("restore_id", res.RestoreID).
		Str("tier", res.Tier).
		Str("local_image", res.LocalImage).
		Str("local_node", res.LocalNode).
		Str("target_node", targetNode).
		Str("image_digest", res.ImageDigest).
		Uint64("watermark", res.Watermark).
		Uint64("generation", res.Generation).
		Bool("use_base_image", res.UseBaseImage).
		Msg("BeginRestore: pinned immutable checkpoint reservation and fenced late callbacks")
	return res
}

// CommitLocalTier1 records a Tier-1 local NVMe checkpoint commit under the same
// generation fence as Reply without advancing Tier-2 replay-buffer GC.
func CommitLocalTier1(req LocalCommitRequest) bool {
	if req.LocalImage == "" || req.LocalNode == "" {
		return false
	}
	if isStaleGeneration(req.Generation) {
		Metrics.StaleSnapshotCallbacks.Add(1)
		log.Warn().
			Uint64("received_generation", req.Generation).
			Uint64("active_generation", activeSnapshotGen.Load()).
			Msg("Ignoring stale Tier-1 CommitLocal callback")
		return false
	}

	restoreMu.Lock()
	defer restoreMu.Unlock()
	preCrashGen := req.Generation != 0 && req.Generation <= fencedMaxGen
	fenced := !disableGenerationFenceForTest.Load() && (preCrashGen || activeRestore.Active || IsContainerUnavailable.Load() || IsRestoringSnapshot.Load())
	if fenced {
		Metrics.StaleSnapshotCallbacks.Add(1)
		log.Warn().
			Uint64("generation", req.Generation).
			Uint64("fenced_max_gen", fencedMaxGen).
			Uint64("late_watermark", req.Watermark).
			Str("local_image", req.LocalImage).
			Msg("Fenced late Tier-1 CommitLocal from pre-crash/active-restore cycle")
		return false
	}

	if req.Generation >= latestLocalGen || req.Watermark >= latestLocalWM {
		latestLocalImage = req.LocalImage
		latestLocalNode = req.LocalNode
		latestLocalWM = req.Watermark
		latestLocalGen = req.Generation
	}
	Metrics.Tier1LocalCommits.Add(1)
	if req.CommitDurationMs > 0 {
		Metrics.LastTier1CommitMs.Store(req.CommitDurationMs)
	}
	log.Info().
		Uint64("generation", req.Generation).
		Uint64("watermark", req.Watermark).
		Str("local_image", req.LocalImage).
		Str("local_node", req.LocalNode).
		Int64("commit_duration_ms", req.CommitDurationMs).
		Msg("Committed Tier-1 local NVMe checkpoint (replay buffer GC remains pinned to Tier-2)")
	return true
}

// CommitLocalHandler exposes CommitLocalTier1 over HTTP (POST /_internal/commit_local).
func CommitLocalHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req LocalCommitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	committed := CommitLocalTier1(req)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"committed": committed})
}

// ResetRestoreStateForTest clears restore reservation and fencing state between unit tests.
func ResetRestoreStateForTest() {
	restoreMu.Lock()
	defer restoreMu.Unlock()
	restoreSeq = 0
	activeRestore = RestoreReservation{}
	latestCommittedGen = 0
	fencedMaxGen = 0
	digestToWatermark = make(map[string]uint64)
	latestLocalImage = ""
	latestLocalNode = ""
	latestLocalWM = 0
	latestLocalGen = 0
	latestSnapshotDigest.Store("")
	activeSnapshotGen.Store(0)
	CanaryVerdictPending.Store(false)
	IsRestoringSnapshot.Store(false)
	IsContainerUnavailable.Store(false)
	IsDoingSnapshot.Store(false)
	IsPublishingSnapshot.Store(false)
	disableDigestPinningForTest.Store(false)
	disableGenerationFenceForTest.Store(false)
	Metrics.Tier1LocalCommits.Store(0)
	Metrics.LastTier1CommitMs.Store(0)
	config.SetPendingSnapshotWatermark(0)
	config.SetBufferGCBlocked(false)
}

// GetActiveRestoreReservation returns the active restore reservation, if any.
func GetActiveRestoreReservation() RestoreReservation {
	restoreMu.Lock()
	defer restoreMu.Unlock()
	return activeRestore
}

// BeginRestoreHandler exposes BeginRestoreForNode over HTTP (POST /_internal/begin_restore?node=<name>)
// so external recovery orchestrators obtain an immutable checkpoint reservation before restore.
func BeginRestoreHandler(w http.ResponseWriter, r *http.Request) {
	targetNode := ""
	if r != nil && r.URL != nil {
		targetNode = r.URL.Query().Get("node")
	}
	res := BeginRestoreForNode(targetNode)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(res)
}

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
	config.SetPendingSnapshotWatermark(0)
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

// ReprocessBatchCallback enqueues a whole ordered batch of buffered requests at
// the front of the replay queue so a mid-replay crash preserves strict order
// ahead of any unexecuted tail still sitting in the replay queue.
type ReprocessBatchCallback func(batch []config.RequestData)

var reprocessCallback ReprocessCallback
var reprocessBatchCallback ReprocessBatchCallback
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

// RegisterReprocessBatchCallback allows the interceptor package to register its
// ordered front-prepend callback for crash-safe mid-replay recovery.
func RegisterReprocessBatchCallback(callback ReprocessBatchCallback) {
	reprocessBatchCallback = callback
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
	if reprocessCallback == nil && reprocessBatchCallback == nil {
		log.Warn().Msg("Reprocess callback not registered")
		return 0
	}
	restoreMu.Lock()
	cut := config.GetSnapshotWatermark()
	hasRes := activeRestore.Active
	resID := activeRestore.RestoreID
	resDigest := activeRestore.ImageDigest
	if hasRes && !disableDigestPinningForTest.Load() {
		cut = activeRestore.Watermark
	}
	restoreMu.Unlock()

	// Take, não Get+Remove: tira as entradas do buffer atomicamente usando o
	// corte reservado para o digest efetivamente restaurado.
	reprocessableRequests := config.TakeReprocessableRequestsSince(cut)
	batch := make([]config.RequestData, 0, len(reprocessableRequests))
	for _, bufferedReq := range reprocessableRequests {
		data := bufferedReq.Data
		if ao := bufferedReq.ApplyOrder(); ao != 0 {
			data.OriginalApplyOrder = ao
		}
		batch = append(batch, data)
	}
	if reprocessBatchCallback != nil {
		if len(batch) > 0 {
			reprocessBatchCallback(batch)
		}
	} else {
		for _, data := range batch {
			reprocessCallback(data)
		}
	}
	Metrics.ReplayedRequests.Add(uint64(len(reprocessableRequests)))

	restoreMu.Lock()
	if curGen := activeSnapshotGen.Load(); curGen > fencedMaxGen {
		fencedMaxGen = curGen
	}
	if activeRestore.Active && (!hasRes || activeRestore.RestoreID == resID) {
		activeRestore = RestoreReservation{}
		config.SetBufferGCBlocked(false)
	}
	restoreMu.Unlock()

	log.Info().
		Bool("had_reservation", hasRes).
		Uint64("restore_id", resID).
		Str("restored_digest", resDigest).
		Uint64("replay_cut_watermark", cut).
		Int("replayed_count", len(reprocessableRequests)).
		Msg("ReplayBufferedRequests completed using pinned restore cut")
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
		// Serializa com BeginRestore / SetContainerUnavailable(true): se uma
		// restauração já está em curso ou o backend já caiu, esta publicação
		// pertence à encarnação anterior e NÃO pode avançar o watermark nem
		// sobrescrever o digest reservado para o replay.
		restoreMu.Lock()
		preCrashGen := replySnapshot.SnapshotGeneration != 0 && replySnapshot.SnapshotGeneration <= fencedMaxGen
		fenced := !disableGenerationFenceForTest.Load() && (preCrashGen || activeRestore.Active || IsContainerUnavailable.Load() || IsRestoringSnapshot.Load())
		if fenced {
			resID := activeRestore.RestoreID
			resWM := activeRestore.Watermark
			fGen := fencedMaxGen
			restoreMu.Unlock()
			Metrics.StaleSnapshotCallbacks.Add(1)
			log.Warn().
				Uint64("generation", replySnapshot.SnapshotGeneration).
				Uint64("fenced_max_gen", fGen).
				Uint64("late_watermark", replySnapshot.LatestRequest).
				Str("late_digest", replySnapshot.ImageDigest).
				Uint64("restore_id", resID).
				Uint64("pinned_watermark", resWM).
				Msg("Fenced late Reply from pre-crash/active-restore cycle: preserving pinned restore cut")
			ReleaseSnapshotCycle()
			return &snapshotpb.AckResponse{Response: true, Error: ""}, nil
		}

		// No fluxo em 2 fases o hook já rodou em DumpFrozen; para compatibilidade
		// com chamadas legadas de 1 fase (sem DumpFrozen prévio), roda aqui antes
		// de liberar o tráfego.
		runCanaryHookOnce()
		if replySnapshot.ImageDigest != "" {
			latestSnapshotDigest.Store(replySnapshot.ImageDigest)
			digestToWatermark[replySnapshot.ImageDigest] = replySnapshot.LatestRequest
		}
		latestCommittedGen = replySnapshot.SnapshotGeneration
		if replySnapshot.ArtifactSizeBytes > 0 {
			Metrics.LastArtifactSizeBytes.Store(replySnapshot.ArtifactSizeBytes)
		}
		if replySnapshot.PublishDurationMs > 0 {
			Metrics.LastPublishDurationMs.Store(replySnapshot.PublishDurationMs)
		}
		config.UpdateRequestsToSnapshoted(replySnapshot.LatestRequest)
		Metrics.SnapshotsCompleted.Add(1)
		restoreMu.Unlock()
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
