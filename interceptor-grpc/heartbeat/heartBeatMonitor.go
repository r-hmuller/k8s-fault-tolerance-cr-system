package heartbeat

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"

	"github.com/rs/zerolog/log"
)

// Timeout explícito: sem ele, um GET de health pendurado num backend saturado
// trava o loop do monitor (e lentidão viraria "falha" só quando a conexão
// caísse, de forma errática).
var hbClient = &http.Client{
	Timeout:   2 * time.Second,
	Transport: &http.Transport{DisableKeepAlives: true},
}

// O canário tem cliente PRÓPRIO com timeout generoso: ele não é probe de
// vivacidade — leitura lenta ainda é leitura válida do contador. Com o
// timeout curto do health (2s), o canário era estrangulado exatamente na
// janela pós-restore (backend saturado), atrasando a detecção de regressão
// em minutos e abrindo espaço pro snapshot "lavar" o buffer (writes
// perdidos). Medido no v5: detecção foi de 67s pra 269s.
var canaryClient = &http.Client{
	Timeout:   30 * time.Second,
	Transport: &http.Transport{DisableKeepAlives: true},
}

// flushGrace é a janela após um desbloqueio de tráfego pós-snapshot em que
// erros de APLICAÇÃO (status>299) no health não fecham o gate: o backend está
// digerindo o flush de backlog, não morto. Connection refused fecha SEMPRE
// (sinal inequívoco de pod morto, independe de graça).
const flushGrace = 60 * time.Second

func inFlushGrace() bool {
	t := crController.LastTrafficRelease.Load()
	return t > 0 && time.Since(time.Unix(0, t)) < flushGrace
}

// canaryKey é a chave reservada do canário de regressão de estado — fora do
// range usado pelos benchmarks/seeds (que ficam abaixo de ~2M).
const canaryKey = "999999999"

// lastCanary é o último valor que ESTE interceptor escreveu (ou adotou) no
// canário. Se a leitura regredir, o backend foi restaurado de um checkpoint
// antigo e o buffer pós-snapshot precisa de replay.
var lastCanary uint64

// canaryMu serializa checkCanary: ele roda no loop do detector e também ao fim
// de cada snapshot. Sem isso, uma leitura obsoleta de um poderia ser comparada
// com o lastCanary já avançado pelo outro e virar falsa regressão.
var canaryMu sync.Mutex

// healthState encapsulates the liveness probe state machine so its transitions
// can be verified cleanly without live sockets.
type healthState struct {
	failed             int
	succeeded          int
	consecutiveRefused int
}

func (h *healthState) resetForSnapshot() {
	h.failed = 0
	h.succeeded = 0
}

func (h *healthState) handleProbe(statusCode int, err error, inGrace bool) {
	if err != nil {
		h.succeeded = 0
		if errors.Is(err, syscall.EADDRNOTAVAIL) {
			// Esgotamento de portas efêmeras LOCAIS (o interceptor é o
			// cliente das conexões upstream): não diz nada sobre o backend
			// — não conta nem como morte nem como saturação dele.
			log.Warn().Msg("Health check failed: local ephemeral port exhaustion")
			return
		}
		if errors.Is(err, syscall.ECONNREFUSED) {
			// Pod morto de verdade (kube-proxy rejeita sem endpoints).
			// Refused é inequívoco: 2 consecutivos bastam pra fechar o
			// gate (~10s) — esperar 6 deixava a outage inteira desprotegida
			// quando o pod restaurava rápido (medido no v5: gate nem fechou).
			h.consecutiveRefused++
			if h.consecutiveRefused >= 2 {
				// Morte confirmada => restore vem aí => exige veredito do
				// detector antes de reabrir.
				crController.CanaryVerdictPending.Store(true)
				crController.IsContainerUnavailable.Store(true)
			}
			return
		}
		// Timeout/reset/etc: dentro da janela de flush é saturação
		// esperada (fechar amplificaria); fora dela, um streak longo é
		// morte que não conseguimos ver como refused — fecha o gate.
		if !inGrace {
			h.failed++
			if h.failed > 5 {
				crController.CanaryVerdictPending.Store(true)
				crController.IsContainerUnavailable.Store(true)
			}
		}
		return
	}

	h.consecutiveRefused = 0
	if statusCode > 299 {
		h.succeeded = 0
		if !inGrace {
			// Erro de aplicação fora da janela de flush: conta.
			h.failed++
		}
	} else {
		h.succeeded++
		h.failed = 0
	}

	if h.failed > 5 {
		crController.CanaryVerdictPending.Store(true)
		crController.IsContainerUnavailable.Store(true)
	}
	if h.succeeded > 5 && crController.CanaryVerdictPending.Load() {
		// Health saudável mas o detector ainda não deu veredito desde o
		// fechamento: gate continua fechado até o veredito (ordem
		// restore -> veredito -> replay -> tráfego).
		log.Warn().Msg("Gate reopen waiting for recovery detector verdict")
	}
	if h.succeeded > 5 && !crController.CanaryVerdictPending.Load() {
		// Transição indisponível -> disponível: só libera o tráfego. O
		// replay fica exclusivamente com o detector de regressão para evitar
		// falso-positivo em flush de backlog ou replay duplicado.
		if crController.IsContainerUnavailable.Load() {
			log.Warn().Msg("Recovery detected by heartbeat: unblocking traffic (replay delegated to recovery detector)")
		}
		crController.IsContainerUnavailable.Store(false)
	}
}

func Monitor() {
	path := strings.TrimLeft(config.GetHeartBeatPath(), "/")
	applicationURL := strings.TrimRight(config.GetApplicationURL(), "/")
	fullPath := applicationURL + "/" + path

	detector := NewRecoveryDetector(config.GetRecoveryDetectorMode(), applicationURL)
	log.Info().Str("detector", detector.Name()).Str("health_url", fullPath).Msg("Starting heartbeat monitor")

	// Ao concluir um snapshot (DumpFrozen / Reply), notifica o detector antes
	// de liberar o tráfego (no modo canário, fecha a janela cega).
	crController.RegisterSnapshotCompletedHook(func() {
		if detector.OnSnapshotCompleted(context.Background()) {
			crController.Metrics.CanaryAdvanceOK.Add(1)
			return
		}
		crController.Metrics.CanaryAdvanceFailed.Add(1)
		log.Warn().Str("detector", detector.Name()).Msg("Recovery detector snapshot hook failed")
	})

	// O detector roda em loop PRÓPRIO, independente do health, para que
	// leituras lentas não atrasem a detecção de indisponibilidade.
	go detectorLoop(context.Background(), detector)

	state := &healthState{}
	tick := time.Tick(5 * time.Second)
	for range tick {
		// Skip enquanto snapshot/restore está acontecendo: CRIU congela o
		// backend durante o dump, fazendo /health retornar timeout/erro.
		if crController.IsDoingSnapshot.Load() || crController.IsRestoringSnapshot.Load() {
			state.resetForSnapshot()
			continue
		}
		resp, err := hbClient.Get(fullPath)
		if err != nil {
			state.handleProbe(0, err, inFlushGrace())
			continue
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		state.handleProbe(resp.StatusCode, nil, inFlushGrace())
	}
}

func detectorLoop(ctx context.Context, detector RecoveryDetector) {
	tick := time.Tick(5 * time.Second)
	for range tick {
		// Backend congelado durante o dump ou em restore coordenado.
		if crController.IsDoingSnapshot.Load() || crController.IsRestoringSnapshot.Load() {
			continue
		}
		runDetectorCheck(ctx, detector)
	}
}

// runDetectorCheck executes one regression check cycle and applies the verdict:
//   - VerdictUnknown / err: keeps CanaryVerdictPending set so the gate stays closed.
//   - VerdictRegression: triggers stateRegressionRecovery BEFORE clearing CanaryVerdictPending.
//   - VerdictClean: clears CanaryVerdictPending so the gate and snapshotter may proceed.
func runDetectorCheck(ctx context.Context, detector RecoveryDetector) bool {
	verdict, err := detector.Check(ctx)
	if err != nil {
		log.Warn().Err(err).Str("detector", detector.Name()).Msg("Recovery detector check failed")
		return false
	}
	if verdict == VerdictUnknown {
		return false
	}
	if verdict == VerdictRegression {
		stateRegressionRecovery()
	}
	if crController.CanaryVerdictPending.Swap(false) {
		log.Warn().Str("detector", detector.Name()).Msg("Recovery detector verdict delivered: gate may reopen")
	}
	return true
}

// checkCanary lê o canário no backend e compara com o último valor escrito.
// Regressão (valor menor, ou chave sumida) => o backend foi restaurado de um
// checkpoint anterior => replay do buffer. Depois avança e regrava o canário.
// It reports whether the canary was read AND advanced (written) successfully.
func checkCanary(appURL string) bool {
	canaryMu.Lock()
	defer canaryMu.Unlock()

	cur, found, err := canaryGet(appURL)
	if err != nil {
		log.Warn().Err(err).Msg("Canary read failed")
		return false
	}
	if found {
		if lastCanary == 0 {
			lastCanary = cur
		} else if cur < lastCanary {
			stateRegressionRecovery()
		}
	} else if lastCanary > 0 {
		stateRegressionRecovery()
	}
	if crController.CanaryVerdictPending.Swap(false) {
		log.Warn().Msg("Canary verdict delivered: gate may reopen")
	}
	lastCanary++
	if err := canaryPost(appURL, lastCanary); err != nil {
		lastCanary--
		return false
	}
	return true
}

// stateRegressionRecovery bloqueia brevemente a admissão, re-enfileira o buffer
// pós-snapshot e libera — os replays drenam antes das requests novas.
func stateRegressionRecovery() {
	log.Warn().Uint64("last_canary", lastCanary).
		Msg("State regression detected: backend restored from older checkpoint")
	crController.IsContainerUnavailable.Store(true)
	crController.Metrics.StateRegressions.Add(1)
	// Requests that passed the gate just before it closed are still running;
	// let them finish so they cannot overtake the older requests being replayed.
	crController.WaitForInFlight(time.Duration(config.GetSnapshotDrainTimeout()) * time.Second)
	n := crController.ReplayBufferedRequests()
	crController.IsContainerUnavailable.Store(false)
	log.Warn().Int("replayed", n).Msg("State regression recovery: buffered requests queued for replay")
}

func canaryGet(appURL string) (uint64, bool, error) {
	resp, err := canaryClient.Get(appURL + "/?key=" + canaryKey)
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return 0, false, readErr
	}
	if resp.StatusCode == http.StatusNotFound {
		return 0, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return 0, false, errBadStatus
	}
	v := strings.Trim(strings.TrimSpace(string(body)), "\"")
	n, parseErr := strconv.ParseUint(v, 10, 64)
	if parseErr != nil {
		return 0, false, parseErr
	}
	return n, true, nil
}

var errBadStatus = errBadStatusType{}

type errBadStatusType struct{}

func (errBadStatusType) Error() string { return "canary get: unexpected status" }

func canaryPost(appURL string, val uint64) error {
	form := url.Values{"key": {canaryKey}, "value": {strconv.FormatUint(val, 10)}}
	resp, err := canaryClient.PostForm(appURL+"/", form)
	if err != nil {
		return err
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode > 299 {
		return errBadStatus
	}
	return nil
}
