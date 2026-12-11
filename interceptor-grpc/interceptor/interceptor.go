package interceptor

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"interceptor-grpc/config"
	"interceptor-grpc/crController"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
)

// bufferFullLogged keeps the "buffer is full" warning to one line per episode.
var bufferFullLogged atomic.Bool

var lock = &sync.RWMutex{}
var singleInstance *http.Client
var singleInstanceTimeout time.Duration

// QueueHttpRequest carrega uma CÓPIA do request (nunca o *http.Request ou o
// ResponseWriter vivos, que morrem quando o handler retorna). RespCh != nil
// significa que há um handler bloqueado esperando o resultado pra responder
// ao cliente; nil significa replay-only (cliente já foi respondido).
type QueueHttpRequest struct {
	Data   config.RequestData
	RespCh chan config.Result
}

func ProcessQueue() {
	processQueue(context.Background())
}

func processQueue(ctx context.Context) {
	fallback := time.NewTicker(10 * time.Millisecond)
	defer fallback.Stop()

	for {
		if ctx.Err() != nil {
			return
		}

		if crController.IsContainerUnavailable.Load() {
			crController.IsRunningPendingRequestQueue.Store(false)
			select {
			case <-ctx.Done():
				return
			case <-crController.TrafficGate.StateChanged():
			case <-fallback.C:
			}
			continue
		}

		if QueueLength.Load() == 0 {
			crController.IsRunningPendingRequestQueue.Store(false)
			select {
			case <-ctx.Done():
				return
			case <-queueNotify:
			case <-fallback.C:
			}
			continue
		}

		if crController.IsDoingSnapshot.Load() || crController.IsRestoringSnapshot.Load() {
			select {
			case <-ctx.Done():
				return
			case <-crController.TrafficGate.StateChanged():
			case <-fallback.C:
			}
			continue
		}

		// Drena a fila em ordem (sempre esvaziando replayQueue antes de liveQueue),
		// aguardando a resposta de cada envio antes de retirar o próximo item.
		// Requisições normais continuam paralelas quando a fila está vazia.
		for QueueLength.Load() > 0 {
			if ctx.Err() != nil {
				return
			}
			if crController.IsDoingSnapshot.Load() || crController.IsRestoringSnapshot.Load() ||
				crController.IsContainerUnavailable.Load() {
				break
			}
			// Marca a drenagem antes de retirar o item. Assim, mesmo o último
			// item continua protegendo a fila enquanto aguarda sua resposta.
			crController.IsRunningPendingRequestQueue.Store(true)
			request, err := GetRequestFromQueue()
			if err != nil {
				break
			}
			releaseInFlight := crController.AcquireInFlightForQueue()
			// Replay-only items (no waiting client) were taken out of the
			// buffer just before being queued, so re-registering them must
			// never be refused by the buffer cap.
			res := forwardBuffered(request.Data, request.RespCh == nil)
			releaseInFlight()
			if request.RespCh != nil {
				// Canal buffered(1): se o handler já desistiu (timeout/
				// desconexão), o send não bloqueia e o resultado é descartado.
				request.RespCh <- res
			}
		}
		if QueueLength.Load() == 0 {
			crController.IsRunningPendingRequestQueue.Store(false)
		}
	}
}

func Handler(w http.ResponseWriter, r *http.Request) {
	waitTimeout := time.Duration(config.GetHandlerWaitTimeout()) * time.Second

	if err := crController.WaitTrafficGateOpen(r.Context(), waitTimeout); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		http.Error(w, "request timed out while waiting for container to be available", http.StatusBadGateway)
		return
	}

	// Copia o request inteiro aqui: o *http.Request e o ResponseWriter só são
	// válidos enquanto este handler está vivo, então nada fora desta função
	// (fila, buffer de reprocess) pode segurá-los.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "error reading request body", http.StatusInternalServerError)
		return
	}
	data := config.RequestData{
		Method: r.Method,
		Path:   r.URL.Path,
		Query:  r.URL.RawQuery,
		Header: r.Header.Clone(),
		Body:   body,
	}

	// Fast path: se não há drenagem de fila em curso e conseguimos admitir
	// atomicamente no TrafficGate (sem corrida com CloseForSnapshot/WaitForInFlight),
	// encaminha em paralelo diretamente. Caso contrário, enfileira na liveQueue.
	if !crController.IsUnavailable() && QueueLength.Load() == 0 &&
		!crController.IsRunningPendingRequestQueue.Load() {
		if release, ok := crController.TryAcquireInFlight(); ok {
			defer release()
			writeResult(w, forwardBuffered(data, false))
			return
		}
	}

	// Fila de recuperação: o handler fica bloqueado esperando o resultado
	// pelo canal — é ele quem escreve a resposta, nunca o worker. Sem isso
	// o net/http finaliza a resposta como 200 vazio assim que o handler
	// retorna, e o worker escreveria num writer morto.
	respCh := make(chan config.Result, 1)
	AddRequestToQueue(QueueHttpRequest{Data: data, RespCh: respCh})
	timer := time.NewTimer(waitTimeout)
	defer timer.Stop()
	select {
	case res := <-respCh:
		writeResult(w, res)
	case <-r.Context().Done():
		// Cliente desconectou. O worker ainda aplica o request (estado);
		// o canal buffered absorve o resultado sem bloquear ninguém.
	case <-timer.C:
		http.Error(w, "timed out waiting for recovery queue", http.StatusGatewayTimeout)
	}
}

// forwardBuffered registra o request no buffer de reprocess, encaminha pra
// aplicação e marca como processado. GET/HEAD não mutam estado: vão direto,
// sem entrar no buffer (replay de leituras seria inútil e incharia o buffer
// entre snapshots).
//
// replay=true marks a request being re-registered by the recovery replay: it is
// always admitted. Any other state-changing request is refused with 503 when the
// buffer is at MAX_BUFFERED_REQUESTS, before it reaches the application.
func forwardBuffered(data config.RequestData, replay bool) config.Result {
	if data.Method == http.MethodGet || data.Method == http.MethodHead {
		return sendRequest(data, 0)
	}
	var requestNumber uint64
	if replay {
		requestNumber = config.SaveRequestToBuffer(data)
	} else {
		num, ok := config.TrySaveRequestToBuffer(data, config.GetMaxBufferedRequests())
		if !ok {
			crController.Metrics.RejectedRequests.Add(1)
			if bufferFullLogged.CompareAndSwap(false, true) {
				log.Warn().Int64("buffered", config.GetBufferedCount()).Int64("limit", config.GetMaxBufferedRequests()).
					Msg("Request buffer is full: refusing new state-changing requests with 503 until a snapshot frees space")
			}
			return config.Result{Status: http.StatusServiceUnavailable, Body: []byte("request buffer full, retry later\n")}
		}
		requestNumber = num
		bufferFullLogged.Store(false)
	}
	res := sendRequest(data, requestNumber)
	config.UpdateRequestToProcessedWithOrder(requestNumber, res.ApplyOrder)
	return res
}

func isHopByHopHeader(name string) bool {
	switch strings.ToLower(name) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailers", "transfer-encoding", "upgrade", "content-length":
		return true
	default:
		return false
	}
}

func writeResult(w http.ResponseWriter, res config.Result) {
	dst := w.Header()
	for name, values := range res.Header {
		if isHopByHopHeader(name) {
			continue
		}
		for _, v := range values {
			dst.Add(name, v)
		}
	}
	w.WriteHeader(res.Status)
	if len(res.Body) > 0 {
		if _, err := w.Write(res.Body); err != nil {
			log.Err(err).Msg("Error writing response")
		}
	}
}

func buildUpstreamURL(baseURL, path, query string) string {
	base := strings.TrimRight(baseURL, "/")
	if path != "" && !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	if query == "" {
		return base + path
	}
	return base + path + "?" + query
}

func sendRequest(data config.RequestData, uuid uint64) config.Result {
	client := getHttpClient()

	baseURL := config.GetApplicationURL()
	if direct := config.GetDirectApplicationURL(); direct != "" {
		baseURL = direct
	}
	fullPath := buildUpstreamURL(baseURL, data.Path, data.Query)

	req, err := http.NewRequest(data.Method, fullPath, bytes.NewReader(data.Body))
	if err != nil {
		log.Err(err).Msg("Error creating request")
		return config.Result{Status: 500}
	}
	for name, values := range data.Header {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	req.Header.Set("Interceptor-Controller", strconv.FormatUint(uuid, 10))

	resp, err := client.Do(req)
	if err != nil {
		log.Err(err).Msg("Error sending request")
		return config.Result{Status: 500}
	}
	body, err := getBodyContent(resp)
	closeErr := resp.Body.Close()
	if err != nil {
		log.Err(err).Msg("Error getting body content")
		return config.Result{Status: 500}
	}
	if closeErr != nil {
		log.Err(closeErr).Msg("Error closing response body")
		return config.Result{Status: 500}
	}
	return config.Result{
		Status:     resp.StatusCode,
		Header:     resp.Header.Clone(),
		Body:       body,
		ApplyOrder: parseApplyOrder(resp.Header),
	}
}

// parseApplyOrder reads the backend's apply order from the response; 0 when
// absent or malformed (the replay then falls back to request-number order).
func parseApplyOrder(h http.Header) uint64 {
	v := h.Get(config.ApplyOrderHeader)
	if v == "" {
		return 0
	}
	n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func getHttpClient() *http.Client {
	// Handler pode enviar requisições normais em paralelo, e DrainConnections
	// pode substituir o cliente. Toda leitura e escrita usa o mesmo mutex.
	desiredTimeout := time.Duration(config.GetUpstreamTimeout()) * time.Second
	lock.Lock()
	defer lock.Unlock()
	if singleInstance == nil || singleInstanceTimeout != desiredTimeout {
		tr := &http.Transport{
			MaxIdleConns: 0,
			// 4096 (era 200): no flush pós-snapshot o interceptor abre
			// milhares de conexões simultâneas pro backend; com pool pequeno o
			// excedente é FECHADO após o uso e vira TIME_WAIT (60s) no lado do
			// interceptor -> esgota portas efêmeras (EADDRNOTAVAIL).
			MaxIdleConnsPerHost: 4096,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
			TLSClientConfig:     &tls.Config{InsecureSkipVerify: true},
			// Keep-alive ativo durante operação normal para evitar overhead de
			// TCP handshake por request. Conexões são drenadas explicitamente em
			// DrainConnections() antes de cada checkpoint (CRIU requer zero
			// conexões TCP abertas no momento do dump).
			DisableKeepAlives: false,
		}
		singleInstance = &http.Client{
			Transport: tr,
			Timeout:   desiredTimeout,
		}
		singleInstanceTimeout = desiredTimeout
	}
	return singleInstance
}

// DrainConnections fecha todas as conexões keep-alive do pool antes do checkpoint.
// Chamado via callback registrado em crController.RegisterDrainConnectionsCallback.
func DrainConnections() {
	lock.Lock()
	defer lock.Unlock()
	if singleInstance != nil {
		singleInstance.CloseIdleConnections()
		singleInstance = nil // novo cliente criado pos-restore
		singleInstanceTimeout = 0
	}
}

func getBodyContent(response *http.Response) ([]byte, error) {
	body, err := io.ReadAll(response.Body)
	if err != nil {
		log.Err(err).Msg("Error reading response body")
		return nil, errors.New("error parsing request body")
	}
	return body, nil
}
