package interceptor

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"
)

// replayOrderOutcome is what the scenario below observed.
type replayOrderOutcome struct {
	before, after               string   // value of key k before the failure / after the replay
	appliedBefore, appliedAfter []string // order in which the backend applied the writes
}

// runReplayOrderScenario builds, deterministically (channels, no sleeps), the
// interleaving in which the order the backend APPLIED two overlapping requests
// differs from the order of their request numbers:
//
//	request A (number n)   : PUT k=1, held at the backend
//	request B (number n+1) : PUT k=2, applied first, then releases A
//	backend applied order  : B, A  -> state before the failure: k=1
//	crash: the backend rolls back to its checkpoint (empty, counter rewound)
//	replay                 : follows the request numbers (A, B) unless the
//	                         backend reported its apply order
//
// emitApplyOrder makes the fake backend report that order in X-Apply-Order,
// as the contract in config.ApplyOrderHeader describes.
func runReplayOrderScenario(t *testing.T, emitApplyOrder bool) replayOrderOutcome {
	t.Helper()
	var (
		mu       sync.Mutex
		store    = map[string]string{}
		applied  []string
		order    uint64      // the backend's apply counter; part of its checkpointed state
		replay   atomic.Bool // false while the original (pre-crash) traffic runs
		aOnce    sync.Once
		aArrived = make(chan struct{})
		releaseA = make(chan struct{})
	)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		key, value := r.PostForm.Get("key"), r.PostForm.Get("value")
		live := !replay.Load()
		if live && value == "1" {
			aOnce.Do(func() { close(aArrived) })
			<-releaseA // A is held until B has been applied
		}
		mu.Lock()
		store[key] = value
		applied = append(applied, value)
		order++
		got := order
		mu.Unlock()
		if live && value == "2" {
			close(releaseA)
		}
		if emitApplyOrder {
			w.Header().Set(config.ApplyOrderHeader, strconv.FormatUint(got, 10))
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(backend.Close)
	startQueue(t, backend.URL, true)

	crController.RegisterReprocessCallback(AddToQueueForReprocess)
	t.Cleanup(func() {
		crController.RegisterReprocessCallback(nil)
		config.TakeReprocessableRequests()
	})
	config.TakeReprocessableRequests() // other tests leave entries in the global buffer

	send := func(value string, done chan<- int) {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("key=k&value="+value))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		Handler(w, r)
		done <- w.Code
	}

	// Original traffic: A first (lower request number), B second.
	doneA, doneB := make(chan int, 1), make(chan int, 1)
	go send("1", doneA)
	receive(t, aArrived) // A is registered in the buffer and sitting at the backend
	go send("2", doneB)
	if got := receive(t, doneB); got != http.StatusOK {
		t.Fatalf("B status = %d", got)
	}
	if got := receive(t, doneA); got != http.StatusOK {
		t.Fatalf("A status = %d", got)
	}

	// Setup self-check: the backend must have applied B before A.
	mu.Lock()
	if len(applied) != 2 || applied[0] != "2" || applied[1] != "1" {
		mu.Unlock()
		t.Fatalf("setup did not produce the intended interleaving: backend applied %v, want [2 1]", applied)
	}
	out := replayOrderOutcome{before: store["k"], appliedBefore: append([]string(nil), applied...)}

	// Crash: the backend is restored from a checkpoint taken before A and B.
	store = map[string]string{}
	applied = nil
	order = 0
	mu.Unlock()
	replay.Store(true)

	if n := crController.ReplayBufferedRequests(); n != 2 {
		t.Fatalf("replayed %d requests, want 2", n)
	}
	waitFor(t, "replay to drain", func() bool {
		return QueueLength.Load() == 0 && !crController.IsRunningPendingRequestQueue.Load()
	})

	mu.Lock()
	defer mu.Unlock()
	out.after = store["k"]
	out.appliedAfter = append([]string(nil), applied...)
	return out
}

// When the backend reports the order in which it applied each request, the
// replay follows it and the recovered state equals the pre-failure state.
func TestReplayFollowsBackendApplyOrder(t *testing.T) {
	got := runReplayOrderScenario(t, true)
	if got.after != got.before {
		t.Errorf("state diverged after recovery: k=%q before the failure, k=%q after the replay "+
			"(backend applied %v before the crash, replay applied %v)",
			got.before, got.after, got.appliedBefore, got.appliedAfter)
	}
	if strings.Join(got.appliedAfter, "") != strings.Join(got.appliedBefore, "") {
		t.Errorf("replay applied %v, want the original apply order %v", got.appliedAfter, got.appliedBefore)
	}
}

// KNOWN LIMITATION (documented, skipped by default). A backend that does NOT
// report its apply order leaves the replay with only the request numbers, so it
// re-applies overlapping non-commuting requests in the order the interceptor saw
// them, not the order the backend executed them: the recovered state can differ
// from the pre-failure one. Run with RUN_KNOWN_BUG_TESTS=1 to reproduce.
func TestReplayWithoutApplyOrderDiverges(t *testing.T) {
	if os.Getenv("RUN_KNOWN_BUG_TESTS") == "" {
		t.Skip("known limitation: a backend that reports no apply order is replayed in request-number order; set RUN_KNOWN_BUG_TESTS=1 to reproduce")
	}
	got := runReplayOrderScenario(t, false)
	if got.after != got.before {
		t.Errorf("state diverged after recovery: k=%q before the failure, k=%q after the replay "+
			"(backend applied %v before the crash, replay applied %v)",
			got.before, got.after, got.appliedBefore, got.appliedAfter)
	}
}

func TestParseApplyOrder(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want uint64
	}{{"", 0}, {"42", 42}, {" 7 ", 7}, {"0", 0}, {"-1", 0}, {"abc", 0}, {"18446744073709551615", 18446744073709551615}} {
		h := http.Header{}
		if tc.in != "" {
			h.Set(config.ApplyOrderHeader, tc.in)
		}
		if got := parseApplyOrder(h); got != tc.want {
			t.Errorf("parseApplyOrder(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestSendRequestReadsApplyOrder(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.URL.Query().Get("order"); v != "" {
			w.Header().Set(config.ApplyOrderHeader, v)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(backend.Close)
	t.Setenv("APPLICATION_URL", backend.URL)
	t.Setenv("DIRECT_APPLICATION_URL", "")
	t.Cleanup(DrainConnections)

	for _, tc := range []struct {
		query string
		want  uint64
	}{{"order=42", 42}, {"order=junk", 0}, {"", 0}} {
		res := sendRequest(config.RequestData{Method: http.MethodPost, Path: "/", Query: tc.query}, 1)
		if res.Status != http.StatusOK || res.ApplyOrder != tc.want {
			t.Errorf("query %q: result = %+v, want status 200 and ApplyOrder %d", tc.query, res, tc.want)
		}
	}
}

func TestStatsHandler(t *testing.T) {
	config.TakeReprocessableRequests()
	t.Cleanup(func() { config.TakeReprocessableRequests() })
	a := config.SaveRequestToBuffer(config.RequestData{Method: "POST"})
	b := config.SaveRequestToBuffer(config.RequestData{Method: "POST"})
	config.UpdateRequestToProcessed(a)
	_ = b

	w := httptest.NewRecorder()
	StatsHandler(w, httptest.NewRequest(http.MethodGet, "/_internal/stats", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("GET = %d, content-type %q", w.Code, w.Header().Get("Content-Type"))
	}
	got := CollectStats()
	if got.Buffer.Pending != 1 || got.Buffer.Processed != 1 || got.Buffer.Reprocessable != 2 {
		t.Errorf("buffer = %+v, want 1 pending, 1 processed, 2 reprocessable", got.Buffer)
	}
	if got.Buffer.LatestRequest < b {
		t.Errorf("latest request = %d, want >= %d", got.Buffer.LatestRequest, b)
	}
	for _, field := range []string{`"snapshot_watermark"`, `"queue_length"`, `"state_regressions"`, `"canary_advance_failed"`} {
		if !strings.Contains(w.Body.String(), field) {
			t.Errorf("response is missing %s: %s", field, w.Body.String())
		}
	}

	w = httptest.NewRecorder()
	StatsHandler(w, httptest.NewRequest(http.MethodPost, "/_internal/stats", nil))
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST = %d, want 405", w.Code)
	}
}

// With MAX_BUFFERED_REQUESTS reached, new state-changing requests are refused
// with 503 before they reach the application; reads are unaffected; and the
// recovery replay is never refused.
func TestBufferLimitRefusesNewWritesWith503ButNeverTheReplay(t *testing.T) {
	var hits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(backend.Close)
	startQueue(t, backend.URL, true)
	t.Setenv("MAX_BUFFERED_REQUESTS", "2")
	crController.RegisterReprocessCallback(AddToQueueForReprocess)
	t.Cleanup(func() {
		crController.RegisterReprocessCallback(nil)
		config.TakeReprocessableRequests()
	})
	config.TakeReprocessableRequests()

	post := func() int {
		w := httptest.NewRecorder()
		Handler(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("key=k&value=v")))
		return w.Code
	}
	rejected := crController.Metrics.RejectedRequests.Load()

	for i := 0; i < 2; i++ {
		if got := post(); got != http.StatusOK {
			t.Fatalf("write %d below the limit = %d, want 200", i, got)
		}
	}
	hitsBefore := hits.Load()
	if got := post(); got != http.StatusServiceUnavailable {
		t.Fatalf("write at the limit = %d, want 503", got)
	}
	if hits.Load() != hitsBefore {
		t.Fatal("a refused write reached the application")
	}
	if crController.Metrics.RejectedRequests.Load() != rejected+1 {
		t.Fatal("refusal was not counted")
	}

	w := httptest.NewRecorder()
	Handler(w, httptest.NewRequest(http.MethodGet, "/?key=k", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("read at the limit = %d, want 200 (reads are not buffered)", w.Code)
	}

	// Pause the queue, start a replay (it takes both entries out of the buffer
	// and queues them), then let new client traffic fill the freed slots. When
	// the queue resumes the buffer is full, yet the replay must not be refused.
	crController.IsDoingSnapshot.Store(true)
	if n := crController.ReplayBufferedRequests(); n != 2 {
		t.Fatalf("replayed %d, want 2", n)
	}
	for i := 0; i < 2; i++ {
		if _, ok := config.TrySaveRequestToBuffer(config.RequestData{Method: http.MethodPost}, 2); !ok {
			t.Fatalf("new write %d refused although the replay freed its slots", i)
		}
	}
	if _, ok := config.TrySaveRequestToBuffer(config.RequestData{Method: http.MethodPost}, 2); ok {
		t.Fatal("buffer should be full")
	}
	hitsBeforeReplay := hits.Load()
	crController.IsDoingSnapshot.Store(false)
	waitFor(t, "replay to drain", func() bool {
		return QueueLength.Load() == 0 && !crController.IsRunningPendingRequestQueue.Load()
	})
	if got := hits.Load() - hitsBeforeReplay; got != 2 {
		t.Fatalf("replay reached the application %d times, want 2 (it was refused by the buffer cap)", got)
	}
	if got := len(config.GetReprocessableRequests()); got != 4 {
		t.Fatalf("buffer holds %d requests, want 4: 2 new + 2 re-registered by the replay", got)
	}
	if got := post(); got != http.StatusServiceUnavailable {
		t.Fatalf("write with the buffer over the limit = %d, want 503", got)
	}

	if s := CollectStats(); s.Buffer.Limit != 2 || s.Buffer.Total != 4 || s.Counters.RejectedRequests < 2 {
		t.Fatalf("stats = limit %d, total %d, rejected %d", s.Buffer.Limit, s.Buffer.Total, s.Counters.RejectedRequests)
	}
}

// TestReplayRetriesTransientErrorsAndPreservesOrder verifies that when the
// restored backend transiently returns 503/500 right after becoming Ready,
// processQueue retries instead of silently dropping the replay request.
func TestReplayRetriesTransientErrorsAndPreservesOrder(t *testing.T) {
	origDelay, origMax := replayRetryBaseDelay, replayMaxRetries
	replayRetryBaseDelay = 5 * 1e6 // 5ms
	replayMaxRetries = 5
	t.Cleanup(func() {
		replayRetryBaseDelay = origDelay
		replayMaxRetries = origMax
		ClearQueuesForTest()
		crController.RegisterReprocessCallback(nil)
		crController.RegisterReprocessBatchCallback(nil)
		config.ResetRequestBufferForTest()
		crController.ResetRestoreStateForTest()
	})

	config.ResetRequestBufferForTest()
	crController.ResetRestoreStateForTest()
	ClearQueuesForTest()
	crController.Metrics.ReplayRetries.Store(0)

	var (
		mu       sync.Mutex
		attempts = map[string]int{}
		applied  []string
	)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		mu.Lock()
		attempts[p]++
		att := attempts[p]
		if p == "/1" && att <= 2 {
			mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		applied = append(applied, p)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(backend.Close)
	startQueue(t, backend.URL, true)

	crController.RegisterReprocessCallback(AddToQueueForReprocess)
	crController.RegisterReprocessBatchCallback(PrependToQueueForReprocess)

	for _, p := range []string{"/1", "/2", "/3"} {
		n := config.SaveRequestToBuffer(config.RequestData{Method: http.MethodPost, Path: p})
		config.UpdateRequestToProcessed(n)
	}

	if n := crController.ReplayBufferedRequests(); n != 3 {
		t.Fatalf("replayed %d, want 3", n)
	}
	waitFor(t, "replay with retries to drain", func() bool {
		return QueueLength.Load() == 0 && !crController.IsRunningPendingRequestQueue.Load()
	})

	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(applied, ","); got != "/1,/2,/3" {
		t.Fatalf("applied = %q, want \"/1,/2,/3\"", got)
	}
	if crController.Metrics.ReplayRetries.Load() < 2 {
		t.Fatalf("expected >=2 replay retries recorded, got %d", crController.Metrics.ReplayRetries.Load())
	}
	if got := len(config.GetReprocessableRequests()); got != 3 {
		t.Fatalf("expected 3 re-registered buffer entries after replay, got %d", got)
	}
}

// TestMidReplayCrashPreservesOrderAcrossSecondRestore simulates a replacement
// Pod crashing mid-replay after applying /1 and rejecting /2 with 503 while
// [/3, /4] remain in replayQueue. On the next recovery, the re-taken /1 must
// be prepended ahead of [/2, /3, /4] so Pod #3 executes exact order /1..4.
func TestMidReplayCrashPreservesOrderAcrossSecondRestore(t *testing.T) {
	origDelay, origMax := replayRetryBaseDelay, replayMaxRetries
	replayRetryBaseDelay = 5 * 1e6 // 5ms
	replayMaxRetries = 5
	t.Cleanup(func() {
		replayRetryBaseDelay = origDelay
		replayMaxRetries = origMax
		ClearQueuesForTest()
		crController.RegisterReprocessCallback(nil)
		crController.RegisterReprocessBatchCallback(nil)
		config.ResetRequestBufferForTest()
		crController.ResetRestoreStateForTest()
	})

	config.ResetRequestBufferForTest()
	crController.ResetRestoreStateForTest()
	ClearQueuesForTest()

	var (
		mu         sync.Mutex
		pod3Active bool
		applied3   []string
		crashHit   = make(chan struct{})
		crashOnce  sync.Once
	)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		mu.Lock()
		isPod3 := pod3Active
		mu.Unlock()

		if !isPod3 {
			if p == "/1" {
				w.WriteHeader(http.StatusOK)
				return
			}
			// Pod #2 crashes right as /2 arrives: Operator calls BeginRestore()!
			crController.BeginRestore()
			crashOnce.Do(func() { close(crashHit) })
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		mu.Lock()
		applied3 = append(applied3, p)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(backend.Close)
	startQueue(t, backend.URL, true)

	crController.RegisterReprocessCallback(AddToQueueForReprocess)
	crController.RegisterReprocessBatchCallback(PrependToQueueForReprocess)

	for _, p := range []string{"/1", "/2", "/3", "/4"} {
		n := config.SaveRequestToBuffer(config.RequestData{Method: http.MethodPost, Path: p})
		config.UpdateRequestToProcessed(n)
	}

	// First crash recovery onto Pod #2
	_ = crController.BeginRestore()
	if n := crController.ReplayBufferedRequests(); n != 4 {
		t.Fatalf("first replay queued %d, want 4", n)
	}
	crController.SetContainerUnavailable(false)

	// Wait until Pod #2 crashes on /2 and processQueue halts with [/2, /3, /4] in replayQueue
	receive(t, crashHit)
	waitFor(t, "queue worker to pause after mid-replay crash", func() bool {
		return !crController.IsRunningPendingRequestQueue.Load() && ReplayQueueLength() == 3
	})

	// Pod #3 comes up fresh from base image (wm=0) -> ReplayBufferedRequests prepends [/1] ahead of [/2, /3, /4]
	mu.Lock()
	pod3Active = true
	mu.Unlock()
	if n := crController.ReplayBufferedRequests(); n != 1 {
		t.Fatalf("second replay expected 1 re-registered item (/1) from buffer, got %d", n)
	}
	crController.SetContainerUnavailable(false)

	waitFor(t, "Pod #3 full replay to drain", func() bool {
		return QueueLength.Load() == 0 && !crController.IsRunningPendingRequestQueue.Load()
	})

	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(applied3, ","); got != "/1,/2,/3,/4" {
		t.Fatalf("Pod #3 applied = %q, want \"/1,/2,/3,/4\"", got)
	}
}
