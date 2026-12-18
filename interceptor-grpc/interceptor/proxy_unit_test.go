package interceptor

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"interceptor-grpc/config"
	"interceptor-grpc/crController"
)

func drainTestQueues() {
	for {
		if _, err := GetRequestFromQueue(); err != nil {
			break
		}
	}
}

func TestBuildUpstreamURLOmitsTrailingQuestionMark(t *testing.T) {
	cases := []struct {
		base, path, query, want string
	}{
		{"http://llama:8080", "/v1/chat/completions", "", "http://llama:8080/v1/chat/completions"},
		{"http://llama:8080/", "/v1/chat/completions", "", "http://llama:8080/v1/chat/completions"},
		{"http://llama:8080", "v1/models", "", "http://llama:8080/v1/models"},
		{"http://llama:8080", "/slots/0", "action=restore", "http://llama:8080/slots/0?action=restore"},
	}

	for _, tc := range cases {
		got := buildUpstreamURL(tc.base, tc.path, tc.query)
		if got != tc.want {
			t.Fatalf("buildUpstreamURL(%q, %q, %q) = %q, want %q", tc.base, tc.path, tc.query, got, tc.want)
		}
	}
}

func TestWriteResultPreservesResponseHeadersAndStripsHopByHop(t *testing.T) {
	rec := httptest.NewRecorder()
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json; charset=utf-8")
	hdr.Set("X-Session-Id", "sess-42")
	hdr.Set("Connection", "keep-alive")
	hdr.Set("Transfer-Encoding", "chunked")

	writeResult(rec, config.Result{
		Status: http.StatusOK,
		Header: hdr,
		Body:   []byte(`{"choices":[{"text":"ok"}]}`),
	})

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type=%q, want application/json; charset=utf-8", got)
	}
	if got := rec.Header().Get("X-Session-Id"); got != "sess-42" {
		t.Fatalf("X-Session-Id=%q, want sess-42", got)
	}
	if got := rec.Header().Get("Connection"); got != "" {
		t.Fatalf("hop-by-hop Connection header leaked: %q", got)
	}
	if got := rec.Header().Get("Transfer-Encoding"); got != "" {
		t.Fatalf("hop-by-hop Transfer-Encoding header leaked: %q", got)
	}
	if rec.Body.String() != `{"choices":[{"text":"ok"}]}` {
		t.Fatalf("unexpected body: %q", rec.Body.String())
	}
}

func TestPriorityQueueDrainsReplayBeforeLiveTraffic(t *testing.T) {
	drainTestQueues()
	t.Cleanup(drainTestQueues)

	liveCh1 := make(chan config.Result, 1)
	liveCh2 := make(chan config.Result, 1)

	// Live requests arrive first while the backend is recovering.
	AddRequestToQueue(QueueHttpRequest{Data: config.RequestData{Method: "POST", Path: "/live-1"}, RespCh: liveCh1})
	AddRequestToQueue(QueueHttpRequest{Data: config.RequestData{Method: "POST", Path: "/live-2"}, RespCh: liveCh2})

	// Replay requests are added afterward by recovery.
	AddToQueueForReprocess(config.RequestData{Method: "POST", Path: "/replay-1"})
	AddToQueueForReprocess(config.RequestData{Method: "POST", Path: "/replay-2"})

	if ReplayQueueLength() != 2 || LiveQueueLength() != 2 || QueueLength.Load() != 4 {
		t.Fatalf("unexpected lengths: replay=%d live=%d total=%d", ReplayQueueLength(), LiveQueueLength(), QueueLength.Load())
	}

	wantOrder := []string{"/replay-1", "/replay-2", "/live-1", "/live-2"}
	for i, want := range wantOrder {
		got, err := GetRequestFromQueue()
		if err != nil {
			t.Fatalf("dequeue %d error: %v", i, err)
		}
		if got.Data.Path != want {
			t.Fatalf("dequeue %d path=%q, want %q", i, got.Data.Path, want)
		}
	}

	if QueueLength.Load() != 0 || ReplayQueueLength() != 0 || LiveQueueLength() != 0 {
		t.Fatalf("expected empty queues, got total=%d replay=%d live=%d", QueueLength.Load(), ReplayQueueLength(), LiveQueueLength())
	}
}

func TestCollectStatsExposesArtifactMetrics(t *testing.T) {
	origSize := crController.Metrics.LastArtifactSizeBytes.Swap(128 * 1024 * 1024)
	origPub := crController.Metrics.LastPublishDurationMs.Swap(3450)
	t.Cleanup(func() {
		crController.Metrics.LastArtifactSizeBytes.Store(origSize)
		crController.Metrics.LastPublishDurationMs.Store(origPub)
	})

	stats := CollectStats()
	if stats.Counters.LastArtifactSizeBytes != 128*1024*1024 {
		t.Fatalf("LastArtifactSizeBytes=%d, want %d", stats.Counters.LastArtifactSizeBytes, 128*1024*1024)
	}
	if stats.Counters.LastPublishDurationMs != 3450 {
		t.Fatalf("LastPublishDurationMs=%d, want 3450", stats.Counters.LastPublishDurationMs)
	}
}
