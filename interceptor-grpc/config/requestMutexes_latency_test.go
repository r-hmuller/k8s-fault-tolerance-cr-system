package config

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Tail-latency measurement for the request buffer hot path
// (SaveRequestToBuffer + UpdateRequestToProcessed) while a background
// goroutine runs a sweep (UpdateRequestsToSnapshoted or GetReprocessableRequests).
//
// Opt-in so it does not slow the normal suite:
//   LATENCY_TEST=1 go test ./config -run TestHotPathLatency -v -count=1

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

func measureHotPath(workers int, dur time.Duration, background func()) (ops int, lat []time.Duration) {
	var stop atomic.Bool
	var wg sync.WaitGroup
	per := make([][]time.Duration, workers)
	d := sampleData()

	var bg sync.WaitGroup
	if background != nil {
		bg.Add(1)
		go func() {
			defer bg.Done()
			for !stop.Load() {
				background()
				time.Sleep(time.Millisecond)
			}
		}()
	}

	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			buf := make([]time.Duration, 0, 1<<20)
			<-start
			for !stop.Load() {
				t0 := time.Now()
				num := SaveRequestToBuffer(d)
				UpdateRequestToProcessed(num)
				buf = append(buf, time.Since(t0))
			}
			per[w] = buf
		}(w)
	}
	close(start)
	time.Sleep(dur)
	stop.Store(true)
	wg.Wait()
	bg.Wait()

	for _, b := range per {
		lat = append(lat, b...)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	return len(lat), lat
}

// gcPass simulates the periodic ClearRequestsMap cycle under live traffic:
// a batch of requests is buffered, a snapshot completes, the GC runs.
func gcPass() {
	d := sampleData()
	for i := 0; i < 20_000; i++ {
		UpdateRequestToProcessed(SaveRequestToBuffer(d))
	}
	UpdateRequestsToSnapshoted(GetLatestRequestNumber())
	clearRequestsOnce()
}

func TestHotPathLatency(t *testing.T) {
	if os.Getenv("LATENCY_TEST") == "" {
		t.Skip("set LATENCY_TEST=1 to run")
	}
	t.Setenv("CHECKPOINT_ENABLED", "true")
	workers := runtime.GOMAXPROCS(0)
	const dur = 3 * time.Second

	type scenario struct {
		name string
		bg   func()
	}
	scenarios := []scenario{
		{"baseline (no sweep)", nil},
		{"snapshot sweep", func() { UpdateRequestsToSnapshoted(GetLatestRequestNumber()) }},
		{"replay (GetReprocessable)", func() { _ = GetReprocessableRequests() }},
		{"replay (full, as crController)", takeAndRefill},
		{"GC pass (Update+Clear)", gcPass},
	}

	for _, preload := range []int{10_000, 100_000} {
		t.Logf("--- preload=%d, workers=%d, %s per scenario ---", preload, workers, dur)
		t.Logf("%-28s %10s %10s %10s %10s %10s %10s", "scenario", "ops", "p50", "p99", "p99.9", "p99.99", "max")
		for _, s := range scenarios {
			populate(preload)
			n, lat := measureHotPath(workers, dur, s.bg)
			t.Log(fmt.Sprintf("%-28s %10d %10s %10s %10s %10s %10s", s.name, n,
				pct(lat, 0.50), pct(lat, 0.99), pct(lat, 0.999), pct(lat, 0.9999), lat[len(lat)-1]))
		}
	}
}
