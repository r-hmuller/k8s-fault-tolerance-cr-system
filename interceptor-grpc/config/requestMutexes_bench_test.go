package config

import (
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Baseline benchmarks for the request buffer (requestMutexes.go).
// Run: go test ./config -run '^$' -bench . -benchmem -race=false
// Add -cpu 1,4,8 to see how contention scales.

func sampleData() RequestData {
	return RequestData{
		Method: "POST",
		Path:   "/api/items",
		Query:  "a=1",
		Header: http.Header{"Content-Type": {"application/json"}},
		Body:   make([]byte, 1024),
	}
}

// populate fills the buffer with n requests: half Processed, half Pending.
func populate(n int) {
	resetBuffer()
	d := sampleData()
	for i := 0; i < n; i++ {
		num := SaveRequestToBuffer(d)
		if i%2 == 0 {
			UpdateRequestToProcessed(num)
		}
	}
}

// Hot path: every incoming request does Save + UpdateToProcessed.
func BenchmarkSaveAndProcess(b *testing.B) {
	resetBuffer()
	d := sampleData()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			num := SaveRequestToBuffer(d)
			UpdateRequestToProcessed(num)
		}
	})
}

// Cost of the snapshot transition alone, as a function of buffer size.
// Steady-state: after the first pass every entry is already Snapshoted, and
// the function still Range+Store+Lock's each one, which is the point.
func BenchmarkUpdateRequestsToSnapshoted(b *testing.B) {
	for _, n := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			populate(n)
			latest := GetLatestRequestNumber()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				UpdateRequestsToSnapshoted(latest)
			}
		})
	}
}

// Same hot path as BenchmarkSaveAndProcess, but a background goroutine keeps
// taking "snapshots" over a pre-filled buffer. Compare ns/op against the
// unloaded run to see how much the snapshot sweep hurts request latency.
func BenchmarkSaveAndProcessDuringSnapshot(b *testing.B) {
	for _, preload := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("preload=%d", preload), func(b *testing.B) {
			populate(preload)
			d := sampleData()

			var stop atomic.Bool
			var wg sync.WaitGroup
			var sweeps atomic.Int64
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					UpdateRequestsToSnapshoted(GetLatestRequestNumber())
					sweeps.Add(1)
					time.Sleep(time.Millisecond)
				}
			}()

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					num := SaveRequestToBuffer(d)
					UpdateRequestToProcessed(num)
				}
			})
			b.StopTimer()
			stop.Store(true)
			wg.Wait()
			b.ReportMetric(float64(sweeps.Load()), "sweeps")
		})
	}
}

// Recovery path: collect + sort everything not yet snapshotted.
func BenchmarkGetReprocessableRequests(b *testing.B) {
	for _, n := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			populate(n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = GetReprocessableRequests()
			}
		})
	}
}

func BenchmarkGetRequestStats(b *testing.B) {
	for _, n := range []int{1_000, 100_000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			populate(n)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				GetRequestStats()
			}
		})
	}
}

// One GC pass over a buffer where every entry is already Snapshoted.
// Setup (populate + snapshot) is excluded from the timing.
func BenchmarkClearOnce(b *testing.B) {
	t := b
	t.Setenv("CHECKPOINT_ENABLED", "true")
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				populate(n)
				UpdateRequestsToSnapshoted(GetLatestRequestNumber())
				b.StartTimer()
				clearRequestsOnce()
			}
		})
	}
}

// The replay as crController runs it (see takeAndRefill in the reset file):
// get/take the reprocessable set and re-register each entry.
func BenchmarkReplayFull(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				populate(n)
				b.StartTimer()
				takeAndRefill()
			}
		})
	}
}
