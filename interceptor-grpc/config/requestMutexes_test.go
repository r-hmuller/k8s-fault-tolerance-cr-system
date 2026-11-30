package config

import (
	"sync"
	"testing"
)

func TestWatermarkSemantics(t *testing.T) {
	resetBuffer()
	var nums []uint64
	for i := 0; i < 10; i++ {
		n := SaveRequestToBuffer(RequestData{Method: "POST"})
		if i%2 == 0 {
			UpdateRequestToProcessed(n)
		}
		nums = append(nums, n)
	}

	if p, pr, s := GetRequestStats(); p != 5 || pr != 5 || s != 0 {
		t.Fatalf("stats before snapshot = %d/%d/%d, want 5/5/0", p, pr, s)
	}

	UpdateRequestsToSnapshoted(nums[4])
	UpdateRequestsToSnapshoted(nums[2]) // must never move the watermark back

	if p, pr, s := GetRequestStats(); p+pr != 5 || s != 5 {
		t.Fatalf("stats after snapshot = %d/%d/%d, want 5 live / 5 snapshoted", p, pr, s)
	}
	got := GetReprocessableRequests()
	if len(got) != 5 || got[0].RequestNumber != nums[5] {
		t.Fatalf("reprocessable = %d entries starting at %v, want 5 starting at %d", len(got), got[0].RequestNumber, nums[5])
	}
	for i := 1; i < len(got); i++ {
		if got[i-1].RequestNumber >= got[i].RequestNumber {
			t.Fatal("reprocessable requests are not ordered")
		}
	}
	if st := got[0].State(); st != Processed && st != Pending {
		t.Fatalf("unexpected state %d", st)
	}
}

func TestTakeReprocessableIsExclusive(t *testing.T) {
	resetBuffer()
	const total = 5000
	for i := 0; i < total; i++ {
		UpdateRequestToProcessed(SaveRequestToBuffer(RequestData{Method: "POST"}))
	}

	var mu sync.Mutex
	seen := map[uint64]int{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, r := range TakeReprocessableRequests() {
				mu.Lock()
				seen[r.RequestNumber]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(seen) != total {
		t.Fatalf("took %d distinct requests, want %d", len(seen), total)
	}
	for n, c := range seen {
		if c != 1 {
			t.Fatalf("request %d taken %d times", n, c)
		}
	}
	if left := GetReprocessableRequests(); len(left) != 0 {
		t.Fatalf("%d requests left after take", len(left))
	}
}

func TestClearKeepsProcessedWhenCheckpointEnabled(t *testing.T) {
	resetBuffer()
	t.Setenv("CHECKPOINT_ENABLED", "true")
	a := SaveRequestToBuffer(RequestData{})
	b := SaveRequestToBuffer(RequestData{})
	c := SaveRequestToBuffer(RequestData{})
	UpdateRequestToProcessed(a)
	UpdateRequestToProcessed(b)
	UpdateRequestsToSnapshoted(a)

	clearRequestsOnce()

	got := GetReprocessableRequests()
	if len(got) != 2 || got[0].RequestNumber != b || got[1].RequestNumber != c {
		t.Fatalf("after clear got %d entries, want [b c]", len(got))
	}

	t.Setenv("CHECKPOINT_ENABLED", "false")
	clearRequestsOnce() // checkpoint off: Processed (b) is collectable, Pending (c) is not
	got = GetReprocessableRequests()
	if len(got) != 1 || got[0].RequestNumber != c {
		t.Fatalf("with checkpoint off got %d entries, want only the pending one", len(got))
	}
}
