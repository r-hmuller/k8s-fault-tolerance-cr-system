package config

import (
	"sync"
	"sync/atomic"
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

// A request still in flight when the snapshot was taken (drain timeout) can
// finish after the watermark passed its number. The checkpoint may not hold its
// effect, so it must stay reprocessable and survive the GC until a LATER
// snapshot completes.
func TestLateProcessedStaysReprocessableUntilNextSnapshot(t *testing.T) {
	resetBuffer()
	t.Setenv("CHECKPOINT_ENABLED", "true")

	normal := SaveRequestToBuffer(RequestData{})
	late := SaveRequestToBuffer(RequestData{})
	UpdateRequestToProcessed(normal)

	UpdateRequestsToSnapshoted(late) // snapshot completes with `late` still in flight
	UpdateRequestToProcessed(late)   // ...and it finishes only now

	got := GetReprocessableRequests()
	if len(got) != 1 || got[0].RequestNumber != late {
		t.Fatalf("after late finish got %d reprocessable, want only the late request", len(got))
	}
	if st := got[0].State(); st != Processed {
		t.Fatalf("late request state = %d, want Processed", st)
	}
	if p, pr, s := GetRequestStats(); p != 0 || pr != 1 || s != 1 {
		t.Fatalf("stats = %d/%d/%d, want 0/1/1", p, pr, s)
	}

	clearRequestsOnce()
	if got := GetReprocessableRequests(); len(got) != 1 {
		t.Fatalf("GC dropped the late request (%d left)", len(got))
	}

	// A later completed snapshot covers it.
	UpdateRequestsToSnapshoted(GetLatestRequestNumber())
	if got := GetReprocessableRequests(); len(got) != 0 {
		t.Fatalf("late request still reprocessable after the next snapshot (%d)", len(got))
	}
	clearRequestsOnce()
	if p, pr, s := GetRequestStats(); p+pr+s != 0 {
		t.Fatalf("buffer not empty after GC: %d/%d/%d", p, pr, s)
	}
}

// A request that finishes BEFORE the snapshot completes is the normal case and
// must not be treated as late.
func TestProcessedBeforeSnapshotIsNotLate(t *testing.T) {
	resetBuffer()
	n := SaveRequestToBuffer(RequestData{})
	UpdateRequestToProcessed(n)
	UpdateRequestsToSnapshoted(n)
	if got := GetReprocessableRequests(); len(got) != 0 {
		t.Fatalf("%d reprocessable, want 0", len(got))
	}
}

func nums(rs []*BufferedRequest) []uint64 {
	var out []uint64
	for _, r := range rs {
		out = append(out, r.RequestNumber)
	}
	return out
}

// The replay follows the order the backend reported (applyOrder); requests with
// no determinant come after, by request number.
func TestReprocessableFollowsApplyOrder(t *testing.T) {
	resetBuffer()
	n1 := SaveRequestToBuffer(RequestData{})
	n2 := SaveRequestToBuffer(RequestData{})
	n3 := SaveRequestToBuffer(RequestData{}) // stays Pending: in flight, no determinant
	n4 := SaveRequestToBuffer(RequestData{})
	n5 := SaveRequestToBuffer(RequestData{})
	UpdateRequestToProcessedWithOrder(n1, 30)
	UpdateRequestToProcessedWithOrder(n2, 10)
	UpdateRequestToProcessed(n4) // processed, backend reported nothing
	UpdateRequestToProcessedWithOrder(n5, 20)

	got := nums(GetReprocessableRequests())
	want := []uint64{n2, n5, n1, n3, n4} // 10, 20, 30, then unknown by number
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("replay order = %v, want %v", got, want)
		}
	}
	if o := GetReprocessableRequests()[0].ApplyOrder(); o != 10 {
		t.Fatalf("ApplyOrder() = %d, want 10", o)
	}
}

// A backend that reports nothing keeps the plain request-number order.
func TestReprocessableWithoutApplyOrderKeepsRequestOrder(t *testing.T) {
	resetBuffer()
	var want []uint64
	for i := 0; i < 20; i++ {
		n := SaveRequestToBuffer(RequestData{})
		if i%2 == 0 {
			UpdateRequestToProcessed(n)
		}
		want = append(want, n)
	}
	got := nums(TakeReprocessableRequests())
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

// Stats, the replay set and State() must agree on every request, whatever mix of
// Pending / Processed / late / Snapshoted the buffer holds: they share stateAt.
func TestViewsOfTheBufferAgree(t *testing.T) {
	resetBuffer()
	t.Setenv("CHECKPOINT_ENABLED", "true")
	for i := 0; i < 40; i++ {
		n := SaveRequestToBuffer(RequestData{})
		if i%2 == 0 {
			UpdateRequestToProcessed(n)
		}
		switch i {
		case 10:
			UpdateRequestsToSnapshoted(n) // everything so far is covered...
		case 15:
			UpdateRequestToProcessed(5) // ...but #5 finishes again after that snapshot: late
		case 25:
			UpdateRequestsToSnapshoted(n) // a later snapshot covers the late one
		}
	}
	// Request #8 was Pending at the snapshots and finishes after both: late now.
	UpdateRequestToProcessed(8)

	want := map[int]int{}
	var wantReprocessable []uint64
	for i := range shards {
		for _, r := range shards[i].m {
			st := r.State()
			want[st]++
			if st != Snapshoted {
				wantReprocessable = append(wantReprocessable, r.RequestNumber)
			}
		}
	}
	pending, processed, snapshoted := GetRequestStats()
	if pending != want[Pending] || processed != want[Processed] || snapshoted != want[Snapshoted] {
		t.Fatalf("GetRequestStats = %d/%d/%d, State() says %d/%d/%d", pending, processed, snapshoted,
			want[Pending], want[Processed], want[Snapshoted])
	}
	if got := len(GetReprocessableRequests()); got != len(wantReprocessable) {
		t.Fatalf("replay set has %d entries, State() != Snapshoted for %d", got, len(wantReprocessable))
	}

	// The GC removes exactly the Snapshoted ones when checkpoint is on.
	clearRequestsOnce()
	left := 0
	for i := range shards {
		left += len(shards[i].m)
	}
	if left != len(wantReprocessable) {
		t.Fatalf("after GC %d entries remain, want the %d that are not Snapshoted", left, len(wantReprocessable))
	}
}

func countEntries() int64 {
	var n int64
	for i := range shards {
		shards[i].mu.RLock()
		n += int64(len(shards[i].m))
		shards[i].mu.RUnlock()
	}
	return n
}

func TestTrySaveRespectsLimitAndSlotsAreFreed(t *testing.T) {
	resetBuffer()
	t.Setenv("CHECKPOINT_ENABLED", "true")
	var nums []uint64
	for i := 0; i < 3; i++ {
		n, ok := TrySaveRequestToBuffer(RequestData{}, 3)
		if !ok {
			t.Fatalf("request %d refused below the limit", i)
		}
		nums = append(nums, n)
	}
	if _, ok := TrySaveRequestToBuffer(RequestData{}, 3); ok {
		t.Fatal("4th request admitted at limit 3")
	}
	if GetBufferedCount() != 3 || GetLatestRequestNumber() != 3 {
		t.Fatalf("a refused request left a trace: count=%d latest=%d", GetBufferedCount(), GetLatestRequestNumber())
	}

	RemoveRequestFromBuffer(nums[0])
	RemoveRequestFromBuffer(nums[0]) // removing twice must not free a second slot
	if _, ok := TrySaveRequestToBuffer(RequestData{}, 3); !ok {
		t.Fatal("slot freed by RemoveRequestFromBuffer was not reusable")
	}
	if _, ok := TrySaveRequestToBuffer(RequestData{}, 3); ok {
		t.Fatal("double remove freed an extra slot")
	}

	// A replay takes entries out and re-registers them without the cap.
	taken := TakeReprocessableRequests()
	if GetBufferedCount() != 0 {
		t.Fatalf("count after Take = %d, want 0", GetBufferedCount())
	}
	for _, r := range taken {
		SaveRequestToBuffer(r.Data)
	}
	if GetBufferedCount() != int64(len(taken)) {
		t.Fatalf("count after re-registering = %d, want %d", GetBufferedCount(), len(taken))
	}

	// The GC frees snapshotted entries.
	UpdateRequestsToSnapshoted(GetLatestRequestNumber())
	clearRequestsOnce()
	if GetBufferedCount() != 0 {
		t.Fatalf("count after GC = %d, want 0", GetBufferedCount())
	}
	if _, ok := TrySaveRequestToBuffer(RequestData{}, 3); !ok {
		t.Fatal("slots were not freed by the GC")
	}
}

// Under concurrency the limit is never overshot and the counter always matches
// the real number of entries.
func TestTrySaveNeverOvershootsUnderConcurrency(t *testing.T) {
	resetBuffer()
	const limit, workers, attempts = 100, 32, 50
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < attempts; i++ {
				if _, ok := TrySaveRequestToBuffer(RequestData{}, limit); ok {
					admitted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if admitted.Load() != limit {
		t.Fatalf("admitted %d requests, want exactly %d", admitted.Load(), limit)
	}
	if GetBufferedCount() != limit || countEntries() != limit {
		t.Fatalf("counter=%d real=%d, want %d", GetBufferedCount(), countEntries(), limit)
	}
}

// The counter must match the real entry count after any mix of operations.
func TestBufferedCountMatchesEntries(t *testing.T) {
	resetBuffer()
	t.Setenv("CHECKPOINT_ENABLED", "false")
	for i := 0; i < 500; i++ {
		n := SaveRequestToBuffer(RequestData{})
		if i%3 == 0 {
			UpdateRequestToProcessed(n)
		}
		if i%50 == 49 {
			UpdateRequestsToSnapshoted(n - 10)
			clearRequestsOnce()
		}
		if i%97 == 0 {
			RemoveRequestFromBuffer(n)
		}
		if i%200 == 199 {
			TakeReprocessableRequests()
		}
		if GetBufferedCount() != countEntries() {
			t.Fatalf("step %d: counter=%d real=%d", i, GetBufferedCount(), countEntries())
		}
	}
}
