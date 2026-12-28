package crController

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"testing"

	pb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
	"interceptor-grpc/config"
)

// deterministicOracle models an external stateful backend whose applied log is
// completely independent of client history, enabling exact detection of lost
// updates and duplicate applications across recovery sequences.
type deterministicOracle struct {
	applied   []int
	snapshots map[string][]int // immutable digest -> snapshot of applied ops
	mutable   string           // mutable :latest tag pointing to latest uploaded digest
}

func newOracle() *deterministicOracle {
	return &deterministicOracle{
		snapshots: map[string][]int{"base": {}},
		mutable:   "base",
	}
}

func (o *deterministicOracle) apply(op int) {
	o.applied = append(o.applied, op)
}

func (o *deterministicOracle) snapshot(digest string) {
	cp := make([]int, len(o.applied))
	copy(cp, o.applied)
	o.snapshots[digest] = cp
}

func (o *deterministicOracle) publishTag(digest string) {
	o.mutable = digest
}

func (o *deterministicOracle) restoreDigest(digest string) {
	if digest == "" {
		digest = "base"
	}
	src := o.snapshots[digest]
	o.applied = make([]int, len(src))
	copy(o.applied, src)
}

func (o *deterministicOracle) restoreMutableTag() string {
	o.restoreDigest(o.mutable)
	return o.mutable
}

type b1CaseResult struct {
	Sequence         string `json:"sequence"`
	Variant          string `json:"variant"`
	Rep              int    `json:"rep"`
	RestoredImage    string `json:"restored_image"`
	PinnedWatermark  uint64 `json:"pinned_watermark"`
	ReplayedOps      []int  `json:"replayed_ops"`
	FinalAppliedOps  []int  `json:"final_applied_ops"`
	ExpectedOps      []int  `json:"expected_ops"`
	LostOps          []int  `json:"lost_ops"`
	DuplicateOps     []int  `json:"duplicate_ops"`
	InvariantHeld    bool   `json:"invariant_held"`
	StaleCallbacks   uint64 `json:"stale_callbacks_ignored"`
}

func diffOps(expected, got []int) (lost []int, dup []int) {
	counts := make(map[int]int)
	for _, x := range got {
		counts[x]++
	}
	for _, x := range expected {
		if counts[x] == 0 {
			lost = append(lost, x)
		} else if counts[x] > 1 {
			dup = append(dup, x)
		}
	}
	return lost, dup
}

func parseReplayed(paths []string) []int {
	out := make([]int, 0, len(paths))
	for _, p := range paths {
		v, err := strconv.Atoi(p)
		if err == nil {
			out = append(out, v)
		}
	}
	return out
}

// runFullProtocolSequence exercises the real production crController mutex,
// BeginRestore, fencedMaxGen, SetBufferGCBlocked, and ReplayBufferedRequests
// against the external deterministicOracle for all 8 B1 forced event orderings.
func runFullProtocolSequence(t *testing.T, seq string, rep int) b1CaseResult {
	config.ResetRequestBufferForTest()
	ResetRestoreStateForTest()
	Metrics.StaleSnapshotCallbacks.Store(0)

	srv := &server{}
	ctx := context.Background()
	oracle := newOracle()

	recordAndApply := func(first, last int) {
		for i := first; i <= last; i++ {
			n := config.SaveRequestToBuffer(config.RequestData{Path: fmt.Sprint(i)})
			if n != uint64(i) {
				t.Fatalf("%s: unexpected seq %d want %d", seq, n, i)
			}
			oracle.apply(i)
			config.UpdateRequestToProcessed(n)
		}
	}
	reply := func(gen, wm uint64, status, digest string) {
		if status == "completed" && digest != "" {
			oracle.publishTag(digest)
		}
		_, err := srv.Reply(ctx, &pb.ReplySnapshotRequest{
			SnapshotGeneration: gen,
			SnapshotStatus:     status,
			LatestRequest:      wm,
			ImageDigest:        digest,
		})
		if err != nil {
			t.Fatalf("%s: Reply error: %v", seq, err)
		}
	}

	var replayedPaths []string
	RegisterReprocessCallback(func(d config.RequestData) {
		replayedPaths = append(replayedPaths, d.Path)
		if v, err := strconv.Atoi(d.Path); err == nil {
			oracle.apply(v)
		}
	})

	var res RestoreReservation
	expected := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	switch seq {
	case "S1_late_reply_race":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 10)
		BeginSnapshot(2)
		oracle.snapshot("sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})

		// Crash before G2 commits -> Operator pins G1/6
		res = BeginRestore()
		// Late Reply(G2, 10) arrives while replacement Pod restores G1
		reply(2, 10, "completed", "sha256:G2")
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()

	case "S2_g2_commits_before_reserve":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 10)
		BeginSnapshot(2)
		oracle.snapshot("sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})
		reply(2, 10, "completed", "sha256:G2")

		// Crash AFTER G2 commits -> pins G2/10, 0 replays needed
		res = BeginRestore()
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()

	case "S3_duplicate_and_out_of_order_callbacks":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 10)
		BeginSnapshot(2)
		oracle.snapshot("sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})

		res = BeginRestore()
		// Duplicate G1 reply, out-of-order G2 reply, and stale DumpFrozen
		reply(1, 6, "completed", "sha256:G1")
		reply(2, 10, "completed", "sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 1, Status: "frozen"})
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()

	case "S4_gc_between_reserve_and_replay":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 10)
		BeginSnapshot(2)
		oracle.snapshot("sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})

		res = BeginRestore()
		// Aggressive buffer GC attempt while restore is in progress
		config.RunBufferGCOnceForTest()
		reply(2, 10, "completed", "sha256:G2")
		config.RunBufferGCOnceForTest()
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()

	case "S5_crash_before_first_commit":
		expected = []int{1, 2, 3, 4}
		recordAndApply(1, 4)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 1, Status: "frozen"})

		// Crash before any checkpoint ever committed
		res = BeginRestore()
		reply(1, 4, "completed", "sha256:G1")
		oracle.restoreDigest(res.ImageDigest) // empty -> base
		_ = ReplayBufferedRequests()

	case "S6_failed_upload_status":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 10)
		BeginSnapshot(2)
		oracle.snapshot("sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})
		reply(2, 10, "failed", "")

		res = BeginRestore()
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()

	case "S7_crash_mid_mutation_inflight":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 9)
		// Request 10 buffered and in flight (not yet marked processed) when crash hits
		n10 := config.SaveRequestToBuffer(config.RequestData{Path: "10"})
		if n10 != 10 {
			t.Fatalf("expected seq 10 got %d", n10)
		}
		res = BeginRestore()
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()

	case "S8_repeated_crash_during_replay":
		recordAndApply(1, 6)
		BeginSnapshot(1)
		oracle.snapshot("sha256:G1")
		reply(1, 6, "completed", "sha256:G1")

		recordAndApply(7, 10)
		BeginSnapshot(2)
		oracle.snapshot("sha256:G2")
		_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})

		// First crash -> pins G1/6, late G2 arrives and is fenced
		res = BeginRestore()
		reply(2, 10, "completed", "sha256:G2")
		// Second crash occurs before replay executes -> BeginRestore called again
		res2 := BeginRestore()
		if res2.ImageDigest != res.ImageDigest || res2.Watermark != res.Watermark {
			t.Fatalf("second BeginRestore changed pinned reservation: %+v vs %+v", res2, res)
		}
		res = res2
		oracle.restoreDigest(res.ImageDigest)
		_ = ReplayBufferedRequests()
	}

	lost, dup := diffOps(expected, oracle.applied)
	held := reflect.DeepEqual(oracle.applied, expected) && len(lost) == 0 && len(dup) == 0
	img := res.ImageDigest
	if img == "" {
		img = "base"
	}
	return b1CaseResult{
		Sequence:        seq,
		Variant:         "full_protocol",
		Rep:             rep,
		RestoredImage:   img,
		PinnedWatermark: res.Watermark,
		ReplayedOps:     parseReplayed(replayedPaths),
		FinalAppliedOps: oracle.applied,
		ExpectedOps:     expected,
		LostOps:         lost,
		DuplicateOps:    dup,
		InvariantHeld:   held,
		StaleCallbacks:  Metrics.StaleSnapshotCallbacks.Load(),
	}
}

// runAblationControl executes the critical S1 publish-vs-replay race DIRECTLY
// against the production crController code path under three weakened variants
// to isolate why BOTH immutable digest pinning AND generation fencing are
// necessary:
//   - unprotected: mutable tag + pinning/fence disabled in crController (loses 7..10)
//   - ablation_digest_only: immutable digest G1, but fence/pinning disabled (late Reply moves wm->10 -> loses 7..10)
//   - ablation_fence_only: production fence enabled (wm stays 6), but mutable tag pulls G2 -> duplicates 7..10!
func runAblationControl(t *testing.T, variant string, rep int) b1CaseResult {
	config.ResetRequestBufferForTest()
	ResetRestoreStateForTest()
	Metrics.StaleSnapshotCallbacks.Store(0)

	srv := &server{}
	ctx := context.Background()
	oracle := newOracle()
	expected := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	recordAndApply := func(first, last int) {
		for i := first; i <= last; i++ {
			n := config.SaveRequestToBuffer(config.RequestData{Path: fmt.Sprint(i)})
			if n != uint64(i) {
				t.Fatalf("%s: unexpected seq %d want %d", variant, n, i)
			}
			oracle.apply(i)
			config.UpdateRequestToProcessed(n)
		}
	}
	reply := func(gen, wm uint64, status, digest string) {
		if status == "completed" && digest != "" {
			oracle.publishTag(digest)
		}
		_, err := srv.Reply(ctx, &pb.ReplySnapshotRequest{
			SnapshotGeneration: gen,
			SnapshotStatus:     status,
			LatestRequest:      wm,
			ImageDigest:        digest,
		})
		if err != nil {
			t.Fatalf("%s: Reply error: %v", variant, err)
		}
	}

	var replayedPaths []string
	RegisterReprocessCallback(func(d config.RequestData) {
		replayedPaths = append(replayedPaths, d.Path)
		if v, err := strconv.Atoi(d.Path); err == nil {
			oracle.apply(v)
		}
	})

	// G1 committed at 6; requests 7..10 applied; G2 frozen and uploading asynchronously.
	recordAndApply(1, 6)
	BeginSnapshot(1)
	oracle.snapshot("sha256:G1")
	reply(1, 6, "completed", "sha256:G1")

	recordAndApply(7, 10)
	BeginSnapshot(2)
	oracle.snapshot("sha256:G2")
	_, _ = srv.DumpFrozen(ctx, &pb.DumpFrozenRequest{SnapshotGeneration: 2, Status: "frozen"})

	var restoredImg string
	var effectiveWM uint64

	switch variant {
	case "unprotected":
		// Disable both cut pinning and generation fencing in production crController.
		SetProtocolAblationForTest(true, true)
		_ = BeginRestore()
		// Pod starts pulling mutable tag -> gets G1 before G2 finishes upload.
		restoredImg = oracle.restoreMutableTag()
		// Late Reply(G2, 10) arrives and advances watermark to 10 (un-fenced).
		reply(2, 10, "completed", "sha256:G2")
		effectiveWM = config.GetSnapshotWatermark()
		// ReplayBufferedRequests uses unpinned live watermark 10 -> 0 replays!
		_ = ReplayBufferedRequests()

	case "ablation_digest_only":
		// Operator restores immutable digest G1, but proxy has pinning/fencing off.
		SetProtocolAblationForTest(true, true)
		res := BeginRestore()
		restoredImg = res.ImageDigest
		oracle.restoreDigest(restoredImg)
		// Late Reply(G2, 10) advances watermark to 10 before replay runs -> loses 7..10!
		reply(2, 10, "completed", "sha256:G2")
		effectiveWM = config.GetSnapshotWatermark()
		_ = ReplayBufferedRequests()

	case "ablation_fence_only":
		// Proxy keeps full production generation fence ON (wm stays 6),
		// BUT registry upload completes on mutable :latest tag before Pod pull -> pulls G2!
		SetProtocolAblationForTest(false, false)
		res := BeginRestore()
		// Late Reply(G2, 10) updates registry mutable tag, then proxy fences callback!
		reply(2, 10, "completed", "sha256:G2")
		effectiveWM = res.Watermark
		restoredImg = oracle.restoreMutableTag() // pulls G2 (already has 1..10)
		// Production ReplayBufferedRequests replays 7..10 onto G2 -> duplicates 7..10!
		_ = ReplayBufferedRequests()
	}

	ResetRestoreStateForTest()
	lost, dup := diffOps(expected, oracle.applied)
	held := reflect.DeepEqual(oracle.applied, expected) && len(lost) == 0 && len(dup) == 0
	return b1CaseResult{
		Sequence:        "S1_late_reply_race",
		Variant:         variant,
		Rep:             rep,
		RestoredImage:   restoredImg,
		PinnedWatermark: effectiveWM,
		ReplayedOps:     parseReplayed(replayedPaths),
		FinalAppliedOps: oracle.applied,
		ExpectedOps:     expected,
		LostOps:         lost,
		DuplicateOps:    dup,
		InvariantHeld:   held,
		StaleCallbacks:  Metrics.StaleSnapshotCallbacks.Load(),
	}
}

func TestB1ProtocolRaceMatrix(t *testing.T) {
	sequences := []string{
		"S1_late_reply_race",
		"S2_g2_commits_before_reserve",
		"S3_duplicate_and_out_of_order_callbacks",
		"S4_gc_between_reserve_and_replay",
		"S5_crash_before_first_commit",
		"S6_failed_upload_status",
		"S7_crash_mid_mutation_inflight",
		"S8_repeated_crash_during_replay",
	}
	const reps = 5

	var results []b1CaseResult
	fullPass := 0
	fullTotal := 0

	// 8 sequences x 5 reps = 40 deterministic full-protocol runs against real crController
	for _, seq := range sequences {
		for rep := 1; rep <= reps; rep++ {
			r := runFullProtocolSequence(t, seq, rep)
			results = append(results, r)
			fullTotal++
			if r.InvariantHeld {
				fullPass++
			} else {
				t.Errorf("full_protocol FAILED on %s rep %d: applied=%v expected=%v lost=%v dup=%v",
					seq, rep, r.FinalAppliedOps, r.ExpectedOps, r.LostOps, r.DuplicateOps)
			}
		}
	}

	// Control + 2 ablations x 5 reps = 15 deterministic runs exercising real crController
	controlFail := 0
	controlTotal := 0
	for _, variant := range []string{"unprotected", "ablation_digest_only", "ablation_fence_only"} {
		for rep := 1; rep <= reps; rep++ {
			r := runAblationControl(t, variant, rep)
			results = append(results, r)
			controlTotal++
			if !r.InvariantHeld {
				controlFail++
			} else {
				t.Errorf("expected %s to violate invariant on S1_late_reply_race rep %d, but it held", variant, rep)
			}
		}
	}

	t.Logf("B1 SUMMARY: full_protocol=%d/%d invariant held | weakened controls/ablations=%d/%d violated invariant as expected",
		fullPass, fullTotal, controlFail, controlTotal)

	if outPath := os.Getenv("B1_OUT_JSON"); outPath != "" {
		report := map[string]any{
			"suite":                      "B1_publish_vs_replay_deterministic_verification",
			"reps_per_cell":              reps,
			"full_protocol_sequences":    len(sequences),
			"full_protocol_passed":       fullPass,
			"full_protocol_total":        fullTotal,
			"weakened_variants_violated": controlFail,
			"weakened_variants_total":    controlTotal,
			"results":                    results,
		}
		raw, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(outPath, raw, 0644); err != nil {
			t.Fatal(err)
		}
	}
}
