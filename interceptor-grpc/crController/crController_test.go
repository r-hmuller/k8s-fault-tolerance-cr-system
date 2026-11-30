package crController

import (
	"context"
	"testing"

	"interceptor-grpc/config"
	"interceptor-grpc/protos"
)

func isReprocessable(num uint64) bool {
	for _, r := range config.GetReprocessableRequests() {
		if r.RequestNumber == num {
			return true
		}
	}
	return false
}

func sendReply(t *testing.T, status string, latest uint64) {
	t.Helper()
	IsDoingSnapshot.Store(true)
	_, err := (&server{}).Reply(context.Background(), &protos.ReplySnapshotRequest{
		SnapshotStatus: status,
		LatestRequest:  latest,
	})
	if err != nil {
		t.Fatalf("Reply returned error: %v", err)
	}
	if IsDoingSnapshot.Load() {
		t.Fatalf("Reply(%q) did not release traffic", status)
	}
}

// Um snapshot que falhou no daemon não contém as requisições: elas precisam
// continuar reprocessáveis, senão a limpeza periódica as descarta e uma
// restauração posterior as perde.
func TestReplyFailedKeepsRequestsReprocessable(t *testing.T) {
	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/"})
	config.UpdateRequestToProcessed(num)

	sendReply(t, "failed", num)

	if !isReprocessable(num) {
		t.Fatalf("request %d was marked Snapshoted after a failed snapshot", num)
	}
}

func TestReplyCompletedMarksRequestsSnapshoted(t *testing.T) {
	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/"})
	config.UpdateRequestToProcessed(num)

	sendReply(t, "completed", num)

	if isReprocessable(num) {
		t.Fatalf("request %d still reprocessable after a completed snapshot", num)
	}
}

// O canário precisa avançar quando o snapshot conclui, ainda com o tráfego
// bloqueado: senão um restore deste checkpoint antes do próximo tick do canário
// devolve o mesmo valor e a regressão (e o replay) passa despercebida.
func TestReplyCompletedRunsHookBeforeReleasingTraffic(t *testing.T) {
	var calls int
	var gateClosedInHook bool
	RegisterSnapshotCompletedHook(func() {
		calls++
		gateClosedInHook = IsDoingSnapshot.Load()
	})
	t.Cleanup(func() { RegisterSnapshotCompletedHook(func() {}) })

	num := config.SaveRequestToBuffer(config.RequestData{Method: "POST", Path: "/"})
	config.UpdateRequestToProcessed(num)

	sendReply(t, "completed", num)

	if calls != 1 {
		t.Fatalf("hook called %d times, want 1", calls)
	}
	if !gateClosedInHook {
		t.Fatal("hook ran after traffic was released; the canary must advance while the gate is closed")
	}
}

func TestReplyFailedDoesNotRunHook(t *testing.T) {
	var calls int
	RegisterSnapshotCompletedHook(func() { calls++ })
	t.Cleanup(func() { RegisterSnapshotCompletedHook(func() {}) })

	sendReply(t, "failed", 1)

	if calls != 0 {
		t.Fatalf("hook called %d times for a failed snapshot, want 0", calls)
	}
}
