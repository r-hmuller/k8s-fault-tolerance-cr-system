package main

import (
	"context"
	"testing"

	pb "github.com/r-hmuller/k8s-fault-tolerance-cr-system/api/snapshotpb"
	"github.com/r-hmuller/k8s-cr-daemon/entity"
)

func TestCreateRejectsMissingRequiredFields(t *testing.T) {
	origCh := snapshotRequestChannel
	ch := make(chan entity.SnapshotRequest, 1)
	snapshotRequestChannel = ch
	t.Cleanup(func() { snapshotRequestChannel = origCh })

	srv := &server{}
	cases := []*pb.CreateSnapshotRequest{
		{Namespace: "", ServiceName: "svc", RegistryName: "reg"},
		{Namespace: "default", ServiceName: "", RegistryName: "reg"},
		{Namespace: "default", ServiceName: "svc", RegistryName: ""},
	}

	for _, req := range cases {
		ack, err := srv.Create(context.Background(), req)
		if err != nil {
			t.Fatalf("Create returned unexpected error: %v", err)
		}
		if ack.Response || ack.Error == "" {
			t.Fatalf("expected rejection for %+v, got %+v", req, ack)
		}
	}

	if len(ch) != 0 {
		t.Fatalf("rejected requests must not enqueue onto snapshotRequestChannel, len=%d", len(ch))
	}
}

func TestCreateEnqueuesSnapshotWithGeneration(t *testing.T) {
	origCh := snapshotRequestChannel
	ch := make(chan entity.SnapshotRequest, 1)
	snapshotRequestChannel = ch
	t.Cleanup(func() { snapshotRequestChannel = origCh })

	srv := &server{}
	ack, err := srv.Create(context.Background(), &pb.CreateSnapshotRequest{
		Namespace:          "prod",
		ServiceName:        "redis",
		RegistryName:       "reg.local",
		LatestRequest:      1234,
		SnapshotGeneration: 9,
		ContainerName:      "redis-main",
		LabelSelector:      "app=redis",
	})
	if err != nil {
		t.Fatalf("Create error: %v", err)
	}
	if !ack.Response || ack.Error != "" {
		t.Fatalf("expected positive ack, got %+v", ack)
	}

	got := <-ch
	if got.Namespace != "prod" || got.ServiceName != "redis" || got.RegistryName != "reg.local" ||
		got.LatestRequest != 1234 || got.SnapshotGeneration != 9 ||
		got.ContainerName != "redis-main" || got.LabelSelector != "app=redis" {
		t.Fatalf("unexpected enqueued SnapshotRequest: %+v", got)
	}
}
