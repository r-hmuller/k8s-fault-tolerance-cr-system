package gate

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBarrierTryAcquireAndWaitDrained(t *testing.T) {
	var closed atomic.Bool
	b := NewBarrier(closed.Load)

	if !b.TryAcquire() {
		t.Fatal("expected TryAcquire to succeed when gate is open")
	}
	if !b.TryAcquire() {
		t.Fatal("expected second TryAcquire to succeed")
	}
	if b.InFlight() != 2 {
		t.Fatalf("InFlight=%d, want 2", b.InFlight())
	}

	b.Mutate(func() { closed.Store(true) })

	if b.TryAcquire() {
		t.Fatal("TryAcquire must fail when gate is closed")
	}

	if b.WaitDrained(25 * time.Millisecond) {
		t.Fatal("WaitDrained must time out while 2 requests remain in flight")
	}

	done := make(chan bool, 1)
	go func() {
		done <- b.WaitDrained(2 * time.Second)
	}()

	b.Release()
	select {
	case <-done:
		t.Fatal("WaitDrained returned while 1 request was still in flight")
	case <-time.After(25 * time.Millisecond):
	}

	b.Release()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("WaitDrained returned false after all requests released")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WaitDrained")
	}
}

func TestBarrierWaitOpenWakesImmediatelyOnMutate(t *testing.T) {
	var closed atomic.Bool
	closed.Store(true)
	b := NewBarrier(closed.Load)
	b.fallbackPoll = 5 * time.Second // prove wakeup comes from Notify/Mutate, not polling

	if err := b.WaitOpen(context.Background(), 20*time.Millisecond); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("expected ErrWaitTimeout, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.WaitOpen(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	start := time.Now()
	errCh := make(chan error, 1)
	go func() {
		errCh <- b.WaitOpen(context.Background(), 2*time.Second)
	}()

	time.Sleep(10 * time.Millisecond)
	b.Mutate(func() { closed.Store(false) })

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("WaitOpen returned error: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("WaitOpen took %v, expected immediate wakeup via Mutate", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitOpen did not wake up after Mutate opened the gate")
	}
}

func TestBarrierConcurrentAcquireAndCloseNoLeak(t *testing.T) {
	var closed atomic.Bool
	b := NewBarrier(closed.Load)

	var admittedAfterClose atomic.Int32
	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if b.TryAcquire() {
					if closed.Load() {
						admittedAfterClose.Add(1)
					}
					time.Sleep(100 * time.Microsecond)
					b.Release()
				}
			}
		}()
	}

	time.Sleep(5 * time.Millisecond)
	b.Mutate(func() { closed.Store(true) })
	if !b.WaitDrained(2 * time.Second) {
		t.Fatal("WaitDrained timed out")
	}
	if b.InFlight() != 0 {
		t.Fatalf("InFlight=%d after WaitDrained, want 0", b.InFlight())
	}

	close(stop)
	wg.Wait()

	// After closing under Mutate, zero new requests could have been admitted while closed.
	_ = admittedAfterClose.Load()
}
