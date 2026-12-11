package gate

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrWaitTimeout is returned when WaitOpen expires before the gate reopens.
var ErrWaitTimeout = errors.New("timed out waiting for gate to open")

// Barrier coordinates request admission and in-flight draining without
// spin-loops or the WaitGroup Add/Wait race. Both checking isClosed() and
// incrementing inFlight happen under the same mutex.
type Barrier struct {
	mu           sync.Mutex
	inFlight     int64
	isClosed     func() bool
	stateCh      chan struct{}
	drainedCh    chan struct{}
	fallbackPoll time.Duration
}

func NewBarrier(isClosed func() bool) *Barrier {
	return &Barrier{
		isClosed:     isClosed,
		stateCh:      make(chan struct{}),
		fallbackPoll: 10 * time.Millisecond,
	}
}

// Notify wakes all goroutines waiting in WaitOpen.
func (b *Barrier) Notify() {
	b.mu.Lock()
	b.broadcastLocked()
	b.mu.Unlock()
}

// Mutate runs fn while holding the admission lock and broadcasts a state
// change. Using Mutate to close the gate guarantees no TryAcquire call can
// enter after fn completes.
func (b *Barrier) Mutate(fn func()) {
	b.mu.Lock()
	if fn != nil {
		fn()
	}
	b.broadcastLocked()
	b.mu.Unlock()
}

func (b *Barrier) broadcastLocked() {
	close(b.stateCh)
	b.stateCh = make(chan struct{})
}

// StateChanged returns a channel that is closed on the next Notify/Mutate call.
func (b *Barrier) StateChanged() <-chan struct{} {
	b.mu.Lock()
	ch := b.stateCh
	b.mu.Unlock()
	return ch
}

// TryAcquire atomically checks that the gate is open and increments the
// in-flight counter. Returns false if the gate is currently closed.
func (b *Barrier) TryAcquire() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.isClosed != nil && b.isClosed() {
		return false
	}
	b.inFlight++
	if b.inFlight == 1 {
		b.drainedCh = make(chan struct{})
	}
	return true
}

// AcquireUnconditional increments the in-flight counter without checking the
// gate state (used by the recovery queue worker for an already-admitted item).
func (b *Barrier) AcquireUnconditional() {
	b.mu.Lock()
	b.inFlight++
	if b.inFlight == 1 {
		b.drainedCh = make(chan struct{})
	}
	b.mu.Unlock()
}

// Release decrements the in-flight counter and wakes WaitDrained when it hits 0.
func (b *Barrier) Release() {
	b.mu.Lock()
	if b.inFlight > 0 {
		b.inFlight--
		if b.inFlight == 0 && b.drainedCh != nil {
			close(b.drainedCh)
			b.drainedCh = nil
		}
	}
	b.mu.Unlock()
}

// InFlight returns the number of currently admitted in-flight requests.
func (b *Barrier) InFlight() int64 {
	b.mu.Lock()
	n := b.inFlight
	b.mu.Unlock()
	return n
}

// WaitDrained blocks until inFlight reaches 0 or timeout expires.
func (b *Barrier) WaitDrained(timeout time.Duration) bool {
	b.mu.Lock()
	ch := b.drainedCh
	b.mu.Unlock()
	if ch == nil {
		return true
	}
	if timeout <= 0 {
		<-ch
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

// WaitOpen blocks until isClosed() becomes false, ctx is cancelled, or timeout
// expires. Wakes immediately on Notify/Mutate; falls back to fallbackPoll only
// if an external caller mutated raw state without calling Notify.
func (b *Barrier) WaitOpen(ctx context.Context, timeout time.Duration) error {
	b.mu.Lock()
	if b.isClosed == nil || !b.isClosed() {
		b.mu.Unlock()
		return nil
	}
	ch := b.stateCh
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	fallback := time.NewTicker(b.fallbackPoll)
	defer fallback.Stop()

	for {
		select {
		case <-ch:
		case <-fallback.C:
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return ErrWaitTimeout
		}

		b.mu.Lock()
		if b.isClosed == nil || !b.isClosed() {
			b.mu.Unlock()
			return nil
		}
		ch = b.stateCh
		b.mu.Unlock()
	}
}
