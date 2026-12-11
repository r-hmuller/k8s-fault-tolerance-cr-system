package interceptor

import (
	"errors"
	"sync"
	"sync/atomic"

	"interceptor-grpc/config"
)

var (
	QueueLength = atomic.Uint32{}
	replayQueue = make([]QueueHttpRequest, 0)
	liveQueue   = make([]QueueHttpRequest, 0)
	queueMutex  sync.Mutex
	queueNotify = make(chan struct{}, 1)
)

func signalQueueNotify() {
	select {
	case queueNotify <- struct{}{}:
	default:
	}
}

func updateQueueLengthLocked() {
	QueueLength.Store(uint32(len(replayQueue) + len(liveQueue)))
}

// AddRequestToQueue enqueues a request into the recovery pipeline.
// Replay-only requests (RespCh == nil) are placed in the high-priority
// replayQueue so recovery replays always execute ahead of newly arrived
// live traffic waiting in liveQueue.
func AddRequestToQueue(queueRequest QueueHttpRequest) {
	queueMutex.Lock()
	if queueRequest.RespCh == nil {
		replayQueue = append(replayQueue, queueRequest)
	} else {
		liveQueue = append(liveQueue, queueRequest)
	}
	updateQueueLengthLocked()
	queueMutex.Unlock()
	signalQueueNotify()
}

// AddToQueueForReprocess enqueues a buffered request copy for replay after
// recovery into the high-priority replayQueue. RespCh stays nil: the original
// client was already answered (or is long gone), so the result is applied to
// the application and discarded.
func AddToQueueForReprocess(data config.RequestData) {
	queueMutex.Lock()
	replayQueue = append(replayQueue, QueueHttpRequest{Data: data})
	updateQueueLengthLocked()
	queueMutex.Unlock()
	signalQueueNotify()
}

// GetRequestFromQueue dequeues the next item, always draining replayQueue
// completely before taking any request from liveQueue.
func GetRequestFromQueue() (QueueHttpRequest, error) {
	queueMutex.Lock()
	defer queueMutex.Unlock()

	if len(replayQueue) > 0 {
		req := replayQueue[0]
		replayQueue = replayQueue[1:]
		updateQueueLengthLocked()
		return req, nil
	}
	if len(liveQueue) > 0 {
		req := liveQueue[0]
		liveQueue = liveQueue[1:]
		updateQueueLengthLocked()
		return req, nil
	}
	return QueueHttpRequest{}, errors.New("queue is empty")
}

// ReplayQueueLength returns the current number of pending replay items.
func ReplayQueueLength() int {
	queueMutex.Lock()
	n := len(replayQueue)
	queueMutex.Unlock()
	return n
}

// LiveQueueLength returns the current number of queued live client requests.
func LiveQueueLength() int {
	queueMutex.Lock()
	n := len(liveQueue)
	queueMutex.Unlock()
	return n
}
