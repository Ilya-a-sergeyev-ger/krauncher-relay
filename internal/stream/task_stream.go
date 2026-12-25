// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package stream

import (
	"context"
	"sync"
)

// clientChanSize is the buffer size of a subscriber's channel.
const clientChanSize = 64

// TaskStream is a fan-out stream for a single task.
// One worker publishes messages; any number of clients subscribe concurrently.
//
// Each subscriber reads the ring buffer from its own position, in Seq order and
// without duplicates. A slow subscriber never blocks the worker; it misses
// messages only when it falls behind by more than the ring's capacity.
type TaskStream struct {
	taskID string
	ring   *RingBuffer

	mu      sync.Mutex
	clients map[chan struct{}]struct{} // wake-up signals of the subscribers
	closed  bool
	seq     uint64
	pub     string // public key of the worker running the current attempt
	attempt int
	ended   bool // the current attempt has sent stream_ended
}

// NewTaskStream creates a TaskStream with a ring buffer of ringSize messages.
func NewTaskStream(taskID string, ringSize int) *TaskStream {
	return &TaskStream{
		taskID:  taskID,
		ring:    NewRingBuffer(ringSize),
		clients: make(map[chan struct{}]struct{}),
	}
}

// BeginAttempt is called for every key_exchange. A new key means the task was
// given to a worker anew: messages of the previous attempt are dropped, since a
// client that got its old key_exchange or stream_ended from the backfill would
// act on them.
func (ts *TaskStream) BeginAttempt(pub string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.pub == pub {
		return
	}
	if ts.pub != "" {
		ts.ring.Reset()
	}
	ts.pub = pub
	ts.attempt++
	ts.ended = false
}

// End records the stream_ended of the current attempt.
func (ts *TaskStream) End() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.ended = true
}

// Ended reports whether the current attempt has sent stream_ended.
func (ts *TaskStream) Ended() bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.ended
}

// Attempt returns the number of the current attempt.
func (ts *TaskStream) Attempt() int {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.attempt
}

// Publish assigns a monotonic sequence number, stores the message in the ring
// buffer and wakes the subscribers. Returns false if the stream is closed.
func (ts *TaskStream) Publish(msg Message) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	if ts.closed {
		return false
	}
	ts.seq++
	msg.Seq = ts.seq
	ts.ring.Push(msg)
	for wake := range ts.clients {
		signal(wake)
	}
	return true
}

func signal(wake chan struct{}) {
	select {
	case wake <- struct{}{}:
	default: // already signalled
	}
}

// Subscribe returns a channel that delivers the stored messages followed by
// live ones. It is closed when ctx is cancelled (client disconnects) or, after
// the remaining messages, when the stream is closed.
//
// The caller must ensure that ctx is eventually cancelled to release the
// goroutine and channel resources.
func (ts *TaskStream) Subscribe(ctx context.Context) <-chan Message {
	out := make(chan Message, clientChanSize)
	wake := make(chan struct{}, 1)

	ts.mu.Lock()
	if ts.closed {
		ts.mu.Unlock()
		close(out)
		return out
	}
	ts.clients[wake] = struct{}{}
	ts.mu.Unlock()

	go func() {
		defer func() {
			ts.mu.Lock()
			delete(ts.clients, wake)
			ts.mu.Unlock()
			close(out)
		}()

		var read uint64 // Seq of the last message taken
		for {
			ts.mu.Lock()
			msgs := ts.ring.Last(int(ts.seq - read)) // Seqs in the ring are contiguous
			read = ts.seq
			closed := ts.closed
			ts.mu.Unlock()

			for _, msg := range msgs {
				select {
				case out <- msg:
				case <-ctx.Done():
					return
				}
			}
			if closed {
				return
			}
			select {
			case <-wake:
			case <-ctx.Done():
				return
			}
		}
	}()

	return out
}

// Close closes the stream. Subscribers get the remaining messages, then their
// channels are closed.
// Safe to call multiple times.
func (ts *TaskStream) Close() {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	if ts.closed {
		return
	}
	ts.closed = true
	for wake := range ts.clients {
		signal(wake)
	}
}

// IsClosed reports whether the stream has been closed.
func (ts *TaskStream) IsClosed() bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.closed
}

// ClientCount returns the number of active subscribers.
func (ts *TaskStream) ClientCount() int {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return len(ts.clients)
}

// TaskID returns the task identifier this stream belongs to.
func (ts *TaskStream) TaskID() string {
	return ts.taskID
}
