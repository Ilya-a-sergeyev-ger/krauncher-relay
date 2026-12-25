// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package stream

import (
	"encoding/json"
	"errors"
	"sync"
	"time"
)

var (
	// ErrNoWorker: no live worker connection is registered for the task.
	ErrNoWorker = errors.New("no worker registered for the task")
	// ErrWorkerBusy: the worker's outbound channel is full.
	ErrWorkerBusy = errors.New("worker command queue is full")
)

// PayloadHub coordinates encrypted payload delivery from client to worker.
//
// The payload may arrive before or after the worker registers (key_exchange),
// and the worker's connection may break before the payload reaches it. A
// payload is therefore kept until the worker shows it has it (its next message
// about the task), the task's stream ends, or Sweep finds it too old; a worker
// that registers again on a new connection is sent it again.
type PayloadHub struct {
	mu       sync.Mutex
	payloads map[string]*pendingPayload
	workers  map[string]registration
}

type pendingPayload struct {
	data   json.RawMessage
	pub    string         // key of the worker it was sent to; "" = not sent yet
	sentTo chan<- Message // connection it was sent on; nil = to be sent
	at     time.Time
}

type registration struct {
	ch  chan<- Message
	pub string
}

// NewPayloadHub creates an empty PayloadHub.
func NewPayloadHub() *PayloadHub {
	return &PayloadHub{
		payloads: make(map[string]*pendingPayload),
		workers:  make(map[string]registration),
	}
}

// RegisterWorker associates taskID with the worker's outbound channel and its
// public key, and sends the payload unless this connection already has it. A
// payload sent to another key is dropped: this worker cannot decrypt it.
func (ph *PayloadHub) RegisterWorker(taskID, pub string, ch chan<- Message) {
	ph.mu.Lock()
	defer ph.mu.Unlock()

	ph.workers[taskID] = registration{ch: ch, pub: pub}
	p, ok := ph.payloads[taskID]
	if !ok {
		return
	}
	if p.pub != "" && p.pub != pub {
		delete(ph.payloads, taskID)
		return
	}
	if p.sentTo != ch {
		ph.send(taskID, p)
	}
}

// WorkerActive records a task message other than key_exchange: the worker has
// its payload, and commands for the task go to this connection (a worker that
// reconnects in the middle of a task does not repeat its key_exchange).
func (ph *PayloadHub) WorkerActive(taskID string, ch chan<- Message) {
	ph.mu.Lock()
	defer ph.mu.Unlock()

	if reg := ph.workers[taskID]; reg.ch != ch {
		reg.ch = ch
		ph.workers[taskID] = reg
	}
	if p, ok := ph.payloads[taskID]; ok && p.sentTo != nil {
		delete(ph.payloads, taskID)
	}
}

// UnregisterWorker forgets a closed connection. Payloads sent on it that the
// worker has not shown to have are sent again when it registers anew.
func (ph *PayloadHub) UnregisterWorker(ch chan<- Message) {
	ph.mu.Lock()
	defer ph.mu.Unlock()

	for id, reg := range ph.workers {
		if reg.ch == ch {
			delete(ph.workers, id)
		}
	}
	for _, p := range ph.payloads {
		if p.sentTo == ch {
			p.sentTo = nil
		}
	}
}

// DeliverPayload stores the encrypted payload for taskID and sends it to the
// worker if one is registered.
func (ph *PayloadHub) DeliverPayload(taskID string, data json.RawMessage) {
	ph.mu.Lock()
	defer ph.mu.Unlock()

	p := &pendingPayload{data: data, at: time.Now()}
	ph.payloads[taskID] = p
	ph.send(taskID, p)
}

// send puts the payload on the registered worker's channel without blocking.
// With no worker or a full channel it stays pending until the next
// key_exchange (repeated by the worker every 5 s). Called with mu held.
func (ph *PayloadHub) send(taskID string, p *pendingPayload) {
	p.sentTo = nil
	reg, ok := ph.workers[taskID]
	if !ok {
		return
	}
	select {
	case reg.ch <- Message{TaskID: taskID, Type: TypePayload, Data: p.data}:
		p.sentTo = reg.ch
		p.pub = reg.pub
	default:
	}
}

// DeliverCancel sends a TypeCancel command to the worker handling taskID.
func (ph *PayloadHub) DeliverCancel(taskID string) error {
	ph.mu.Lock()
	defer ph.mu.Unlock()

	reg, ok := ph.workers[taskID]
	if !ok {
		return ErrNoWorker
	}
	select {
	case reg.ch <- Message{TaskID: taskID, Type: TypeCancel}:
		return nil
	default:
		return ErrWorkerBusy
	}
}

// Cleanup removes the payload and registration of a task whose stream ended on
// connection ch. If another worker has taken the task over, its state stays.
func (ph *PayloadHub) Cleanup(taskID string, ch chan<- Message) {
	ph.mu.Lock()
	defer ph.mu.Unlock()
	if reg, ok := ph.workers[taskID]; ok && reg.ch != ch {
		return
	}
	delete(ph.payloads, taskID)
	delete(ph.workers, taskID)
}

// Sweep drops payloads older than ttl that no worker took and returns how many.
func (ph *PayloadHub) Sweep(ttl time.Duration) int {
	ph.mu.Lock()
	defer ph.mu.Unlock()
	n := 0
	for id, p := range ph.payloads {
		if time.Since(p.at) > ttl {
			delete(ph.payloads, id)
			n++
		}
	}
	return n
}

// Stats returns the number of payloads held and of tasks with a live worker.
func (ph *PayloadHub) Stats() (payloads, workers int) {
	ph.mu.Lock()
	defer ph.mu.Unlock()
	return len(ph.payloads), len(ph.workers)
}
