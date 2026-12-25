// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package stream

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

var payload = json.RawMessage(`{"enc":"x"}`)

func TestPayloadHub_SentAgainOnNewConnection(t *testing.T) {
	ph := NewPayloadHub()
	first, second := make(chan Message, 4), make(chan Message, 4)
	ph.RegisterWorker("t", "pub", first)
	ph.DeliverPayload("t", payload)
	ph.RegisterWorker("t", "pub", first) // repeated key_exchange: not sent twice
	if len(first) != 1 {
		t.Fatalf("first connection got %d payloads, want 1", len(first))
	}
	ph.UnregisterWorker(first)
	ph.RegisterWorker("t", "pub", second)
	if len(second) != 1 {
		t.Fatalf("second connection got %d payloads, want 1", len(second))
	}
}

func TestPayloadHub_UploadedWhileWorkerIsAway(t *testing.T) {
	ph := NewPayloadHub()
	first, second := make(chan Message, 4), make(chan Message, 4)
	ph.RegisterWorker("t", "pub", first)
	ph.UnregisterWorker(first)
	ph.DeliverPayload("t", payload)
	ph.RegisterWorker("t", "pub", second)
	if len(first) != 0 || len(second) != 1 {
		t.Fatalf("got %d and %d payloads, want 0 and 1", len(first), len(second))
	}
}

func TestPayloadHub_OtherKeyDropsPayload(t *testing.T) {
	ph := NewPayloadHub()
	first, second := make(chan Message, 4), make(chan Message, 4)
	ph.RegisterWorker("t", "pub1", first)
	ph.DeliverPayload("t", payload)
	ph.RegisterWorker("t", "pub2", second)
	ph.Cleanup("t", first) // the late stream_ended of the previous worker
	if len(second) != 0 {
		t.Fatal("payload encrypted for another worker was sent")
	}
	if err := ph.DeliverCancel("t"); err != nil || len(second) != 1 {
		t.Fatalf("the new worker lost its registration: %v", err)
	}
}

func TestPayloadHub_CancelAfterReconnect(t *testing.T) {
	ph := NewPayloadHub()
	first, second := make(chan Message, 1), make(chan Message, 1)
	ph.RegisterWorker("t", "pub", first)
	ph.UnregisterWorker(first)
	if err := ph.DeliverCancel("t"); !errors.Is(err, ErrNoWorker) {
		t.Fatalf("got %v, want ErrNoWorker", err)
	}
	ph.WorkerActive("t", second)
	if err := ph.DeliverCancel("t"); err != nil || len(second) != 1 {
		t.Fatalf("cancel not sent on the new connection: %v", err)
	}
	if err := ph.DeliverCancel("t"); !errors.Is(err, ErrWorkerBusy) {
		t.Fatalf("got %v, want ErrWorkerBusy", err)
	}
}

func TestPayloadHub_NothingLeft(t *testing.T) {
	ph := NewPayloadHub()
	ch := make(chan Message, 4)
	ph.RegisterWorker("t", "pub", ch)
	ph.DeliverPayload("t", payload)
	ph.WorkerActive("t", ch)
	ph.DeliverPayload("nobody", payload)
	ph.UnregisterWorker(ch)
	ph.Sweep(-time.Second)
	if p, w := ph.Stats(); p != 0 || w != 0 {
		t.Fatalf("left: %d payloads, %d workers", p, w)
	}
}

func TestHub_NewAttemptKeepsStreamAndDropsOldMessages(t *testing.T) {
	h := NewHub(10)
	ts := h.GetOrCreate("t")
	ts.BeginAttempt("pub1")
	ts.Publish(Message{Type: TypeEvent})
	ended := ts.Attempt()
	ts.BeginAttempt("pub2")
	ts.Publish(Message{Type: TypeStdout})
	if h.CloseAttempt("t", ts, ended) {
		t.Fatal("the grace timer of the previous attempt closed the new one")
	}
	if got := ts.ring.Snapshot(); len(got) != 1 || got[0].Type != TypeStdout {
		t.Fatalf("messages of the previous attempt left: %v", got)
	}
	if !h.CloseAttempt("t", ts, ts.Attempt()) || !ts.IsClosed() {
		t.Fatal("the current attempt was not closed")
	}
}
