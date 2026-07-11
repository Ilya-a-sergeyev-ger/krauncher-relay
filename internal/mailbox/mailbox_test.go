// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package mailbox_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"cas-relay/internal/mailbox"
)

func newBox(t *testing.T, retention time.Duration) *mailbox.Mailbox {
	t.Helper()
	m, err := mailbox.New(t.TempDir(), retention)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return m
}

func TestPutTakeRoundtrip(t *testing.T) {
	m := newBox(t, time.Minute)
	blob := []byte(`{"enc":"abc"}`)
	if err := m.Put("task-1", blob); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := m.Take("task-1")
	if err != nil {
		t.Fatalf("Take: %v", err)
	}
	if string(got) != string(blob) {
		t.Fatalf("got %q, want %q", got, blob)
	}
	// Delete-on-fetch: second Take must report not-exist.
	if _, err := m.Take("task-1"); !os.IsNotExist(err) {
		t.Fatalf("second Take: want ErrNotExist, got %v", err)
	}
}

func TestTakeMissing(t *testing.T) {
	m := newBox(t, time.Minute)
	if _, err := m.Take("nope"); !os.IsNotExist(err) {
		t.Fatalf("want ErrNotExist, got %v", err)
	}
}

func TestInvalidTaskIDRejected(t *testing.T) {
	m := newBox(t, time.Minute)
	if err := m.Put("../escape", []byte("x")); err == nil {
		t.Fatal("Put with path traversal must fail")
	}
	if _, err := m.Take("a/b"); err == nil {
		t.Fatal("Take with path separator must fail")
	}
}

func TestPutOverwrites(t *testing.T) {
	m := newBox(t, time.Minute)
	if err := m.Put("t", []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := m.Put("t", []byte("new")); err != nil {
		t.Fatal(err)
	}
	got, err := m.Take("t")
	if err != nil || string(got) != "new" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestSweepRemovesExpired(t *testing.T) {
	dir := t.TempDir()
	m, err := mailbox.New(dir, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put("old", []byte("x")); err != nil {
		t.Fatal(err)
	}
	// Age the file past retention.
	past := time.Now().Add(-time.Second)
	if err := os.Chtimes(filepath.Join(dir, "old"), past, past); err != nil {
		t.Fatal(err)
	}
	if err := m.Put("fresh", []byte("y")); err != nil {
		t.Fatal(err)
	}

	if n := m.Sweep(); n != 1 {
		t.Fatalf("Sweep removed %d, want 1", n)
	}
	if _, err := m.Take("old"); !os.IsNotExist(err) {
		t.Fatalf("old must be swept, got %v", err)
	}
	if _, err := m.Take("fresh"); err != nil {
		t.Fatalf("fresh must survive: %v", err)
	}
}

func TestSurvivesReopen(t *testing.T) {
	// Restart simulation: a second Mailbox over the same directory serves
	// blobs stored by the first one.
	dir := t.TempDir()
	m1, err := mailbox.New(dir, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := m1.Put("t", []byte("persisted")); err != nil {
		t.Fatal(err)
	}
	m2, err := mailbox.New(dir, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	got, err := m2.Take("t")
	if err != nil || string(got) != "persisted" {
		t.Fatalf("got %q, %v", got, err)
	}
}
