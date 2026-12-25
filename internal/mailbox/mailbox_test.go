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

func TestPutFetchRoundtrip(t *testing.T) {
	m := newBox(t, time.Minute)
	blob := []byte(`{"enc":"abc"}`)
	if err := m.Put("task-1", blob); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := m.Fetch("task-1")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if string(got) != string(blob) {
		t.Fatalf("got %q, want %q", got, blob)
	}
	// The response may be lost on its way: a second fetch gets it again.
	if got, err := m.Fetch("task-1"); err != nil || string(got) != string(blob) {
		t.Fatalf("second Fetch: got %q, %v", got, err)
	}
}

func TestFetchMissing(t *testing.T) {
	m := newBox(t, time.Minute)
	if _, err := m.Fetch("nope"); !os.IsNotExist(err) {
		t.Fatalf("want ErrNotExist, got %v", err)
	}
}

func TestInvalidTaskIDRejected(t *testing.T) {
	m := newBox(t, time.Minute)
	if err := m.Put("../escape", []byte("x")); err == nil {
		t.Fatal("Put with path traversal must fail")
	}
	if _, err := m.Fetch("a/b"); err == nil {
		t.Fatal("Fetch with path separator must fail")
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
	got, err := m.Fetch("t")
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
	if _, err := m.Fetch("old"); !os.IsNotExist(err) {
		t.Fatalf("old must be swept, got %v", err)
	}
	if _, err := m.Fetch("fresh"); err != nil {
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
	got, err := m2.Fetch("t")
	if err != nil || string(got) != "persisted" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestFetchedResultExpiresSooner(t *testing.T) {
	dir := t.TempDir()
	m, err := mailbox.New(dir, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put("t", []byte("x")); err != nil {
		t.Fatal(err)
	}
	left := func() time.Duration {
		info, err := os.Stat(filepath.Join(dir, "t"))
		if err != nil {
			t.Fatal(err)
		}
		return time.Until(info.ModTime().Add(10 * time.Minute))
	}
	if _, err := m.Fetch("t"); err != nil {
		t.Fatal(err)
	}
	first := left()
	if first < 110*time.Second || first > 2*time.Minute {
		t.Fatalf("left after the first fetch: %v, want 2m", first)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := m.Fetch("t"); err != nil {
		t.Fatal(err)
	}
	if again := left(); again >= first {
		t.Fatalf("a repeated fetch prolonged the result: %v, was %v", again, first)
	}
}
