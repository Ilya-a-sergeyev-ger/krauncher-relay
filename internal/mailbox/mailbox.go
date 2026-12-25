// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

// Package mailbox stores encrypted task results on disk until the client
// fetches them. Disk is the only store — no in-memory blob layer (the host's
// page cache covers the hot read) — so results survive a relay restart.
package mailbox

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/rs/zerolog/log"
)

// taskIDPattern guards the file name derived from task_id (defense in depth;
// the id also arrives through authenticated claims).
var taskIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Mailbox is a disk-backed store of one encrypted result blob per task.
type Mailbox struct {
	dir       string
	retention time.Duration
}

// New creates the storage directory (if missing) and returns a Mailbox.
func New(dir string, retention time.Duration) (*Mailbox, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("mailbox dir %q: %w", dir, err)
	}
	return &Mailbox{dir: dir, retention: retention}, nil
}

func (m *Mailbox) path(taskID string) (string, error) {
	if !taskIDPattern.MatchString(taskID) {
		return "", fmt.Errorf("invalid task_id %q", taskID)
	}
	return filepath.Join(m.dir, taskID), nil
}

// Put stores the result blob for taskID, replacing any previous one.
// The write goes through a temp file + rename so a crash mid-write can never
// leave a truncated blob for Fetch to return.
func (m *Mailbox) Put(taskID string, data []byte) error {
	path, err := m.path(taskID)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(m.dir, taskID+".tmp*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no-op after successful rename
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// fetchedHold is how long a result is kept after its first fetch, so that a
// client whose response was lost on the way can fetch it again.
const fetchedHold = 2 * time.Minute

// SweepInterval bounds how late the janitor deletes a result.
const SweepInterval = 30 * time.Second

// Fetch returns the stored blob for taskID and leaves it fetchedHold to live
// (less if its retention ends sooner). A repeated fetch does not prolong it.
// Returns os.ErrNotExist when no result is stored.
func (m *Mailbox) Fetch(taskID string) ([]byte, error) {
	path, err := m.path(taskID)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// Sweep goes by the file's time: moved back, it expires in fetchedHold.
	aged := time.Now().Add(fetchedHold - m.retention)
	if info, err := os.Stat(path); err == nil && aged.Before(info.ModTime()) {
		if err := os.Chtimes(path, aged, aged); err != nil {
			log.Warn().Err(err).Str("task_id", taskID).Msg("mailbox_age_failed")
		}
	}
	return data, nil
}

// Probe checks that a result can be stored.
func (m *Mailbox) Probe() error {
	f, err := os.CreateTemp(m.dir, ".probe*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write([]byte("ok"))
	return errors.Join(err, f.Close())
}

// Sweep deletes stored results older than the retention period and returns
// how many were removed.
func (m *Mailbox) Sweep() int {
	entries, err := os.ReadDir(m.dir)
	if err != nil {
		log.Warn().Err(err).Str("dir", m.dir).Msg("mailbox_sweep_readdir_failed")
		return 0
	}
	cutoff := time.Now().Add(-m.retention)
	removed := 0
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || info.IsDir() {
			continue
		}
		if info.ModTime().Before(cutoff) {
			if err := os.Remove(filepath.Join(m.dir, e.Name())); err == nil {
				removed++
			}
		}
	}
	return removed
}

// RunJanitor sweeps expired results on the given interval until ctx is done.
func (m *Mailbox) RunJanitor(done <-chan struct{}, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if n := m.Sweep(); n > 0 {
				log.Info().Int("removed", n).Msg("mailbox_janitor_swept")
			}
		case <-done:
			return
		}
	}
}
