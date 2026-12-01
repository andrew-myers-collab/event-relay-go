package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Directory names inside the data directory.
const (
	statePending = "pending"
	stateDead    = "dead"
	stateSeen    = "seen"
)

// Job is one delivery of one event to one target.
type Job struct {
	ID             string          `json:"id"`
	EventID        string          `json:"event_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Target         string          `json:"target"`
	Payload        json.RawMessage `json:"payload"`
	Attempts       int             `json:"attempts"`
	NextAttemptAt  time.Time       `json:"next_attempt_at"`
	LastError      string          `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}

// Store keeps jobs as one JSON file each. A job's directory is its state.
// Every write goes to a temp file first and then renames it, so a crash
// never leaves a half-written job file.
type Store struct{ dir string }

// OpenStore creates the state directories and removes temp files that an
// earlier crash left behind.
func OpenStore(dir string) (*Store, error) {
	for _, sub := range []string{statePending, stateDead, stateSeen} {
		p := filepath.Join(dir, sub)
		if err := os.MkdirAll(p, 0o755); err != nil {
			return nil, err
		}
		tmps, _ := filepath.Glob(filepath.Join(p, "*.tmp"))
		for _, t := range tmps {
			os.Remove(t)
		}
	}
	return &Store{dir: dir}, nil
}

func (s *Store) path(state, name string) string { return filepath.Join(s.dir, state, name) }

func (s *Store) writeAtomic(state, name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Join(s.dir, state), name+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, s.path(state, name))
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

// SaveJob writes the job into the given state directory.
func (s *Store) SaveJob(state string, j *Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return s.writeAtomic(state, j.ID+".json", data)
}

// DeleteJob removes the job file. A missing file is not an error.
func (s *Store) DeleteJob(state, id string) error {
	err := os.Remove(s.path(state, id+".json"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// MoveJob writes the job to the new state, then removes the old file.
func (s *Store) MoveJob(j *Job, from, to string) error {
	if err := s.SaveJob(to, j); err != nil {
		return err
	}
	return s.DeleteJob(from, j.ID)
}

// LoadJobs reads all jobs in a state, oldest first.
func (s *Store) LoadJobs(state string) ([]*Job, error) {
	entries, err := os.ReadDir(filepath.Join(s.dir, state))
	if err != nil {
		return nil, err
	}
	var jobs []*Job
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(s.path(state, e.Name()))
		if err != nil {
			return nil, err
		}
		var j Job
		if err := json.Unmarshal(data, &j); err != nil {
			return nil, fmt.Errorf("%s/%s: %w", state, e.Name(), err)
		}
		jobs = append(jobs, &j)
	}
	sort.Slice(jobs, func(a, b int) bool {
		if !jobs[a].CreatedAt.Equal(jobs[b].CreatedAt) {
			return jobs[a].CreatedAt.Before(jobs[b].CreatedAt)
		}
		return jobs[a].ID < jobs[b].ID
	})
	return jobs, nil
}

// Seen reports whether an event ID was accepted before.
func (s *Store) Seen(eventID string) bool {
	_, err := os.Stat(s.path(stateSeen, eventID))
	return err == nil
}

// MarkSeen records an event ID so that later copies are duplicates.
func (s *Store) MarkSeen(eventID string) error {
	return s.writeAtomic(stateSeen, eventID, []byte(time.Now().UTC().Format(time.RFC3339Nano)))
}

// PruneSeen removes the seen markers whose file modification time is
// before the given time, and returns how many it removed.
func (s *Store) PruneSeen(before time.Time) (int, error) {
	entries, err := os.ReadDir(filepath.Join(s.dir, stateSeen))
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range entries {
		if e.IsDir() || strings.HasSuffix(e.Name(), ".tmp") {
			continue
		}
		info, err := e.Info()
		if err != nil || !info.ModTime().Before(before) {
			continue // a missing file needs no prune
		}
		err = os.Remove(s.path(stateSeen, e.Name()))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
