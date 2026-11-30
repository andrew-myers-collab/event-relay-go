// Package relay accepts JSON events, keeps them in a file-backed queue and
// delivers them to HTTP targets with retries, backoff and a dead-letter store.
package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ErrShuttingDown is returned when the relay no longer accepts work.
var ErrShuttingDown = errors.New("relay is shutting down")

var targetName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Target is a named HTTP endpoint that receives every event.
type Target struct {
	Name string
	URL  string
}

// Config holds relay settings. Zero values get defaults in New.
type Config struct {
	DataDir      string
	Targets      []Target
	Workers      int           // parallel deliveries (default 4)
	MaxAttempts  int           // attempts before dead letter (default 8)
	BaseBackoff  time.Duration // first retry delay (default 500ms)
	MaxBackoff   time.Duration // delay cap (default 30s)
	Timeout      time.Duration // per-request timeout (default 10s)
	PollInterval time.Duration // scheduler tick (default 20ms)
	Client       *http.Client
	Logger       *log.Logger    // nil means no log
	Jitter       func() float64 // returns [0,1); nil means math/rand
}

// Stats is a point-in-time copy of the relay counters.
type Stats struct {
	Received, Duplicates, Delivered, Attempts, Retries int64
	DeadLettered, Replayed, Recovered                  int64
	Pending, Dead                                      int
}

type counters struct {
	received, duplicates, delivered, attempts, retries atomic.Int64
	deadLettered, replayed, recovered                  atomic.Int64
}

// Relay is the queue plus its delivery workers.
type Relay struct {
	cfg     Config
	store   *Store
	targets map[string]string
	names   []string

	ingestMu  sync.Mutex // makes the seen-check and the write one step
	mu        sync.Mutex // guards pending, inflight, deadCount
	pending   map[string]*Job
	inflight  map[string]bool
	deadCount int

	work     chan *Job
	wake     chan struct{}
	stop     chan struct{}
	stopOnce sync.Once
	draining atomic.Bool
	wg       sync.WaitGroup
	ctx      context.Context // cancel aborts in-flight requests
	cancel   context.CancelFunc
	m        counters
}

// New opens the store and loads jobs that were pending before a restart.
func New(cfg Config) (*Relay, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("DataDir is required")
	}
	if len(cfg.Targets) == 0 {
		return nil, errors.New("at least one target is required")
	}
	setDefault(&cfg.Workers, 4)
	setDefault(&cfg.MaxAttempts, 8)
	setDefault(&cfg.BaseBackoff, 500*time.Millisecond)
	setDefault(&cfg.MaxBackoff, 30*time.Second)
	setDefault(&cfg.Timeout, 10*time.Second)
	setDefault(&cfg.PollInterval, 20*time.Millisecond)
	if cfg.Client == nil {
		cfg.Client = &http.Client{}
	}
	if cfg.Jitter == nil {
		cfg.Jitter = rand.Float64
	}

	r := &Relay{
		cfg:      cfg,
		targets:  map[string]string{},
		pending:  map[string]*Job{},
		inflight: map[string]bool{},
		work:     make(chan *Job),
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
	}
	for _, t := range cfg.Targets {
		if !targetName.MatchString(t.Name) {
			return nil, fmt.Errorf("bad target name %q", t.Name)
		}
		u, err := url.Parse(t.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("bad URL for target %s: %q", t.Name, t.URL)
		}
		if _, dup := r.targets[t.Name]; dup {
			return nil, fmt.Errorf("duplicate target %q", t.Name)
		}
		r.targets[t.Name] = t.URL
		r.names = append(r.names, t.Name)
	}
	sort.Strings(r.names)

	var err error
	if r.store, err = OpenStore(cfg.DataDir); err != nil {
		return nil, err
	}
	jobs, err := r.store.LoadJobs(statePending)
	if err != nil {
		return nil, err
	}
	for _, j := range jobs {
		r.pending[j.ID] = j
	}
	r.m.recovered.Store(int64(len(jobs)))
	dead, err := r.store.LoadJobs(stateDead)
	if err != nil {
		return nil, err
	}
	r.deadCount = len(dead)
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return r, nil
}

func setDefault[T comparable](v *T, d T) {
	var zero T
	if *v == zero {
		*v = d
	}
}

func (r *Relay) logf(format string, args ...any) {
	if r.cfg.Logger != nil {
		r.cfg.Logger.Printf(format, args...)
	}
}

// EventID turns an idempotency key into a short, file-safe ID.
func EventID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:16])
}

// Backoff returns the delay before retry number attempt (1-based).
// The delay doubles each time up to max. "Equal jitter" keeps half of the
// delay fixed and makes the other half random, so retries spread out but
// never fire at once.
func Backoff(attempt int, base, max time.Duration, rnd float64) time.Duration {
	d := max
	if attempt >= 1 && attempt <= 32 {
		if b := base << (attempt - 1); b > 0 && b < max {
			d = b
		}
	}
	return d/2 + time.Duration(rnd*float64(d/2))
}

// Ingest stores one event for every target. A key that was seen before
// returns duplicate=true and stores nothing.
func (r *Relay) Ingest(key string, payload json.RawMessage) (eventID string, duplicate bool, err error) {
	if r.draining.Load() {
		return "", false, ErrShuttingDown
	}
	id := EventID(key)
	r.ingestMu.Lock()
	defer r.ingestMu.Unlock()
	if r.store.Seen(id) {
		r.m.duplicates.Add(1)
		return id, true, nil
	}
	now := time.Now().UTC()
	var jobs []*Job
	for _, name := range r.names {
		j := &Job{
			ID: id + "__" + name, EventID: id, IdempotencyKey: key, Target: name,
			Payload: payload, NextAttemptAt: now, CreatedAt: now,
		}
		// Write the jobs before the seen marker. A crash between the two
		// lets the client retry, which rewrites the same job files.
		if err := r.store.SaveJob(statePending, j); err != nil {
			return "", false, err
		}
		jobs = append(jobs, j)
	}
	if err := r.store.MarkSeen(id); err != nil {
		return "", false, err
	}
	r.mu.Lock()
	for _, j := range jobs {
		if _, exists := r.pending[j.ID]; !exists {
			r.pending[j.ID] = j
		}
	}
	r.mu.Unlock()
	r.m.received.Add(1)
	r.poke()
	return id, false, nil
}

func (r *Relay) poke() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Start runs the scheduler and the worker pool.
func (r *Relay) Start() {
	r.wg.Add(1 + r.cfg.Workers)
	go r.schedule()
	for i := 0; i < r.cfg.Workers; i++ {
		go func() {
			defer r.wg.Done()
			for j := range r.work {
				r.deliver(j)
			}
		}()
	}
}

// Shutdown stops intake, lets in-flight deliveries finish and returns.
// If ctx ends first, it aborts the open requests. Those jobs stay in the
// pending directory and go out again after the next start.
func (r *Relay) Shutdown(ctx context.Context) error {
	r.stopOnce.Do(func() {
		r.draining.Store(true)
		close(r.stop)
	})
	done := make(chan struct{})
	go func() { r.wg.Wait(); close(done) }()
	select {
	case <-done:
		r.cancel()
		return nil
	case <-ctx.Done():
		r.cancel()
		<-done
		return ctx.Err()
	}
}

func (r *Relay) schedule() {
	defer r.wg.Done()
	defer close(r.work)
	tick := time.NewTicker(r.cfg.PollInterval)
	defer tick.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-tick.C:
		case <-r.wake:
		}
		due := r.due()
		for i, j := range due {
			select {
			case r.work <- j:
			case <-r.stop:
				r.mu.Lock()
				for _, rest := range due[i:] {
					delete(r.inflight, rest.ID)
				}
				r.mu.Unlock()
				return
			}
		}
	}
}

// due marks and returns the jobs whose retry time has come.
func (r *Relay) due() []*Job {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	var out []*Job
	for id, j := range r.pending {
		if !r.inflight[id] && !j.NextAttemptAt.After(now) {
			r.inflight[id] = true
			out = append(out, j)
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].NextAttemptAt.Before(out[b].NextAttemptAt) })
	return out
}

func (r *Relay) deliver(j *Job) {
	permanent, err := r.post(j)
	r.mu.Lock()
	defer r.mu.Unlock()
	defer delete(r.inflight, j.ID)

	if err != nil && r.ctx.Err() != nil {
		return // Shutdown aborted the request; the job stays as it was.
	}
	if err == nil {
		if e := r.store.DeleteJob(statePending, j.ID); e != nil {
			r.logf("cannot remove delivered job %s: %v", j.ID, e)
		}
		delete(r.pending, j.ID)
		r.m.delivered.Add(1)
		r.logf("delivered %-14s -> %-8s attempt %d", j.IdempotencyKey, j.Target, j.Attempts+1)
		return
	}

	j.Attempts++
	j.LastError = err.Error()
	if permanent || j.Attempts >= r.cfg.MaxAttempts {
		j.NextAttemptAt = time.Time{}
		if e := r.store.MoveJob(j, statePending, stateDead); e != nil {
			r.logf("cannot dead-letter job %s: %v", j.ID, e)
		}
		delete(r.pending, j.ID)
		r.deadCount++
		r.m.deadLettered.Add(1)
		r.logf("DEAD      %-14s -> %-8s after %d attempt(s): %v", j.IdempotencyKey, j.Target, j.Attempts, err)
		return
	}
	wait := Backoff(j.Attempts, r.cfg.BaseBackoff, r.cfg.MaxBackoff, r.cfg.Jitter())
	j.NextAttemptAt = time.Now().Add(wait)
	if e := r.store.SaveJob(statePending, j); e != nil {
		r.logf("cannot save retry state for %s: %v", j.ID, e)
	}
	r.m.retries.Add(1)
	r.logf("retry     %-14s -> %-8s attempt %d failed (%v), next in %v",
		j.IdempotencyKey, j.Target, j.Attempts, err, wait.Round(time.Millisecond))
}

// post sends the job once. permanent=true means a retry cannot help.
func (r *Relay) post(j *Job) (permanent bool, err error) {
	r.m.attempts.Add(1)
	target, ok := r.targets[j.Target]
	if !ok {
		return true, fmt.Errorf("target %q is not configured", j.Target)
	}
	ctx, cancel := context.WithTimeout(r.ctx, r.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(j.Payload))
	if err != nil {
		return true, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", j.IdempotencyKey)
	req.Header.Set("X-Relay-Event-Id", j.EventID)
	req.Header.Set("X-Relay-Attempt", fmt.Sprint(j.Attempts+1))
	resp, err := r.cfg.Client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	switch c := resp.StatusCode; {
	case c >= 200 && c < 300:
		return false, nil
	case c == http.StatusRequestTimeout || c == http.StatusTooManyRequests || c >= 500:
		return false, fmt.Errorf("HTTP %d", c)
	default:
		return true, fmt.Errorf("HTTP %d (not retryable)", c)
	}
}

// DeadLetters returns the jobs in the dead-letter store.
func (r *Relay) DeadLetters() ([]*Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.store.LoadJobs(stateDead)
}

// Replay moves dead jobs back to pending with a fresh attempt count.
// No IDs means all dead jobs.
func (r *Relay) Replay(ids []string) (int, error) {
	if r.draining.Load() {
		return 0, ErrShuttingDown
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	jobs, err := r.store.LoadJobs(stateDead)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, j := range jobs {
		if len(want) > 0 && !want[j.ID] {
			continue
		}
		j.Attempts, j.LastError, j.NextAttemptAt = 0, "", time.Now().UTC()
		if err := r.store.MoveJob(j, stateDead, statePending); err != nil {
			return n, err
		}
		r.pending[j.ID] = j
		r.deadCount--
		n++
	}
	r.m.replayed.Add(int64(n))
	r.poke()
	return n, nil
}

// Snapshot returns the current counters and queue sizes.
func (r *Relay) Snapshot() Stats {
	r.mu.Lock()
	pending, dead := len(r.pending), r.deadCount
	r.mu.Unlock()
	return Stats{
		Received: r.m.received.Load(), Duplicates: r.m.duplicates.Load(),
		Delivered: r.m.delivered.Load(), Attempts: r.m.attempts.Load(),
		Retries: r.m.retries.Load(), DeadLettered: r.m.deadLettered.Load(),
		Replayed: r.m.replayed.Load(), Recovered: r.m.recovered.Load(),
		Pending: pending, Dead: dead,
	}
}
