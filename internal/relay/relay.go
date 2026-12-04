// Package relay accepts JSON events, keeps them in a file-backed queue and
// delivers them to HTTP targets with retries, backoff and a dead-letter store.
// Each target can have routing rules, a request signature, a circuit breaker
// and limits on concurrency and rate.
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
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"eventrelay/internal/sign"
)

// ErrShuttingDown is returned when the relay no longer accepts work.
var ErrShuttingDown = errors.New("relay is shutting down")

var targetName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Target is a named HTTP endpoint. Only Name and URL are required. The JSON
// tags match the config file read by LoadTargets.
type Target struct {
	Name string `json:"name"`
	URL  string `json:"url"`

	// Secret turns on HMAC-SHA256 signing. See package sign.
	Secret string `json:"secret,omitempty"`
	// SecretEnv names an environment variable that holds the secret.
	// LoadTargets reads it into Secret. Set Secret or SecretEnv, not both.
	SecretEnv string `json:"secret_env,omitempty"`
	// EventTypes limits which events go to this target: "a.b", "a.*" or "*".
	// Empty means every event.
	EventTypes []string `json:"event_types,omitempty"`
	// MaxConcurrent caps requests in flight to this target. 0 means no cap.
	MaxConcurrent int `json:"max_concurrent,omitempty"`
	// RatePerSec caps requests per second. Burst is the bucket size
	// (default: RatePerSec rounded up). 0 means no cap.
	RatePerSec float64 `json:"rate_per_sec,omitempty"`
	Burst      int     `json:"burst,omitempty"`
	// BreakerFailures is the number of failures in a row that opens the
	// circuit breaker. 0 turns the breaker off. BreakerCooldown is how long
	// it stays open (default 30s).
	BreakerFailures int      `json:"breaker_failures,omitempty"`
	BreakerCooldown Duration `json:"breaker_cooldown,omitempty"`
	// Timeout and MaxAttempts replace Config.Timeout and Config.MaxAttempts
	// for this target. 0 means the global value.
	Timeout     Duration `json:"timeout,omitempty"`
	MaxAttempts int      `json:"max_attempts,omitempty"`
}

// timeout returns the request timeout of the target.
func (t *targetState) timeout(global time.Duration) time.Duration {
	if t.Timeout > 0 {
		return time.Duration(t.Timeout)
	}
	return global
}

// maxAttempts returns the attempts before dead letter for the target.
func (t *targetState) maxAttempts(global int) int {
	if t.MaxAttempts > 0 {
		return t.MaxAttempts
	}
	return global
}

// targetState is a target plus its runtime state.
type targetState struct {
	Target
	hist *histogram // atomic, needs no lock

	// These fields are guarded by Relay.mu.
	br     *breaker // nil when the breaker is off
	bucket *bucket  // nil when there is no rate limit
	active int      // deliveries dispatched and not yet finished
}

// admit decides whether one more job may go to the target now. When it
// returns true, the caller must run the job and then call Relay.release.
func (t *targetState) admit(now time.Time) bool {
	if t.MaxConcurrent > 0 && t.active >= t.MaxConcurrent {
		return false
	}
	if t.bucket != nil && !t.bucket.ready(now) {
		return false
	}
	// The breaker goes last because allow may grant a half-open probe.
	if t.br != nil && !t.br.allow(now) {
		return false
	}
	if t.bucket != nil {
		t.bucket.take()
	}
	t.active++
	return true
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

	// SeenTTL is how long a seen marker is kept. 0 means forever. An
	// expired key is accepted again as a new event.
	SeenTTL time.Duration
	// AdminToken guards /admin/*, /dead and /dead/replay. Empty means open.
	AdminToken string
	// IngestToken guards POST /events. Empty means open.
	IngestToken string
	// EventTypeField is the dotted path of the event type in a payload,
	// such as "meta.type". Empty means "event_type".
	EventTypeField string
}

// defaultEventTypeField is the routing field when the config sets none.
const defaultEventTypeField = "event_type"

// maxRetryAfter caps a Retry-After value before it becomes a Duration, so
// a very large number cannot overflow.
const maxRetryAfter = 24 * time.Hour

// seenPruneEvery is the time between two prunes of the seen markers.
const seenPruneEvery = time.Hour

// Stats is a point-in-time copy of the relay counters.
type Stats struct {
	Received, Duplicates, Delivered, Attempts, Retries int64
	DeadLettered, Replayed, Recovered, Unrouted        int64
	Pending, Dead                                      int
	SeenPruned                                         int64
	UnknownTarget                                      int // pending jobs whose target is not configured
	DeadPurged                                         int64
}

type counters struct {
	received, duplicates, delivered, attempts, retries atomic.Int64
	deadLettered, replayed, recovered, unrouted        atomic.Int64
	seenPruned, deadPurged                             atomic.Int64
}

// Relay is the queue plus its delivery workers.
type Relay struct {
	cfg     Config
	store   *Store
	targets map[string]*targetState // read-only after New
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

	lastPrune time.Time // set in New, then used only by the scheduler
}

// New opens the store and loads jobs that were pending before a restart.
func New(cfg Config) (*Relay, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("DataDir is required")
	}
	if len(cfg.Targets) == 0 {
		return nil, errors.New("at least one target is required")
	}
	if cfg.SeenTTL < 0 {
		return nil, errors.New("SeenTTL must not be negative")
	}
	setDefault(&cfg.EventTypeField, defaultEventTypeField)
	for _, part := range strings.Split(cfg.EventTypeField, ".") {
		if part == "" {
			return nil, fmt.Errorf("bad event_type_field %q (use a dotted path such as meta.type)", cfg.EventTypeField)
		}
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
		targets:  map[string]*targetState{},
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
		if err := validateTarget(t); err != nil {
			return nil, err
		}
		if _, dup := r.targets[t.Name]; dup {
			return nil, fmt.Errorf("duplicate target %q", t.Name)
		}
		ts := &targetState{Target: t, hist: newHistogram()}
		if t.BreakerFailures > 0 {
			cooldown := time.Duration(t.BreakerCooldown)
			if cooldown == 0 {
				cooldown = defaultBreakerCooldown
			}
			ts.br = newBreaker(t.BreakerFailures, cooldown)
		}
		if t.RatePerSec > 0 {
			burst := t.Burst
			if burst == 0 {
				burst = max(1, int(math.Ceil(t.RatePerSec)))
			}
			ts.bucket = newBucket(t.RatePerSec, burst, time.Now())
		}
		r.targets[t.Name] = ts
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

	orphans := r.OrphanTargets()
	var unknown []string
	for name := range orphans {
		unknown = append(unknown, name)
	}
	sort.Strings(unknown)
	for _, name := range unknown {
		r.logf("WARNING   %d pending job(s) for target %q, which is not configured; they will go to the dead-letter store",
			orphans[name], name)
	}
	if cfg.SeenTTL > 0 {
		r.pruneSeen(time.Now())
	}
	return r, nil
}

// OrphanTargets returns, for each target name that is not configured, the
// number of pending jobs for it. Such jobs come from an earlier run with a
// different config. They go to the dead-letter store when they are due.
func (r *Relay) OrphanTargets() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int{}
	for _, j := range r.pending {
		if _, ok := r.targets[j.Target]; !ok {
			out[j.Target]++
		}
	}
	return out
}

// pruneSeen removes the seen markers older than SeenTTL. It holds ingestMu,
// so a prune cannot run between the seen check and the write of an ingest.
func (r *Relay) pruneSeen(now time.Time) {
	r.lastPrune = now
	r.ingestMu.Lock()
	n, err := r.store.PruneSeen(now.Add(-r.cfg.SeenTTL))
	r.ingestMu.Unlock()
	r.m.seenPruned.Add(int64(n))
	if err != nil {
		r.logf("cannot prune seen markers: %v", err)
	}
	if n > 0 {
		r.logf("pruned %d seen marker(s) older than %v", n, r.cfg.SeenTTL)
	}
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

// retryDelay returns the wait before the next attempt: the larger of the
// backoff and the target's Retry-After value, capped at limit.
func retryDelay(backoff, retryAfter, limit time.Duration) time.Duration {
	return min(max(backoff, retryAfter), limit)
}

// parseRetryAfter reads a Retry-After header in whole seconds. It returns 0
// for an empty, negative, fractional or date value, so the backoff applies.
func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" || strings.Trim(v, "0123456789") != "" {
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n > int64(maxRetryAfter/time.Second) {
		return maxRetryAfter // only digits, so the error is an overflow
	}
	return time.Duration(n) * time.Second
}

// route returns the names of the targets that take this payload, by its
// event type and the routing rules of each target.
func (r *Relay) route(payload []byte) []string {
	typ := eventTypeAt(payload, r.cfg.EventTypeField)
	var out []string
	for _, name := range r.names {
		if matchEvent(r.targets[name].EventTypes, typ) {
			out = append(out, name)
		}
	}
	return out
}

// Ingest stores one event for every target whose routing rules accept it.
// An event that no target accepts is recorded as seen and counted as
// unrouted. A key that was seen before returns duplicate=true and stores
// nothing.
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
	for _, name := range r.route(payload) {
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
	if len(jobs) == 0 {
		r.m.unrouted.Add(1)
	}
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
		if r.cfg.SeenTTL > 0 && time.Since(r.lastPrune) >= seenPruneEvery {
			r.pruneSeen(time.Now())
		}
		due := r.due()
		for i, j := range due {
			select {
			case r.work <- j:
			case <-r.stop:
				r.mu.Lock()
				for _, rest := range due[i:] {
					r.release(rest)
				}
				r.mu.Unlock()
				return
			}
		}
	}
}

// due marks and returns the jobs that may go out now: their retry time has
// come and their target accepts one more call (concurrency cap, rate limit
// and circuit breaker). Jobs that wait for a limit stay pending and do not
// use up an attempt. Older jobs go first.
func (r *Relay) due() []*Job {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	var ready []*Job
	for id, j := range r.pending {
		if !r.inflight[id] && !j.NextAttemptAt.After(now) {
			ready = append(ready, j)
		}
	}
	sort.Slice(ready, func(a, b int) bool {
		if !ready[a].NextAttemptAt.Equal(ready[b].NextAttemptAt) {
			return ready[a].NextAttemptAt.Before(ready[b].NextAttemptAt)
		}
		return ready[a].ID < ready[b].ID
	})
	var out []*Job
	for _, j := range ready {
		// A job for an unknown target goes out so that post can dead-letter it.
		if ts := r.targets[j.Target]; ts != nil && !ts.admit(now) {
			continue
		}
		r.inflight[j.ID] = true
		out = append(out, j)
	}
	return out
}

// release ends the dispatch of a job. The caller holds r.mu.
func (r *Relay) release(j *Job) {
	delete(r.inflight, j.ID)
	if ts := r.targets[j.Target]; ts != nil {
		ts.active--
	}
}

func (r *Relay) deliver(j *Job) {
	ts := r.targets[j.Target] // nil for an unknown target
	start := time.Now()
	permanent, retryAfter, err := r.post(j)
	elapsed := time.Since(start)
	aborted := err != nil && r.ctx.Err() != nil
	if ts != nil && !aborted {
		ts.hist.observe(elapsed)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.release(j)

	if aborted {
		if ts != nil && ts.br != nil {
			ts.br.cancel()
		}
		return // Shutdown aborted the request; the job stays as it was.
	}
	if ts != nil && ts.br != nil {
		// A 4xx answer shows that the target is up, so it is not a failure.
		if err == nil || permanent {
			ts.br.success()
		} else if ts.br.failure(time.Now()) {
			r.logf("BREAKER   target %s open after %d failures in a row; calls pause for %v",
				ts.Name, ts.BreakerFailures, ts.br.cooldown)
		}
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
	maxAttempts := r.cfg.MaxAttempts
	if ts != nil {
		maxAttempts = ts.maxAttempts(maxAttempts)
	}
	if permanent || j.Attempts >= maxAttempts {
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
	wait = retryDelay(wait, retryAfter, r.cfg.MaxBackoff)
	j.NextAttemptAt = time.Now().Add(wait)
	if e := r.store.SaveJob(statePending, j); e != nil {
		r.logf("cannot save retry state for %s: %v", j.ID, e)
	}
	r.m.retries.Add(1)
	r.logf("retry     %-14s -> %-8s attempt %d failed (%v), next in %v",
		j.IdempotencyKey, j.Target, j.Attempts, err, wait.Round(time.Millisecond))
}

// post sends the job once. permanent=true means a retry cannot help.
// retryAfter is the Retry-After value of a 429 or 503 answer, or 0.
func (r *Relay) post(j *Job) (permanent bool, retryAfter time.Duration, err error) {
	r.m.attempts.Add(1)
	ts, ok := r.targets[j.Target]
	if !ok {
		return true, 0, fmt.Errorf("target %q is not configured", j.Target)
	}
	ctx, cancel := context.WithTimeout(r.ctx, ts.timeout(r.cfg.Timeout))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL, bytes.NewReader(j.Payload))
	if err != nil {
		return true, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", j.IdempotencyKey)
	req.Header.Set("X-Relay-Event-Id", j.EventID)
	req.Header.Set("X-Relay-Attempt", fmt.Sprint(j.Attempts+1))
	if ts.Secret != "" {
		// Sign at send time, so every retry carries a fresh timestamp.
		sign.Apply(req.Header, ts.Secret, j.Payload, time.Now())
	}
	resp, err := r.cfg.Client.Do(req)
	if err != nil {
		return false, 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	c := resp.StatusCode
	if c == http.StatusTooManyRequests || c == http.StatusServiceUnavailable {
		retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	switch {
	case c >= 200 && c < 300:
		return false, 0, nil
	case c == http.StatusRequestTimeout || c == http.StatusTooManyRequests || c >= 500:
		return false, retryAfter, fmt.Errorf("HTTP %d", c)
	default:
		return true, 0, fmt.Errorf("HTTP %d (not retryable)", c)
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

// jobIDPattern matches the job IDs the relay writes (<event id>__<target>).
// DeleteDead checks it, so an ID from a URL cannot leave the dead directory.
var jobIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,200}$`)

// DeleteDead removes one job from the dead-letter store. It returns false
// when no dead job has this ID.
func (r *Relay) DeleteDead(id string) (bool, error) {
	if !jobIDPattern.MatchString(id) {
		return false, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := os.Stat(r.store.path(stateDead, id+".json")); err != nil {
		return false, nil
	}
	if err := r.store.DeleteJob(stateDead, id); err != nil {
		return false, err
	}
	r.deadCount--
	r.m.deadPurged.Add(1)
	return true, nil
}

// PurgeDead removes the dead jobs whose CreatedAt is more than olderThan in
// the past, and returns how many it removed. Pending jobs are not touched.
func (r *Relay) PurgeDead(olderThan time.Duration) (int, error) {
	if olderThan < 0 {
		return 0, errors.New("older_than must not be negative")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	jobs, err := r.store.LoadJobs(stateDead)
	if err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-olderThan)
	n := 0
	for _, j := range jobs {
		if !j.CreatedAt.Before(cutoff) {
			continue
		}
		if err := r.store.DeleteJob(stateDead, j.ID); err != nil {
			r.m.deadPurged.Add(int64(n))
			return n, err
		}
		r.deadCount--
		n++
	}
	r.m.deadPurged.Add(int64(n))
	return n, nil
}

// Snapshot returns the current counters and queue sizes.
func (r *Relay) Snapshot() Stats {
	r.mu.Lock()
	pending, dead, unknown := len(r.pending), r.deadCount, 0
	for _, j := range r.pending {
		if _, ok := r.targets[j.Target]; !ok {
			unknown++
		}
	}
	r.mu.Unlock()
	return Stats{
		Received: r.m.received.Load(), Duplicates: r.m.duplicates.Load(),
		Delivered: r.m.delivered.Load(), Attempts: r.m.attempts.Load(),
		Retries: r.m.retries.Load(), DeadLettered: r.m.deadLettered.Load(),
		Replayed: r.m.replayed.Load(), Recovered: r.m.recovered.Load(),
		Unrouted: r.m.unrouted.Load(), Pending: pending, Dead: dead,
		SeenPruned: r.m.seenPruned.Load(), UnknownTarget: unknown,
		DeadPurged: r.m.deadPurged.Load(),
	}
}
