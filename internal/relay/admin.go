package relay

import (
	"encoding/json"
	"sort"
)

// JobView is a job as the admin API shows it.
type JobView struct {
	Job
	State    string `json:"state"` // "pending" or "dead"
	InFlight bool   `json:"in_flight"`
	// Payload shadows Job.Payload so that lists can leave it out.
	Payload json.RawMessage `json:"payload,omitempty"`
}

// TargetStatus is a target as the admin API shows it. It never holds the secret.
type TargetStatus struct {
	Name          string   `json:"name"`
	URL           string   `json:"url"`
	EventTypes    []string `json:"event_types"`
	Signed        bool     `json:"signed"`
	MaxConcurrent int      `json:"max_concurrent"`
	RatePerSec    float64  `json:"rate_per_sec"`
	Burst         int      `json:"burst"`
	InFlight      int      `json:"in_flight"`
	Breaker       string   `json:"breaker"` // "off", "closed", "open" or "half-open"
	BreakerOpens  int64    `json:"breaker_opens"`
	Timeout       Duration `json:"timeout"`      // after the global default
	MaxAttempts   int      `json:"max_attempts"` // after the global default
}

// Targets returns the status of every target, sorted by name.
func (r *Relay) Targets() []TargetStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]TargetStatus, 0, len(r.names))
	for _, name := range r.names {
		ts := r.targets[name]
		st := TargetStatus{
			Name: ts.Name, URL: ts.URL, EventTypes: ts.EventTypes, Signed: ts.Secret != "",
			MaxConcurrent: ts.MaxConcurrent, RatePerSec: ts.RatePerSec, Burst: ts.Burst,
			InFlight: ts.active, Breaker: "off",
			Timeout:     Duration(ts.timeout(r.cfg.Timeout)),
			MaxAttempts: ts.maxAttempts(r.cfg.MaxAttempts),
		}
		if len(st.EventTypes) == 0 {
			st.EventTypes = []string{"*"}
		}
		if ts.bucket != nil {
			st.Burst = int(ts.bucket.burst) // the burst after defaults
		}
		if ts.br != nil {
			st.Breaker, st.BreakerOpens = ts.br.state.String(), ts.br.opens
		}
		out = append(out, st)
	}
	return out
}

// collect returns views of the jobs in the given state ("pending", "dead"
// or "all") that pass keep, oldest first.
func (r *Relay) collect(state string, keep func(*Job) bool, withPayload bool) ([]JobView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []JobView
	add := func(j *Job, state string, inflight bool) {
		if !keep(j) {
			return
		}
		v := JobView{Job: *j, State: state, InFlight: inflight}
		if withPayload {
			v.Payload = j.Payload
		}
		out = append(out, v)
	}
	if state == "pending" || state == "all" {
		for id, j := range r.pending {
			add(j, "pending", r.inflight[id])
		}
	}
	if state == "dead" || state == "all" {
		dead, err := r.store.LoadJobs(stateDead)
		if err != nil {
			return nil, err
		}
		for _, j := range dead {
			add(j, "dead", false)
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if !out[a].CreatedAt.Equal(out[b].CreatedAt) {
			return out[a].CreatedAt.Before(out[b].CreatedAt)
		}
		return out[a].ID < out[b].ID
	})
	return out, nil
}

// ListJobs lists pending and dead jobs without their payloads. State is
// "pending", "dead" or "all". An empty target matches every target. A limit
// of zero means 100, and the largest limit is 1000. It also returns the
// number of jobs that matched before the limit.
func (r *Relay) ListJobs(state, target string, limit int) (views []JobView, total int, err error) {
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, 1000)
	views, err = r.collect(state, func(j *Job) bool { return target == "" || j.Target == target }, false)
	if err != nil {
		return nil, 0, err
	}
	total = len(views)
	if total > limit {
		views = views[:limit]
	}
	return views, total, nil
}

// FindJobs returns every pending or dead job whose job ID or event ID equals
// id, with payloads.
func (r *Relay) FindJobs(id string) ([]JobView, error) {
	return r.collect("all", func(j *Job) bool { return j.ID == id || j.EventID == id }, true)
}
