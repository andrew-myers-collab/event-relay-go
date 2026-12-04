package relay

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxBody = 1 << 20

// Handler returns the HTTP API:
//
//	POST /events             store an event (key from Idempotency-Key header or "event_id")
//	GET  /dead               list dead-letter jobs
//	POST /dead/replay        replay {"ids":[...]} or all dead jobs when the body is empty
//	DELETE /dead/{id}        delete one dead job
//	POST /dead/purge         delete dead jobs older than {"older_than":"72h"}
//	GET  /admin/events       list pending and dead jobs (?state=pending|dead|all&target=&limit=)
//	GET  /admin/events/{id}  show one job, or all jobs of one event, with payloads
//	GET  /admin/targets      show target settings and circuit breaker state
//	GET  /metrics            Prometheus text format
//	GET  /healthz            200 when running, 503 while shutting down
//
// With Config.IngestToken set, POST /events needs "Authorization: Bearer
// <token>". With Config.AdminToken set, /dead, /dead/* and /admin/* need
// the admin token. /metrics and /healthz stay open.
func (r *Relay) Handler() http.Handler {
	ingest := func(h http.HandlerFunc) http.HandlerFunc { return requireToken(r.cfg.IngestToken, h) }
	admin := func(h http.HandlerFunc) http.HandlerFunc { return requireToken(r.cfg.AdminToken, h) }
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", ingest(r.handleEvent))
	mux.HandleFunc("GET /dead", admin(r.handleDead))
	mux.HandleFunc("POST /dead/replay", admin(r.handleReplay))
	mux.HandleFunc("DELETE /dead/{id}", admin(r.handleDeleteDead))
	mux.HandleFunc("POST /dead/purge", admin(r.handlePurge))
	mux.HandleFunc("GET /admin/events", admin(r.handleAdminList))
	mux.HandleFunc("GET /admin/events/{id}", admin(r.handleAdminGet))
	mux.HandleFunc("GET /admin/targets", admin(r.handleAdminTargets))
	mux.HandleFunc("GET /metrics", r.handleMetrics)
	mux.HandleFunc("GET /healthz", r.handleHealth)
	return mux
}

// requireToken wraps h so that it runs only with "Authorization: Bearer
// <token>". An empty token leaves h open. Both sides are hashed first, so
// the compare takes the same time for any length.
func requireToken(token string, h http.HandlerFunc) http.HandlerFunc {
	if token == "" {
		return h
	}
	want := sha256.Sum256([]byte(token))
	return func(w http.ResponseWriter, req *http.Request) {
		scheme, got, _ := strings.Cut(req.Header.Get("Authorization"), " ")
		sum := sha256.Sum256([]byte(got))
		if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare(sum[:], want[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		h(w, req)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	if errors.Is(err, ErrShuttingDown) {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (r *Relay) handleEvent(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, maxBody))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
		return
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be a JSON object"})
		return
	}
	key := strings.TrimSpace(req.Header.Get("Idempotency-Key"))
	if key == "" {
		json.Unmarshal(obj["event_id"], &key)
	}
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "send an Idempotency-Key header or an event_id field"})
		return
	}
	id, dup, err := r.Ingest(key, body)
	if err != nil {
		writeErr(w, err)
		return
	}
	code := http.StatusAccepted
	if dup {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"event_id": id, "duplicate": dup, "targets": len(r.route(body))})
}

func (r *Relay) handleAdminList(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	state := q.Get("state")
	switch state {
	case "":
		state = "all"
	case "pending", "dead", "all":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "state must be pending, dead or all"})
		return
	}
	limit := 0
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be a positive number"})
			return
		}
		limit = n
	}
	views, total, err := r.ListJobs(state, q.Get("target"), limit)
	if err != nil {
		writeErr(w, err)
		return
	}
	if views == nil {
		views = []JobView{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"total": total, "count": len(views), "events": views})
}

func (r *Relay) handleAdminGet(w http.ResponseWriter, req *http.Request) {
	views, err := r.FindJobs(req.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	if len(views) == 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending or dead job with this job ID or event ID"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(views), "events": views})
}

func (r *Relay) handleAdminTargets(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, r.Targets())
}

func (r *Relay) handleDead(w http.ResponseWriter, _ *http.Request) {
	jobs, err := r.DeadLetters()
	if err != nil {
		writeErr(w, err)
		return
	}
	if jobs == nil {
		jobs = []*Job{}
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (r *Relay) handleReplay(w http.ResponseWriter, req *http.Request) {
	var in struct {
		IDs []string `json:"ids"`
	}
	err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxBody)).Decode(&in)
	if err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must be {\"ids\":[...]} or empty"})
		return
	}
	n, err := r.Replay(in.IDs)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"replayed": n})
}

func (r *Relay) handleDeleteDead(w http.ResponseWriter, req *http.Request) {
	ok, err := r.DeleteDead(req.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no dead job with this ID"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"deleted": 1})
}

func (r *Relay) handlePurge(w http.ResponseWriter, req *http.Request) {
	var in struct {
		OlderThan *Duration `json:"older_than"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil || in.OlderThan == nil || *in.OlderThan < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": `body must be {"older_than":"72h"}`})
		return
	}
	n, err := r.PurgeDead(time.Duration(*in.OlderThan))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"deleted": n})
}

func (r *Relay) handleHealth(w http.ResponseWriter, _ *http.Request) {
	s := r.Snapshot()
	status, code := "ok", http.StatusOK
	if r.draining.Load() {
		status, code = "draining", http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"status": status, "pending": s.Pending, "dead": s.Dead})
}

func (r *Relay) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	s := r.Snapshot()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, m := range []struct {
		name, kind, help string
		v                int64
	}{
		{"relay_events_received_total", "counter", "Events accepted (not counting duplicates).", s.Received},
		{"relay_events_duplicate_total", "counter", "Events dropped because the idempotency key was seen.", s.Duplicates},
		{"relay_delivery_attempts_total", "counter", "HTTP delivery attempts.", s.Attempts},
		{"relay_deliveries_succeeded_total", "counter", "Jobs delivered with a 2xx response.", s.Delivered},
		{"relay_delivery_retries_total", "counter", "Failed attempts scheduled for retry.", s.Retries},
		{"relay_dead_lettered_total", "counter", "Jobs moved to the dead-letter store.", s.DeadLettered},
		{"relay_replayed_total", "counter", "Dead jobs moved back to pending.", s.Replayed},
		{"relay_events_unrouted_total", "counter", "Events that no target accepted by its routing rules.", s.Unrouted},
		{"relay_recovered_on_start", "gauge", "Pending jobs loaded from disk at start.", s.Recovered},
		{"relay_queue_pending", "gauge", "Jobs waiting for delivery.", int64(s.Pending)},
		{"relay_queue_dead", "gauge", "Jobs in the dead-letter store.", int64(s.Dead)},
		{"relay_seen_pruned_total", "counter", "Seen markers removed because they were older than the seen TTL.", s.SeenPruned},
		{"relay_jobs_unknown_target", "gauge", "Pending jobs whose target is not configured.", int64(s.UnknownTarget)},
		{"relay_dead_purged_total", "counter", "Dead jobs deleted by DELETE /dead/{id} or POST /dead/purge.", s.DeadPurged},
	} {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %d\n", m.name, m.help, m.name, m.kind, m.name, m.v)
	}

	// Circuit breaker lines appear only for targets that have a breaker.
	var withBreaker []TargetStatus
	for _, t := range r.Targets() {
		if t.Breaker != "off" {
			withBreaker = append(withBreaker, t)
		}
	}
	if len(withBreaker) > 0 {
		fmt.Fprint(w, "# HELP relay_breaker_state Circuit breaker per target: 0 closed, 1 open, 2 half-open.\n# TYPE relay_breaker_state gauge\n")
		for _, t := range withBreaker {
			fmt.Fprintf(w, "relay_breaker_state{target=%q} %d\n", t.Name, map[string]int{"closed": 0, "open": 1, "half-open": 2}[t.Breaker])
		}
		fmt.Fprint(w, "# HELP relay_breaker_opens_total Times the circuit breaker opened.\n# TYPE relay_breaker_opens_total counter\n")
		for _, t := range withBreaker {
			fmt.Fprintf(w, "relay_breaker_opens_total{target=%q} %d\n", t.Name, t.BreakerOpens)
		}
	}

	// Latency of each completed HTTP attempt, per target.
	const lat = "relay_delivery_latency_seconds"
	fmt.Fprintf(w, "# HELP %s Duration of delivery attempts that got an answer or a network error.\n# TYPE %s histogram\n", lat, lat)
	for _, name := range r.names {
		r.targets[name].hist.writeSeries(w, lat, name)
	}
}
