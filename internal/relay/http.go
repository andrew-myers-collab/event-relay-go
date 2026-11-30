package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const maxBody = 1 << 20

// Handler returns the HTTP API:
//
//	POST /events        store an event (key from Idempotency-Key header or "event_id")
//	GET  /dead          list dead-letter jobs
//	POST /dead/replay   replay {"ids":[...]} or all dead jobs when the body is empty
//	GET  /metrics       Prometheus text format
//	GET  /healthz       200 when running, 503 while shutting down
func (r *Relay) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", r.handleEvent)
	mux.HandleFunc("GET /dead", r.handleDead)
	mux.HandleFunc("POST /dead/replay", r.handleReplay)
	mux.HandleFunc("GET /metrics", r.handleMetrics)
	mux.HandleFunc("GET /healthz", r.handleHealth)
	return mux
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
	writeJSON(w, code, map[string]any{"event_id": id, "duplicate": dup, "targets": len(r.names)})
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
		{"relay_recovered_on_start", "gauge", "Pending jobs loaded from disk at start.", s.Recovered},
		{"relay_queue_pending", "gauge", "Jobs waiting for delivery.", int64(s.Pending)},
		{"relay_queue_dead", "gauge", "Jobs in the dead-letter store.", int64(s.Dead)},
	} {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %d\n", m.name, m.help, m.name, m.kind, m.name, m.v)
	}
}
