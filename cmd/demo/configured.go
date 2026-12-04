package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"time"

	"eventrelay/internal/flaky"
	"eventrelay/internal/relay"
)

//go:embed demo_targets.json
var demoTargets []byte

// filterWriter passes on only the log lines that contain one of the words.
type filterWriter struct {
	w     io.Writer
	words []string
}

func (f filterWriter) Write(p []byte) (int, error) {
	for _, w := range f.words {
		if strings.Contains(string(p), w) {
			f.w.Write(p)
			break
		}
	}
	return len(p), nil
}

// runConfigured is the second part of the demo. It loads targets from a
// JSON file and shows routing, signatures, limits, the circuit breaker,
// the admin endpoints and the latency histogram.
func runConfigured() error {
	dir, err := os.MkdirTemp("", "event-relay-demo2-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	// Receiver A is healthy. It checks the signature on /wms and rejects one SKU.
	recvA := flaky.New(0, 1)
	recvA.SetRejectSKU("DEMO-BAD-SKU")
	recvA.SetSecret("/wms", "demo-secret-not-real")
	srvA := httptest.NewServer(recvA)
	defer srvA.Close()
	// Receiver B starts down. It stands in for a slow legacy system.
	recvB := flaky.New(0, 2)
	recvB.SetDown(true)
	srvB := httptest.NewServer(recvB)
	defer srvB.Close()

	text := strings.NewReplacer("http://RECEIVER-A", srvA.URL, "http://RECEIVER-B", srvB.URL).Replace(string(demoTargets))
	cfgPath := filepath.Join(dir, "targets.json")
	if err := os.WriteFile(cfgPath, []byte(text), 0o644); err != nil {
		return err
	}
	targets, err := relay.LoadTargets(cfgPath)
	if err != nil {
		return err
	}
	fmt.Printf("== 6. second relay, with %d targets read from a JSON config file\n", len(targets))
	for _, t := range targets {
		fmt.Printf("  %-8s types=%v signed=%v max_concurrent=%d rate=%g/s breaker_after=%d\n",
			t.Name, t.EventTypes, t.Secret != "", t.MaxConcurrent, t.RatePerSec, t.BreakerFailures)
	}

	r, err := relay.New(relay.Config{
		DataDir: filepath.Join(dir, "queue"), Targets: targets,
		Workers: 4, MaxAttempts: 8, BaseBackoff: 50 * time.Millisecond, MaxBackoff: 400 * time.Millisecond,
		Timeout: 2 * time.Second,
		Logger:  log.New(filterWriter{os.Stdout, []string{"BREAKER", "DEAD"}}, "  ", 0),
	})
	if err != nil {
		return err
	}
	r.Start()
	api := httptest.NewServer(r.Handler())
	defer api.Close()

	fmt.Println("== 7. post the six shipment events and one inventory event; routing picks the targets")
	var events []map[string]any
	if err := json.Unmarshal(sampleShipments, &events); err != nil {
		return err
	}
	events = append(events, map[string]any{"event_id": "DEMO-INV-2001", "event_type": "inventory.adjusted", "sku": "DEMO-1001", "qty": -2})
	wantTargets := map[string]int{"shipment.created": 3, "shipment.packed": 3, "shipment.shipped": 4, "inventory.adjusted": 2}
	for _, ev := range events {
		body, _ := json.Marshal(ev)
		code, out, err := call(api.URL+"/events", string(body))
		if err != nil {
			return err
		}
		var resp struct {
			Targets int `json:"targets"`
		}
		json.Unmarshal([]byte(out), &resp)
		fmt.Printf("POST /events %-14s %-18s -> %d, routed to %d target(s)\n", ev["event_id"], ev["event_type"], code, resp.Targets)
		if want := wantTargets[ev["event_type"].(string)]; resp.Targets != want {
			return fmt.Errorf("%s was routed to %d targets, want %d", ev["event_id"], resp.Targets, want)
		}
	}

	fmt.Println("== 8. receiver B is down: the circuit breaker for target legacy opens and holds its calls")
	if err := waitFor("the legacy breaker to open", func() bool { return targetStatus(r, "legacy").Breaker == "open" }); err != nil {
		return err
	}
	atOpen := recvB.Stats().Attempts
	fmt.Printf("legacy breaker is open after %d failed calls\n", atOpen)
	time.Sleep(100 * time.Millisecond)
	fmt.Printf("calls to legacy in the next 100ms of the 400ms cooldown: %d\n", recvB.Stats().Attempts-atOpen)

	fmt.Println("== 9. admin endpoints: jobs for target legacy that wait for the breaker")
	var list struct {
		Total  int `json:"total"`
		Events []struct {
			ID        string `json:"id"`
			Attempts  int    `json:"attempts"`
			LastError string `json:"last_error"`
		} `json:"events"`
	}
	if err := getJSON(api.URL+"/admin/events?state=pending&target=legacy", &list); err != nil {
		return err
	}
	fmt.Printf("GET /admin/events?state=pending&target=legacy -> %d job(s)\n", list.Total)
	for _, e := range list.Events {
		fmt.Printf("  pending %s attempts=%d last_error=%q\n", e.ID, e.Attempts, e.LastError)
	}
	if len(list.Events) == 0 {
		return errors.New("no pending legacy jobs while the breaker is open")
	}
	var one struct {
		Events []struct {
			State   string          `json:"state"`
			Payload json.RawMessage `json:"payload"`
		} `json:"events"`
	}
	if err := getJSON(api.URL+"/admin/events/"+list.Events[0].ID, &one); err != nil {
		return err
	}
	if len(one.Events) != 1 {
		return fmt.Errorf("inspect returned %d jobs, want 1", len(one.Events))
	}
	fmt.Printf("GET /admin/events/%s\n  state=%s payload=%s\n", list.Events[0].ID, one.Events[0].State, one.Events[0].Payload)

	fmt.Println("== 10. receiver B recovers: the breaker sends one probe, closes, and the held jobs go out")
	recvB.SetDown(false)
	if err := waitIdle(r); err != nil {
		return err
	}

	fmt.Println("== 11. admin endpoints: dead jobs and target status")
	var dead struct {
		Total  int `json:"total"`
		Events []struct {
			ID        string `json:"id"`
			LastError string `json:"last_error"`
		} `json:"events"`
	}
	if err := getJSON(api.URL+"/admin/events?state=dead", &dead); err != nil {
		return err
	}
	fmt.Printf("GET /admin/events?state=dead -> %d job(s)\n", dead.Total)
	for _, e := range dead.Events {
		fmt.Printf("  dead %s: %s\n", e.ID, e.LastError)
	}
	var statuses []relay.TargetStatus
	if err := getJSON(api.URL+"/admin/targets", &statuses); err != nil {
		return err
	}
	for _, s := range statuses {
		fmt.Printf("  target %-8s breaker=%-9s opens=%d in_flight=%d\n", s.Name, s.Breaker, s.BreakerOpens, s.InFlight)
	}

	fmt.Println("== 12. /metrics: latency histogram for target wms, and breaker lines")
	resp, err := http.Get(api.URL + "/metrics")
	if err != nil {
		return err
	}
	m, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, line := range strings.Split(string(m), "\n") {
		if strings.HasPrefix(line, `relay_delivery_latency_seconds_bucket{target="wms"`) ||
			strings.HasPrefix(line, `relay_delivery_latency_seconds_sum{target="wms"`) ||
			strings.HasPrefix(line, `relay_delivery_latency_seconds_count{target="wms"`) ||
			strings.HasPrefix(line, "relay_breaker_") {
			fmt.Println(line)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		return err
	}

	a, b := recvA.Stats(), recvB.Stats()
	fmt.Printf("== receiver A: %d requests, %d unique deliveries, %d signed requests verified, %d bad signatures\n",
		a.Attempts, a.Unique, a.Verified, a.BadSignatures)
	fmt.Printf("== receiver B: %d requests, %d outages, %d unique deliveries\n", b.Attempts, b.Failures, b.Unique)
	// wms takes 5 (one SKU is rejected), billing 2, audit 6 (the same one is rejected).
	switch {
	case a.Unique != 13:
		return fmt.Errorf("receiver A accepted %d unique deliveries, want 13", a.Unique)
	case b.Unique != 7:
		return fmt.Errorf("receiver B accepted %d unique deliveries, want 7", b.Unique)
	case a.BadSignatures != 0 || a.Verified == 0:
		return fmt.Errorf("signature check: %d verified, %d bad", a.Verified, a.BadSignatures)
	case dead.Total != 2:
		return fmt.Errorf("%d dead jobs, want 2 (the rejected SKU on wms and audit)", dead.Total)
	}
	fmt.Println("== OK: routing, signatures, limits, breaker and admin endpoints worked as expected")
	return purgeDead(api.URL, r, dead.Events[0].ID)
}

// purgeDead is part 13. It deletes one dead job by ID, then purges the rest
// by age. The relay is stopped, but the API still answers.
func purgeDead(apiURL string, r *relay.Relay, firstID string) error {
	fmt.Println("== 13. dead-letter purge: delete one dead job by ID, then purge the rest by age")
	code, out, err := request(http.MethodDelete, apiURL+"/dead/"+firstID, "")
	if err != nil {
		return err
	}
	fmt.Printf("DELETE /dead/%s -> %d %s\n", firstID, code, out)
	body := `{"older_than":"0s"}`
	code, out, err = request(http.MethodPost, apiURL+"/dead/purge", body)
	if err != nil {
		return err
	}
	fmt.Printf("POST /dead/purge %s -> %d %s\n", body, code, out)
	s := r.Snapshot()
	fmt.Printf("relay_dead_purged_total %d\n", s.DeadPurged)
	if s.Dead != 0 || s.DeadPurged != 2 {
		return fmt.Errorf("after purge: %d dead jobs and %d purged, want 0 and 2", s.Dead, s.DeadPurged)
	}
	fmt.Println("== OK: the dead-letter store is empty")
	return nil
}

func request(method, url, body string) (int, string, error) {
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(b)), nil
}

func targetStatus(r *relay.Relay, name string) relay.TargetStatus {
	for _, s := range r.Targets() {
		if s.Name == name {
			return s
		}
	}
	return relay.TargetStatus{}
}

func waitFor(what string, cond func() bool) error {
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

func getJSON(url string, v any) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
