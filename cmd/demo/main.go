// Command demo runs the relay against a flaky fake receiver and prints what
// happens: retries, one dead letter, a replay, and the final metrics.
//
//	go run ./cmd/demo
package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"eventrelay/internal/flaky"
	"eventrelay/internal/relay"
)

//go:embed sample_shipments.json
var sampleShipments []byte

func main() {
	failRate := flag.Float64("fail-rate", 0.4, "share of requests the fake receiver fails with 503")
	seed := flag.Uint64("seed", 7, "seed for the fake receiver's failures")
	flag.Parse()
	if err := run(*failRate, *seed); err != nil {
		fmt.Fprintln(os.Stderr, "demo failed:", err)
		os.Exit(1)
	}
}

func run(failRate float64, seed uint64) error {
	dir, err := os.MkdirTemp("", "event-relay-demo-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	recv := flaky.New(failRate, seed)
	recv.SetRejectSKU("DEMO-BAD-SKU")
	rs := httptest.NewServer(recv)
	defer rs.Close()

	r, err := relay.New(relay.Config{
		DataDir: dir,
		Targets: []relay.Target{{Name: "wms", URL: rs.URL + "/wms"}, {Name: "billing", URL: rs.URL + "/billing"}},
		Workers: 4, MaxAttempts: 8, BaseBackoff: 50 * time.Millisecond, MaxBackoff: 800 * time.Millisecond,
		Timeout: 2 * time.Second, Logger: log.New(os.Stdout, "  ", 0),
	})
	if err != nil {
		return err
	}
	r.Start()
	api := httptest.NewServer(r.Handler())
	defer api.Close()

	fmt.Printf("== fake receiver fails %.0f%% of requests with 503 and rejects DEMO-BAD-SKU with 422\n", failRate*100)
	fmt.Println("== 1. post synthetic shipment events (the first one twice)")
	var events []map[string]any
	if err := json.Unmarshal(sampleShipments, &events); err != nil {
		return err
	}
	events = append(events, events[0])
	for _, ev := range events {
		body, _ := json.Marshal(ev)
		code, out, err := call(api.URL+"/events", string(body))
		if err != nil {
			return err
		}
		fmt.Printf("POST /events %-14s -> %d %s\n", ev["event_id"], code, out)
	}

	fmt.Println("== 2. relay delivers to targets wms and billing")
	if err := waitIdle(r); err != nil {
		return err
	}
	s := r.Snapshot()
	fmt.Printf("== delivered %d, retries %d, dead letters %d\n", s.Delivered, s.Retries, s.Dead)

	fmt.Println("== 3. dead-letter store")
	dead, err := r.DeadLetters()
	if err != nil {
		return err
	}
	for _, j := range dead {
		fmt.Printf("dead %s -> %s: %s\n", j.IdempotencyKey, j.Target, j.LastError)
	}

	fmt.Println("== 4. fix the receiver (accept the SKU) and replay the dead letters")
	recv.SetRejectSKU("")
	code, out, err := call(api.URL+"/dead/replay", "")
	if err != nil {
		return err
	}
	fmt.Printf("POST /dead/replay -> %d %s\n", code, out)
	if err := waitIdle(r); err != nil {
		return err
	}

	fmt.Println("== 5. /metrics")
	resp, err := http.Get(api.URL + "/metrics")
	if err != nil {
		return err
	}
	m, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, line := range strings.Split(string(m), "\n") {
		// Part 5 keeps its original metric list; later metrics are left out.
		if strings.HasPrefix(line, "relay_seen_pruned_total") || strings.HasPrefix(line, "relay_jobs_unknown_target") ||
			strings.HasPrefix(line, "relay_dead_purged_total") {
			continue
		}
		if strings.HasPrefix(line, "relay_") && !strings.Contains(line, "_bucket") {
			fmt.Println(line)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Shutdown(ctx); err != nil {
		return err
	}

	rst := recv.Stats()
	want := (len(events) - 1) * 2 // unique events times two targets
	fmt.Printf("== receiver saw %d requests: %d outages, %d rejects, %d unique deliveries, %d duplicates\n",
		rst.Attempts, rst.Failures, rst.Rejects, rst.Unique, rst.Duplicates)
	if rst.Unique != want {
		return fmt.Errorf("receiver accepted %d unique deliveries, want %d", rst.Unique, want)
	}
	fmt.Printf("== OK: all %d shipment events reached both targets; the duplicate post was dropped\n", len(events)-1)
	return runConfigured()
}

func call(url, body string) (int, string, error) {
	resp, err := http.Post(url, "application/json", bytes.NewBufferString(body))
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(b)), nil
}

func waitIdle(r *relay.Relay) error {
	deadline := time.Now().Add(60 * time.Second)
	for r.Snapshot().Pending > 0 {
		if time.Now().After(deadline) {
			return errors.New("queue did not drain in 60s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}
