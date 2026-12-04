// Command relay runs the event relay as an HTTP service.
//
//	relay -addr :8080 -data ./data -target wms=http://localhost:9001/events -target billing=http://localhost:9002/in
//	relay -addr :8080 -data ./data -config targets.json
//	RELAY_ADMIN_TOKEN=... relay -config targets.json -seen-ttl 168h
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"eventrelay/internal/relay"
)

type targetList []relay.Target

func (t *targetList) String() string { return fmt.Sprint(*t) }

func (t *targetList) Set(v string) error {
	name, url, ok := strings.Cut(v, "=")
	if !ok {
		return errors.New("use name=url")
	}
	*t = append(*t, relay.Target{Name: name, URL: url})
	return nil
}

func main() {
	var targets targetList
	addr := flag.String("addr", ":8080", "listen address")
	data := flag.String("data", "data", "queue directory")
	workers := flag.Int("workers", 4, "parallel deliveries")
	attempts := flag.Int("max-attempts", 8, "attempts before dead letter")
	base := flag.Duration("base-backoff", 500*time.Millisecond, "first retry delay")
	maxB := flag.Duration("max-backoff", 30*time.Second, "retry delay cap")
	timeout := flag.Duration("timeout", 10*time.Second, "per-request timeout")
	grace := flag.Duration("grace", 15*time.Second, "shutdown grace period")
	flag.Var(&targets, "target", "delivery target as name=url (repeat for more)")
	config := flag.String("config", "", "JSON file with targets and their settings (adds to -target)")
	seenTTL := flag.Duration("seen-ttl", 0, "remove seen markers older than this, such as 168h (0 = keep forever)")
	adminToken := flag.String("admin-token", "", "bearer token for /admin/*, /dead and /dead/* (or env RELAY_ADMIN_TOKEN)")
	ingestToken := flag.String("ingest-token", "", "bearer token for POST /events (or env RELAY_INGEST_TOKEN)")
	flag.Parse()
	if *adminToken == "" {
		*adminToken = os.Getenv("RELAY_ADMIN_TOKEN")
	}
	if *ingestToken == "" {
		*ingestToken = os.Getenv("RELAY_INGEST_TOKEN")
	}

	logger := log.New(os.Stderr, "relay ", log.LstdFlags)
	var typeField string
	if *config != "" {
		fromFile, err := relay.LoadConfig(*config)
		if err != nil {
			logger.Fatal(err)
		}
		logger.Printf("loaded %d target(s) from %s", len(fromFile.Targets), *config)
		targets = append(fromFile.Targets, targets...)
		typeField = fromFile.EventTypeField
	}
	r, err := relay.New(relay.Config{
		DataDir: *data, Targets: targets, Workers: *workers, MaxAttempts: *attempts,
		BaseBackoff: *base, MaxBackoff: *maxB, Timeout: *timeout, Logger: logger,
		SeenTTL: *seenTTL, AdminToken: *adminToken, IngestToken: *ingestToken,
		EventTypeField: typeField,
	})
	if err != nil {
		logger.Fatal(err)
	}
	s := r.Snapshot()
	logger.Printf("recovered %d pending, %d dead jobs from %s", s.Pending, s.Dead, *data)
	r.Start()

	srv := &http.Server{Addr: *addr, Handler: r.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatal(err)
		}
	}()
	logger.Printf("listening on %s", *addr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	// Stop intake first, then let the workers finish.
	logger.Print("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), *grace)
	defer cancel()
	srv.Shutdown(sctx)
	if err := r.Shutdown(sctx); err != nil {
		logger.Printf("grace period ended; open jobs stay queued: %v", err)
	}
	logger.Print("stopped")
}
