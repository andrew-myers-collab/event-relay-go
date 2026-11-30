# event-relay-go

A small integration relay in Go, standard library only. Systems that emit events (for example a warehouse
system that posts "shipment created") often call downstream systems directly. When a downstream system
is slow or down, events get lost or sent twice. This relay sits between them. It accepts JSON events over
HTTP, writes them to a file-backed queue before it answers, and delivers each event to every configured
HTTP target. It sends an idempotency key with every delivery, retries with exponential backoff and jitter,
moves events that cannot be delivered to a dead-letter store, and lets an operator replay them. It survives
a crash or restart without losing accepted events.

All data in this repository is synthetic. Names such as "Acme Distribution", "WH-DEMO-01" and
"DEMO-1001" are invented.

## Quick start (30 seconds)

Requires Go 1.25 or later.

```sh
go run ./cmd/demo          # one-command demo with a flaky fake receiver
go test ./...              # delivery, retry, dedup, dead letter, crash recovery
go vet ./...
```

Run the service against your own targets:

```sh
go run ./cmd/relay -addr :8080 -data ./data \
  -target wms=http://localhost:9001/events \
  -target billing=http://localhost:9002/in

curl -X POST localhost:8080/events -H "Idempotency-Key: DEMO-SHP-1001" \
  -d '{"event_type":"shipment.created","sku":"DEMO-1001","qty":12}'
curl localhost:8080/metrics
curl localhost:8080/dead
curl -X POST localhost:8080/dead/replay            # all, or -d '{"ids":["<job id>"]}'
```

## Sample output

Not captured yet. The build machine blocks newly built executables, so the demo has not been run there.
Run `go run ./cmd/demo` and paste its output here before publishing.

The demo does this, in order:

1. Starts a fake receiver that fails 40% of requests with HTTP 503 and rejects `DEMO-BAD-SKU` with HTTP 422.
2. Posts six synthetic shipment events from `cmd/demo/sample_shipments.json`, plus one duplicate.
3. Prints each delivery, retry (with the backoff delay) and dead letter as it happens.
4. Lists the dead-letter store, "fixes" the receiver, and replays the dead letters.
5. Prints `/metrics` and checks that every event reached both targets exactly once.

## HTTP API

| Method and path      | Purpose                                                                 |
|----------------------|-------------------------------------------------------------------------|
| `POST /events`       | Store a JSON object. Key from `Idempotency-Key` header or `event_id`. 202 = new, 200 = duplicate. |
| `GET /dead`          | List dead-letter jobs with their last error.                            |
| `POST /dead/replay`  | Move dead jobs back to the queue. Body `{"ids":[...]}` or empty for all. |
| `GET /metrics`       | Prometheus text format counters and gauges.                             |
| `GET /healthz`       | 200 with queue sizes; 503 while shutting down.                          |

Each delivery is a `POST` to the target with the original body and these headers:
`Idempotency-Key`, `X-Relay-Event-Id`, `X-Relay-Attempt`.

## Design notes

- **One file per job.** An event becomes one job per target. A job is a JSON file, and its directory
  is its state: `pending/`, `dead/`. Delivered jobs are deleted. Every write goes to a temp file, is
  synced, then renamed, so a crash never leaves a half-written job. Temp files left by a crash are
  removed at start.
- **Deduplication.** The event ID is a SHA-256 of the idempotency key. A marker in `seen/` records each
  accepted key, so duplicates are dropped even after a restart.
- **At-least-once delivery.** If the relay crashes after a target accepts a job but before the file is
  deleted, the job goes out again after restart. Targets must use the `Idempotency-Key` header to drop
  repeats. The fake receiver shows this.
- **Retries.** 2xx = done. 408, 429, 5xx and network errors = retry. Other 4xx = dead letter at once,
  because a retry cannot help. Delay = `base * 2^(attempt-1)`, capped, with "equal jitter" (half fixed,
  half random). After `max-attempts` failures the job goes to `dead/`.
- **Graceful shutdown.** On SIGINT/SIGTERM the HTTP server stops intake, then the workers finish open
  deliveries. If the grace period ends first, open requests are aborted and their jobs stay in
  `pending/` without an attempt counted.
- **Simple scheduling.** A ticker picks due jobs from an in-memory index and hands them to a worker pool.

## Layout

```
cmd/relay/        service entry point (flags, signals)
cmd/demo/         one-command demo and synthetic sample events
internal/relay/   queue store, scheduler, delivery, HTTP API, tests
internal/flaky/   fake receiver that fails on purpose
```

## Limits

- Single process. Two relays must not share one data directory.
- One file per job suits thousands of queued jobs, not millions. The scheduler scans the in-memory index
  on each tick.
- No ordering guarantee between events. Retries can deliver a later event first.
- No authentication on the HTTP API. Put it behind a gateway or bind it to localhost.
- The `seen/` markers grow without limit. There is no expiry yet.
- Target configuration is by flags. A changed target name makes old jobs for that name fail to the
  dead-letter store.

## License

MIT. See `LICENSE`.
