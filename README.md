# event-relay-go

[![ci](https://github.com/andrew-myers-collab/event-relay-go/actions/workflows/ci.yml/badge.svg)](https://github.com/andrew-myers-collab/event-relay-go/actions/workflows/ci.yml)

A small integration relay in Go, standard library only. Systems that emit events (for example a warehouse
system that posts "shipment created") often call downstream systems directly. When a downstream system
is slow or down, events get lost or sent twice. This relay sits between them. It accepts JSON events over
HTTP, writes them to a file-backed queue before it answers, and delivers each event to every configured
HTTP target. It sends an idempotency key with every delivery, retries with exponential backoff and jitter,
moves events that cannot be delivered to a dead-letter store, and lets an operator replay them. It survives
a crash or restart without losing accepted events. Each target can have its own routing rules, request
signature, circuit breaker, and concurrency and rate limits, and an operator can inspect pending and dead
events over HTTP.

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
curl 'localhost:8080/admin/events?state=pending'   # pending and dead jobs
```

Or read the targets and their settings from a JSON file (see [Config file](#config-file)):

```sh
go run ./cmd/relay -addr :8080 -data ./data -config targets.json
```

## Sample output

Real output of `go run ./cmd/demo` (parts 1 to 12) from a GitHub Actions run on Linux. Retry timing, the order of
deliveries and latency values change from run to run, because the receiver fails at random. The code runs and
is tested only in GitHub Actions, on Linux and Windows. The CI job uploads the full demo output as an artifact.

```text
== fake receiver fails 40% of requests with 503 and rejects DEMO-BAD-SKU with 422
== 1. post synthetic shipment events (the first one twice)
POST /events DEMO-SHP-1001  -> 202 {"duplicate":false,"event_id":"3a76ce30c8ae6abc3a0c0c3cabc8a57e","targets":2}
  retry     DEMO-SHP-1001  -> billing  attempt 1 failed (HTTP 503), next in 42ms
  delivered DEMO-SHP-1001  -> wms      attempt 1
POST /events DEMO-SHP-1002  -> 202 {"duplicate":false,"event_id":"c3e79071034708c2362e455299ca9db7","targets":2}
  delivered DEMO-SHP-1002  -> wms      attempt 1
  retry     DEMO-SHP-1002  -> billing  attempt 1 failed (HTTP 503), next in 28ms
POST /events DEMO-SHP-1003  -> 202 {"duplicate":false,"event_id":"eb1cff3c1e5e362f5dd02aa47509ca2d","targets":2}
  delivered DEMO-SHP-1003  -> wms      attempt 1
  retry     DEMO-SHP-1003  -> billing  attempt 1 failed (HTTP 503), next in 29ms
POST /events DEMO-SHP-1004  -> 202 {"duplicate":false,"event_id":"386ae5497c193639e222b053bb4cdfe7","targets":2}
  DEAD      DEMO-SHP-1004  -> wms      after 1 attempt(s): HTTP 422 (not retryable)
  retry     DEMO-SHP-1004  -> billing  attempt 1 failed (HTTP 503), next in 49ms
POST /events DEMO-SHP-1005  -> 202 {"duplicate":false,"event_id":"b57c21f9260ebf4169996bfec4490a44","targets":2}
  delivered DEMO-SHP-1005  -> wms      attempt 1
  retry     DEMO-SHP-1005  -> billing  attempt 1 failed (HTTP 503), next in 27ms
POST /events DEMO-SHP-1006  -> 202 {"duplicate":false,"event_id":"93f1d78443a771b06589d9394721e73f","targets":2}
POST /events DEMO-SHP-1001  -> 200 {"duplicate":true,"event_id":"3a76ce30c8ae6abc3a0c0c3cabc8a57e","targets":2}
== 2. relay delivers to targets wms and billing
  retry     DEMO-SHP-1006  -> wms      attempt 1 failed (HTTP 503), next in 39ms
  retry     DEMO-SHP-1006  -> billing  attempt 1 failed (HTTP 503), next in 41ms
  delivered DEMO-SHP-1005  -> billing  attempt 2
  retry     DEMO-SHP-1003  -> billing  attempt 2 failed (HTTP 503), next in 92ms
  delivered DEMO-SHP-1001  -> billing  attempt 2
  retry     DEMO-SHP-1002  -> billing  attempt 2 failed (HTTP 503), next in 92ms
  delivered DEMO-SHP-1006  -> wms      attempt 2
  DEAD      DEMO-SHP-1004  -> billing  after 2 attempt(s): HTTP 422 (not retryable)
  delivered DEMO-SHP-1006  -> billing  attempt 2
  delivered DEMO-SHP-1002  -> billing  attempt 3
  delivered DEMO-SHP-1003  -> billing  attempt 3
== delivered 10, retries 9, dead letters 2
== 3. dead-letter store
dead DEMO-SHP-1004 -> billing: HTTP 422 (not retryable)
dead DEMO-SHP-1004 -> wms: HTTP 422 (not retryable)
== 4. fix the receiver (accept the SKU) and replay the dead letters
POST /dead/replay -> 200 {"replayed":2}
  delivered DEMO-SHP-1004  -> billing  attempt 1
  retry     DEMO-SHP-1004  -> wms      attempt 1 failed (HTTP 503), next in 45ms
  delivered DEMO-SHP-1004  -> wms      attempt 2
== 5. /metrics
relay_events_received_total 6
relay_events_duplicate_total 1
relay_delivery_attempts_total 24
relay_deliveries_succeeded_total 12
relay_delivery_retries_total 10
relay_dead_lettered_total 2
relay_replayed_total 2
relay_events_unrouted_total 0
relay_recovered_on_start 0
relay_queue_pending 0
relay_queue_dead 0
relay_delivery_latency_seconds_sum{target="billing"} 0.003096
relay_delivery_latency_seconds_count{target="billing"} 15
relay_delivery_latency_seconds_sum{target="wms"} 0.001462
relay_delivery_latency_seconds_count{target="wms"} 9
== receiver saw 24 requests: 10 outages, 2 rejects, 12 unique deliveries, 0 duplicates
== OK: all 6 shipment events reached both targets; the duplicate post was dropped
== 6. second relay, with 4 targets read from a JSON config file
  wms      types=[shipment.*] signed=true max_concurrent=2 rate=0/s breaker_after=0
  billing  types=[shipment.shipped] signed=false max_concurrent=0 rate=0/s breaker_after=0
  audit    types=[] signed=false max_concurrent=0 rate=20/s breaker_after=0
  legacy   types=[] signed=false max_concurrent=1 rate=0/s breaker_after=3
== 7. post the six shipment events and one inventory event; routing picks the targets
POST /events DEMO-SHP-1001  shipment.created   -> 202, routed to 3 target(s)
POST /events DEMO-SHP-1002  shipment.created   -> 202, routed to 3 target(s)
POST /events DEMO-SHP-1003  shipment.packed    -> 202, routed to 3 target(s)
  BREAKER   target legacy open after 3 failures in a row; calls pause for 400ms
POST /events DEMO-SHP-1004  shipment.created   -> 202, routed to 3 target(s)
  DEAD      DEMO-SHP-1004  -> wms      after 1 attempt(s): HTTP 422 (not retryable)
POST /events DEMO-SHP-1005  shipment.shipped   -> 202, routed to 4 target(s)
POST /events DEMO-SHP-1006  shipment.shipped   -> 202, routed to 4 target(s)
POST /events DEMO-INV-2001  inventory.adjusted -> 202, routed to 2 target(s)
== 8. receiver B is down: the circuit breaker for target legacy opens and holds its calls
legacy breaker is open after 3 failed calls
calls to legacy in the next 100ms of the 400ms cooldown: 0
== 9. admin endpoints: jobs for target legacy that wait for the breaker
GET /admin/events?state=pending&target=legacy -> 7 job(s)
  pending 3a76ce30c8ae6abc3a0c0c3cabc8a57e__legacy attempts=1 last_error="HTTP 503"
  pending c3e79071034708c2362e455299ca9db7__legacy attempts=1 last_error="HTTP 503"
  pending eb1cff3c1e5e362f5dd02aa47509ca2d__legacy attempts=1 last_error="HTTP 503"
  pending 386ae5497c193639e222b053bb4cdfe7__legacy attempts=0 last_error=""
  pending b57c21f9260ebf4169996bfec4490a44__legacy attempts=0 last_error=""
  pending 93f1d78443a771b06589d9394721e73f__legacy attempts=0 last_error=""
  pending 66aa669aa5c069abbca8f9720919632f__legacy attempts=0 last_error=""
GET /admin/events/3a76ce30c8ae6abc3a0c0c3cabc8a57e__legacy
  state=pending payload={"carrier":"DEMO-CARRIER-A","customer":"Acme Distribution","event_id":"DEMO-SHP-1001","event_type":"shipment.created","lines":[{"qty":12,"sku":"DEMO-1001"}],"warehouse":"WH-DEMO-01"}
== 10. receiver B recovers: the breaker sends one probe, closes, and the held jobs go out
  DEAD      DEMO-SHP-1004  -> audit    after 1 attempt(s): HTTP 422 (not retryable)
== 11. admin endpoints: dead jobs and target status
GET /admin/events?state=dead -> 2 job(s)
  dead 386ae5497c193639e222b053bb4cdfe7__audit: HTTP 422 (not retryable)
  dead 386ae5497c193639e222b053bb4cdfe7__wms: HTTP 422 (not retryable)
  target audit    breaker=off       opens=0 in_flight=0
  target billing  breaker=off       opens=0 in_flight=0
  target legacy   breaker=closed    opens=1 in_flight=0
  target wms      breaker=off       opens=0 in_flight=0
== 12. /metrics: latency histogram for target wms, and breaker lines
relay_breaker_state{target="legacy"} 0
relay_breaker_opens_total{target="legacy"} 1
relay_delivery_latency_seconds_bucket{target="wms",le="0.005"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.01"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.025"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.05"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.1"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.25"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="0.5"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="1"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="2.5"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="5"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="10"} 6
relay_delivery_latency_seconds_bucket{target="wms",le="+Inf"} 6
relay_delivery_latency_seconds_sum{target="wms"} 0.001085
relay_delivery_latency_seconds_count{target="wms"} 6
== receiver A: 15 requests, 13 unique deliveries, 6 signed requests verified, 0 bad signatures
== receiver B: 10 requests, 3 outages, 7 unique deliveries
== OK: routing, signatures, limits, breaker and admin endpoints worked as expected
```

The demo does this, in order:

1. Starts a fake receiver that fails 40% of requests with HTTP 503 and rejects `DEMO-BAD-SKU` with HTTP 422.
2. Posts six synthetic shipment events from `cmd/demo/sample_shipments.json`, plus one duplicate.
3. Prints each delivery, retry (with the backoff delay) and dead letter as it happens.
4. Lists the dead-letter store, "fixes" the receiver, and replays the dead letters.
5. Prints `/metrics` and checks that every event reached both targets exactly once.

Then a second relay runs with four targets that come from `cmd/demo/demo_targets.json`:

6. Loads the config file and prints the settings of each target.
7. Posts the six shipment events and one inventory event. Routing sends each event only to the targets that
   want it, and the demo checks the count for every event.
8. Takes the `legacy` receiver down. Its circuit breaker opens after three failures and holds the calls.
9. Lists the pending `legacy` jobs and inspects one, with the admin endpoints.
10. Brings the receiver back. The breaker sends one probe, closes, and the held jobs go out.
11. Lists the dead jobs (one SKU is rejected) and the target status.
12. Prints the latency histogram for `wms` and the breaker lines from `/metrics`, then checks that every
    receiver counted the expected unique deliveries and that every signature was valid.
13. Deletes one dead job with `DELETE /dead/{id}`, purges the other with `POST /dead/purge`
    (`{"older_than":"0s"}`), prints `relay_dead_purged_total`, and checks that the dead-letter store is
    empty. This part is new. Its output is not in the sample above yet, because the sample comes from a CI
    run and this part has not had one.

## HTTP API

| Method and path             | Token  | Purpose                                                                 |
|-----------------------------|--------|-------------------------------------------------------------------------|
| `POST /events`              | ingest | Store a JSON object. Key from `Idempotency-Key` header or `event_id`. 202 = new, 200 = duplicate. `targets` in the answer is the number of targets that take the event. |
| `GET /dead`                 | admin  | List dead-letter jobs with their last error.                            |
| `POST /dead/replay`         | admin  | Move dead jobs back to the queue. Body `{"ids":[...]}` or empty for all. |
| `DELETE /dead/{id}`         | admin  | Delete one dead job. Answers `{"deleted":1}`, or 404 when no dead job has this ID. |
| `POST /dead/purge`          | admin  | Delete dead jobs older than a duration. Body `{"older_than":"72h"}`. Answers `{"deleted":N}`. |
| `GET /admin/events`         | admin  | List pending and dead jobs. Query: `state=pending\|dead\|all`, `target=`, `limit=`. |
| `GET /admin/events/{id}`    | admin  | Show one job, or all jobs of one event, with payloads.                  |
| `GET /admin/targets`        | admin  | Show each target's settings, in-flight count and circuit breaker state. |
| `GET /metrics`              | none   | Prometheus text format counters, gauges and the latency histogram.      |
| `GET /healthz`              | none   | 200 with queue sizes; 503 while shutting down.                          |

The Token column applies only when that token is set (see [Bearer tokens](#bearer-tokens)). With no
token set, every path is open, as before.

Each delivery is a `POST` to the target with the original body and these headers:
`Idempotency-Key`, `X-Relay-Event-Id`, `X-Relay-Attempt`. A target with a secret also gets
`X-Relay-Timestamp` and `X-Relay-Signature`.

## Config file

`-config targets.json` adds targets to the ones given with `-target`. Only `name` and `url` are required.
An unknown field is an error, so a typo cannot turn a limit off.

```json
{
  "targets": [
    {
      "name": "wms",
      "url": "https://wms.example.test/events",
      "secret": "demo-secret-not-real",
      "event_types": ["shipment.*"],
      "max_concurrent": 2,
      "rate_per_sec": 10,
      "burst": 5,
      "breaker_failures": 5,
      "breaker_cooldown": "30s",
      "timeout": "5s",
      "max_attempts": 4
    }
  ]
}
```

The file can also set `"event_type_field"` at the top level, next to `"targets"` (see
[Routing on a nested field](#routing-on-a-nested-field)). A file with `"targets"` only loads as before.

| Field              | Meaning                                                                      |
|--------------------|------------------------------------------------------------------------------|
| `secret`           | Turns on request signing for this target.                                    |
| `secret_env`       | Name of an environment variable that holds the secret. Use it in place of `secret`, not with it. |
| `event_types`      | Routing rules. Empty means every event.                                      |
| `max_concurrent`   | Most requests in flight to this target. 0 = no cap.                          |
| `rate_per_sec`     | Most requests per second. 0 = no cap.                                        |
| `burst`            | Token bucket size. Default is `rate_per_sec` rounded up. Needs `rate_per_sec`. |
| `breaker_failures` | Failures in a row that open the circuit breaker. 0 = no breaker.             |
| `breaker_cooldown` | Time the breaker stays open, as a string such as `"30s"`. Default 30s.        |
| `timeout`          | Request timeout for this target, as a string such as `"5s"`. 0 = the `-timeout` value. |
| `max_attempts`     | Attempts before dead letter for this target. 0 = the `-max-attempts` value.  |
| `event_type_field` | Top level, not per target. Dotted path of the event type, such as `"meta.type"`. Default `event_type`. |

A `secret` sits in the file as plain text. To keep it out of the file, use `secret_env` (next section).

## Secrets from the environment

A target can name an environment variable in place of a plain-text secret:

```json
{"targets": [{"name": "wms", "url": "https://wms.example.test/events", "secret_env": "WMS_SIGNING_SECRET"}]}
```

`LoadTargets` reads the variable when the relay starts. These are errors, and the relay does not start:

- Both `secret` and `secret_env` are set on one target.
- The variable is not set, or is empty. The error names the variable, never a value.

The resolved secret never shows in `/admin/targets` (it shows `"signed": true` only). The demo config
still uses `secret`, so the demo runs with no setup.

## Service flags

| Flag                        | Default | Meaning                                                              |
|-----------------------------|---------|----------------------------------------------------------------------|
| `-addr`                     | `:8080` | Listen address.                                                      |
| `-data`                     | `data`  | Queue directory.                                                     |
| `-target name=url`          |         | A delivery target. Repeat for more.                                  |
| `-config FILE`              |         | JSON file with targets and their settings (adds to `-target`).       |
| `-workers`                  | 4       | Parallel deliveries.                                                 |
| `-max-attempts`             | 8       | Attempts before dead letter.                                         |
| `-base-backoff`             | 500ms   | First retry delay.                                                   |
| `-max-backoff`              | 30s     | Retry delay cap.                                                     |
| `-timeout`                  | 10s     | Per-request timeout.                                                 |
| `-grace`                    | 15s     | Shutdown grace period.                                               |
| `-seen-ttl`                 | 0       | Remove `seen/` markers older than this, such as `168h`. 0 = keep forever. |
| `-admin-token`              | empty   | Bearer token for `/admin/*`, `/dead` and `/dead/*`. Env `RELAY_ADMIN_TOKEN` when the flag is empty. |
| `-ingest-token`             | empty   | Bearer token for `POST /events`. Env `RELAY_INGEST_TOKEN` when the flag is empty. |

In Go, the same settings are fields of `relay.Config`: `SeenTTL`, `AdminToken`, `IngestToken` and
`EventTypeField` are new, and their zero values keep the old behavior. `relay.LoadConfig` reads a config
file with its top-level settings; `relay.LoadTargets` still returns the targets only.

## Bearer tokens

With `-admin-token` or `-ingest-token` set, the guarded paths need this header:

```sh
curl -H "Authorization: Bearer $RELAY_ADMIN_TOKEN" localhost:8080/admin/targets
curl -X POST localhost:8080/events -H "Authorization: Bearer $RELAY_INGEST_TOKEN" \
  -H "Idempotency-Key: DEMO-SHP-1001" -d '{"event_type":"shipment.created"}'
```

A missing or wrong token gets HTTP 401, the header `WWW-Authenticate: Bearer` and the body
`{"error":"unauthorized"}`. The admin token guards `/admin/*`, `/dead` and `/dead/*` (replay, delete and
purge). The ingest token
guards `POST /events`. One token does not open the paths of the other. `/healthz` and `/metrics` stay open,
so health checks and scrapers need no token. The compare uses `crypto/subtle.ConstantTimeCompare` on
SHA-256 sums of both values, so its time does not depend on the token. Prefer the environment variables to
the flags, because other users of the host can see process flags. The token travels in clear text over
plain HTTP, so use TLS in front of the relay when the network is not trusted.

## Expiry for seen markers

Each accepted key leaves a small marker file in `seen/`. With `-seen-ttl 168h` (`Config.SeenTTL`), the
relay removes a marker when its file modification time is older than now minus the TTL. It prunes once at
start and then once an hour, from the existing scheduler loop (no extra goroutine). The default, 0, keeps
markers forever, as before.

A key whose marker was pruned is accepted again as a new event. Pick a TTL that is longer than the time
in which a sender can resend the same event. `relay_seen_pruned_total` counts the removed markers.

## Jobs for unknown targets

A job keeps the name of its target. When a target is renamed or removed from the config, its pending jobs
stay in `pending/` and go to the dead-letter store when they are due, as before. At start the relay now
logs one warning per unknown name:

```
WARNING   2 pending job(s) for target "old-wms", which is not configured; they will go to the dead-letter store
```

`Relay.OrphanTargets()` returns the pending count per unknown name, and the gauge
`relay_jobs_unknown_target` shows the total. To keep the jobs, restore the old name, or let them dead-letter
and replay them after you add the target back.

## Routing by event type

A target takes an event when the event's `event_type` string matches one of the target's `event_types`.
A rule is an exact type (`shipment.shipped`), a prefix (`shipment.*`, which matches `shipment.created` but
not `shipment`), or `*`. A target without rules takes every event, including events with no `event_type`.
The relay writes one job per matching target. An event that no target takes is marked as seen, so a resend
is a duplicate, and `relay_events_unrouted_total` counts it. Routing happens when the event arrives. A
change to the rules does not move jobs that are already queued.

## Routing on a nested field

By default the relay reads the top-level `event_type`. To route on a field inside the event, set
`event_type_field` at the top of the config file (`Config.EventTypeField` in Go):

```json
{"event_type_field": "meta.type", "targets": [{"name": "wms", "url": "https://wms.example.test/events", "event_types": ["shipment.*"]}]}
```

The relay walks the dotted path through JSON objects. With `meta.type`, the event
`{"meta":{"type":"shipment.created"}}` has the type `shipment.created`. The value must be a string. A
missing key, a step that is not an object, or a value that is not a string gives the event no type, so
only targets without rules (or with `*`) take it. With a nested field set, the top-level `event_type` is
not read. An empty path part, such as `meta..type`, is a config error. The default path keeps the old
behavior exactly.

## Retry-After

When a target answers 429 or 503 with a `Retry-After` header, the next attempt waits for the larger of
the backoff and that value, capped by `-max-backoff`. Only whole seconds are read, such as
`Retry-After: 30`. A date form, a negative or fractional number, or text is ignored, and the backoff
applies. A `Retry-After` on other status codes is ignored. The cap means a target cannot hold a job for
longer than `-max-backoff` per attempt.

## Per-target timeout and attempts

A target can set `"timeout": "5s"` and `"max_attempts": 4` in the config file. The request to that
target uses its timeout, and its jobs go to the dead-letter store after its number of failed attempts.
0 or no field means the global `-timeout` and `-max-attempts`. A negative value is a config error.
`/admin/targets` shows the values in use for each target as `timeout` and `max_attempts`, after the
global defaults.

## Dead-letter purge

```sh
curl -X DELETE localhost:8080/dead/<job id>                         # {"deleted":1}
curl -X POST localhost:8080/dead/purge -d '{"older_than":"72h"}'    # {"deleted":N}
```

Both delete jobs from `dead/` only. Pending jobs are never touched. `DELETE /dead/{id}` takes a job ID
(`<event id>__<target>`) and answers 404 when no dead job has it. `POST /dead/purge` deletes the dead
jobs whose `created_at` is more than `older_than` in the past; `"0s"` deletes all of them. A missing,
negative or badly formed `older_than`, or an unknown field, gets 400. Both need the admin token when it
is set. `relay_dead_purged_total` counts the deleted jobs. A deleted job cannot be replayed, and its
seen marker stays, so a resend of the same key is still a duplicate.

## Request signatures

For a target with a `secret`, every delivery attempt carries two headers:

```
X-Relay-Timestamp: 1700000000
X-Relay-Signature: sha256=<hex HMAC-SHA256 of "<timestamp>.<raw body>">
```

The relay signs at send time, so a retry has a new timestamp. A receiver checks the signature and rejects
old timestamps to stop replays. `internal/sign` has `Verify` for this, and the fake receiver uses it:

```go
err := sign.Verify(secret, r.Header, body, time.Now(), 5*time.Minute)
```

Compare in constant time (`Verify` does). Sign the raw bytes, not a parsed copy.

## Circuit breaker

With `breaker_failures: N`, a target's breaker opens after N failed calls in a row. A failure is a network
error, a timeout, 408, 429 or 5xx. While the breaker is open, no call goes to that target, and its jobs wait
in the queue. Waiting does not use up attempts, so the jobs do not move to the dead-letter store. After the
cooldown, one probe call goes out (half-open). If it succeeds, the breaker closes. If it fails, the breaker
opens again for another cooldown. A 4xx answer such as 422 counts as a healthy target, because the target
answered. State shows in `/admin/targets` and in `relay_breaker_state` (0 closed, 1 open, 2 half-open).

## Concurrency and rate limits

`max_concurrent` caps the calls in flight to one target. `rate_per_sec` and `burst` set a token bucket: a
call needs one token, and tokens refill at `rate_per_sec` up to `burst`. A job that waits for a limit stays
pending, does not use up an attempt, and goes out when the limit allows. Older jobs go first. The limits
apply per target, so one slow target does not block the others, except that all targets share the worker
pool (`-workers`).

## Admin endpoints

```sh
curl 'localhost:8080/admin/events?state=pending&target=wms&limit=20'
curl  localhost:8080/admin/events/<job id or event id>
curl  localhost:8080/admin/targets
```

The list leaves out payloads. It returns `total` (matches) and `count` (returned, default limit 100,
largest 1000). A job shows `state` (`pending` or `dead`), `attempts`, `next_attempt_at`, `last_error` and
`in_flight`. Inspect takes a job ID (`<event id>__<target>`) or an event ID, and returns the payloads.
Delivered jobs are deleted, so they do not show. Set `-admin-token` to guard these endpoints (see
[Bearer tokens](#bearer-tokens)).

## Latency histogram

`/metrics` has `relay_delivery_latency_seconds`, a Prometheus histogram with a `target` label. It times
every delivery attempt that got an answer or a network error, from the start of the request to the end of
the response body (up to 64 KiB is read). Attempts that shutdown aborts are not counted. Buckets in seconds:
0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, and `+Inf`.

```
relay_delivery_latency_seconds_bucket{target="wms",le="0.05"} 6
relay_delivery_latency_seconds_sum{target="wms"} 0.001085
relay_delivery_latency_seconds_count{target="wms"} 6
```

These lines come from the demo output above (the other buckets are left out).

## Metrics

| Metric                              | Type      | Meaning                                                   |
|-------------------------------------|-----------|-----------------------------------------------------------|
| `relay_events_received_total`       | counter   | Events accepted (not counting duplicates).                |
| `relay_events_duplicate_total`      | counter   | Events dropped because the idempotency key was seen.      |
| `relay_delivery_attempts_total`     | counter   | HTTP delivery attempts.                                   |
| `relay_deliveries_succeeded_total`  | counter   | Jobs delivered with a 2xx response.                       |
| `relay_delivery_retries_total`      | counter   | Failed attempts scheduled for retry.                      |
| `relay_dead_lettered_total`         | counter   | Jobs moved to the dead-letter store.                      |
| `relay_replayed_total`              | counter   | Dead jobs moved back to pending.                          |
| `relay_events_unrouted_total`       | counter   | Events that no target accepted by its routing rules.      |
| `relay_recovered_on_start`          | gauge     | Pending jobs loaded from disk at start.                   |
| `relay_queue_pending`               | gauge     | Jobs waiting for delivery.                                |
| `relay_queue_dead`                  | gauge     | Jobs in the dead-letter store.                            |
| `relay_seen_pruned_total`           | counter   | Seen markers removed because they were older than the seen TTL. |
| `relay_jobs_unknown_target`         | gauge     | Pending jobs whose target is not configured.              |
| `relay_dead_purged_total`           | counter   | Dead jobs deleted by `DELETE /dead/{id}` or `POST /dead/purge`. |
| `relay_breaker_state`               | gauge     | Per target with a breaker: 0 closed, 1 open, 2 half-open. |
| `relay_breaker_opens_total`         | counter   | Per target with a breaker: times the breaker opened.      |
| `relay_delivery_latency_seconds`    | histogram | Per target: duration of delivery attempts.                |

Demo part 5 leaves out `relay_seen_pruned_total`, `relay_jobs_unknown_target` and
`relay_dead_purged_total`, so its output stays the same. The demo does not set a TTL or rename a target, so
the first two would print only 0. Part 13 prints `relay_dead_purged_total` after it purges the dead jobs.

## Design notes

- **One file per job.** An event becomes one job per target. A job is a JSON file, and its directory
  is its state: `pending/`, `dead/`. Delivered jobs are deleted. Every write goes to a temp file, is
  synced, then renamed, so a crash never leaves a half-written job. Temp files left by a crash are
  removed at start.
- **Deduplication.** The event ID is a SHA-256 of the idempotency key. A marker in `seen/` records each
  accepted key, so duplicates are dropped even after a restart. With `-seen-ttl`, old markers expire.
- **At-least-once delivery.** If the relay crashes after a target accepts a job but before the file is
  deleted, the job goes out again after restart. Targets must use the `Idempotency-Key` header to drop
  repeats. The fake receiver shows this.
- **Retries.** 2xx = done. 408, 429, 5xx and network errors = retry. Other 4xx = dead letter at once,
  because a retry cannot help. Delay = `base * 2^(attempt-1)`, capped, with "equal jitter" (half fixed,
  half random). A `Retry-After` in seconds on 429 or 503 can make the delay longer, up to the cap. After
  `max-attempts` failures (or the target's `max_attempts`) the job goes to `dead/`.
- **Graceful shutdown.** On SIGINT/SIGTERM the HTTP server stops intake, then the workers finish open
  deliveries. If the grace period ends first, open requests are aborted and their jobs stay in
  `pending/` without an attempt counted.
- **Simple scheduling.** A ticker picks due jobs from an in-memory index, oldest first, and hands them to a
  worker pool. The same step applies the per-target limits: a job is dispatched only if its target is under
  `max_concurrent`, has a token, and its breaker allows a call. All of that state sits behind the one
  existing mutex, and the latency histogram uses atomic counters, so no new lock is needed.
- **Limits do not cost attempts.** A job that waits for a limit or an open breaker is not dispatched, so its
  attempt count does not change and it cannot dead-letter while it waits.

## Layout

```
cmd/relay/        service entry point (flags, signals)
cmd/demo/         one-command demo, synthetic events, demo_targets.json
internal/relay/   queue store, scheduler, delivery, limits, config file, HTTP API, tests
internal/sign/    HMAC-SHA256 request signing and checking
internal/flaky/   fake receiver that fails on purpose and can check signatures
```

## Limits

- Single process. Two relays must not share one data directory.
- One file per job suits thousands of queued jobs, not millions. The scheduler scans the in-memory index
  on each tick.
- No ordering guarantee between events. Retries can deliver a later event first.
- Authentication is one shared bearer token per role (admin, ingest). There are no users, scopes or token
  rotation without a restart, and the relay has no TLS of its own.
- Targets are read at start. A change needs a restart. A changed target name still makes old jobs for that
  name fail to the dead-letter store; the relay now warns about them at start.
- Breaker, bucket and in-flight state are in memory. A restart resets them.
- Limits apply per relay process, not across several relays.
- `/admin/events` reads the dead-letter directory from disk on each call. It suits thousands of jobs.
- Secrets come from the config file or from environment variables. There is no secret store support.

## License

MIT. See `LICENSE`.
