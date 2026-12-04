# fleet-events

[![CI](https://github.com/Ashaz-Ahmad/fleet-events/actions/workflows/ci.yml/badge.svg)](https://github.com/Ashaz-Ahmad/fleet-events/actions/workflows/ci.yml)

A small Go service that models how a robotaxi fleet could stream vehicle events through a message
queue. An HTTP API accepts events, publishes them to Apache Kafka keyed by vehicle ID, and a consumer
applies them to in-memory vehicle state. Failures are retried, then dead-lettered.

```
 POST /events ──► validate ──► Kafka topic fleet.events ──► consumer ──► vehicle state ──► GET /vehicles
 (202 queued)                  (key = vehicle_id)            │  retry w/ backoff
                                                             └► fleet.events.dlq (permanent or exhausted)
```

## Why it is built this way

- **Key by vehicle ID.** Kafka keeps order within a partition, so one vehicle's events are applied in
  order while different vehicles are processed in parallel.
- **At-least-once delivery.** Offsets are committed only after a message is handled, so a crash can
  redeliver it. Applying events is therefore idempotent: a bounded set of seen event IDs ignores repeats.
- **Two kinds of failure.** A transient error (for example the store is briefly unavailable) is retried
  with exponential backoff. A permanent error (malformed JSON, or a transition that can never be valid,
  such as `RIDE_STARTED` for a vehicle that was never assigned a ride) goes straight to the dead-letter
  topic with the reason, attempts and original payload, so one bad event cannot block a partition.
- **202, not 200.** `POST /events` only means the event is queued. State changes when the consumer
  processes it, so reads are eventually consistent.
- **Broker interface.** The service depends on small `Producer`/`Consumer` interfaces. The tests run
  against an in-memory broker with the same partitioning, ordering and redelivery behaviour; the Kafka
  adapter lives behind the `kafka` build tag.

## Vehicle state machine

| Event | Allowed from | Result |
|---|---|---|
| `VEHICLE_READY` | new, IDLE, CHARGING, FAULTED | IDLE |
| `RIDE_ASSIGNED` | IDLE | ASSIGNED |
| `RIDE_STARTED` | ASSIGNED (same ride) | ON_TRIP |
| `RIDE_COMPLETED` | ON_TRIP (same ride) | IDLE, rides_completed + 1 |
| `CHARGE_STARTED` | IDLE | CHARGING |
| `CHARGE_COMPLETED` | CHARGING | IDLE |
| `FAULT_REPORTED` | any | FAULTED |

## Run it

In memory (no dependencies, Go 1.24+):

```sh
go run ./cmd/fleetd
```

Against Kafka:

```sh
docker compose up -d                     # or: podman compose up -d
go run -tags kafka ./cmd/fleetd          # KAFKA_BROKERS=localhost:9092 KAFKA_GROUP=fleetd
```

Try it:

```sh
post() { curl -s -X POST localhost:8080/events -d "$1"; echo; }
post '{"type":"VEHICLE_READY","vehicle_id":"car-1"}'
post '{"type":"RIDE_ASSIGNED","vehicle_id":"car-1","ride_id":"r1"}'
post '{"type":"RIDE_STARTED","vehicle_id":"car-1","ride_id":"r1"}'
post '{"type":"RIDE_COMPLETED","vehicle_id":"car-1","ride_id":"r1"}'
curl -s localhost:8080/vehicles/car-1
curl -s localhost:8080/stats
```

Endpoints: `POST /events`, `GET /vehicles`, `GET /vehicles/{id}`, `GET /stats`, `GET /healthz`.

## Tests

```sh
go test -race ./...                                              # unit tests, in-memory broker
docker compose up -d
go test -tags kafka -race -count=1 ./internal/integration/...    # against real Kafka
```

The unit tests cover event validation, every state transition, duplicate delivery, the dedup window,
per-key ordering and redelivery in the broker, retry/backoff/dead-letter behaviour in the processor, and
the HTTP API end to end through the queue.

The integration test runs the real wiring (HTTP API, Kafka producer, consumer group, processor) against
`KAFKA_BROKERS` (default `localhost:9092`): the ride lifecycle for one vehicle, then an invalid event
that must land on the dead-letter topic with its reason and original payload. Each run uses its own
topics and consumer group. It skips when no broker is reachable, except in CI, where it fails. CI runs
both suites, with Kafka as a service container.

## What testing against real Kafka found

The in-memory broker passed every test, but the first run against a real broker found four bugs:

- **Nothing was consumed on a fresh cluster.** A consumer group that forms before its topic exists
  gets no partitions and never rebalances. The first publishes to a new topic also failed with
  `Unknown Topic Or Partition`, because auto-creation lags and the client caches that metadata. Fix:
  create both topics explicitly at startup.
- **Every POST took about 1 second.** The Kafka writer waits up to 1s to fill a batch by default, and
  each request writes a single message synchronously. Fix: a 5ms batch timeout. POSTs now take about 8ms.
- **A broker outage took down the API.** The consumer returned the dial error, and the service treated
  that as fatal and shut down the HTTP server. Fix: the consumer logs and retries, because the Kafka
  reader reconnects on its own. A failed commit isn't fatal either: the next commit covers the offset,
  and a redelivered message is deduplicated.
- **Publishes during an outage had no time bound.** A POST took 7.4s when the broker refused
  connections, and could take minutes if the network dropped packets. Fix: a 5s publish timeout, so
  clients get a 503 quickly.

Partitions are chosen with murmur2 over the vehicle ID, the same hash Java clients and the Kafka CLI
use, so per-vehicle ordering holds whichever client produced the event.

## Known limitations

- **A 503 means the outcome is unknown, not that nothing was written.** A message that timed out can
  still be delivered once the broker comes back. Clients should retry with the same event `id`, which
  the consumer deduplicates. If a client sends no `id`, the server generates one, so a retry is a new
  event and can be applied twice.
- **Vehicle state is held in memory.** A restart resumes from the committed offset with an empty
  store, so vehicles seen before the restart are gone until they send new events.
- **Deduplication only covers recent events.** The consumer remembers a bounded set of event IDs, so a
  duplicate that arrives much later than the original isn't caught.

## Possible next steps

Persist state (Postgres) and rebuild it from the topic on startup, and add a lag/metrics endpoint.
