# Fleet Pulse

A real-time fleet telemetry pipeline built to be operated, not just demoed. Simulated vehicles stream GPS positions through Redpanda into PostgreSQL and onto a live Mapbox map. SLOs, burn-rate alerts, end-to-end tracing and measured failure drills show how it holds up and where it breaks.

## Architecture

```mermaid
flowchart LR
    sim["simulator (Go)<br/>1,000 vehicles"] -->|"Protobuf, keyed by vehicle ID"| rp[("Redpanda<br/>topic: positions")]
    rp -->|consume| pipe

    subgraph server["server (Go)"]
        pipe["pipeline<br/>batch + retry"]
        hub["WebSocket hub"]
        api["HTTP API<br/>/vehicles /readyz /metrics"]
    end

    pipe -->|"write batch"| pg[("PostgreSQL<br/>vehicles_latest<br/>positions_history")]
    pipe -->|"then push"| hub
    api -->|read| pg
    hub -->|"/ws updates"| map["map page<br/>Mapbox GL JS"]
    api -->|"GET /vehicles"| map

    subgraph obs["observability"]
        prom["Prometheus<br/>SLO rules, alerts"] --> am["Alertmanager"]
        otel["OTel Collector"] --> jaeger["Jaeger"]
        prom --> graf["Grafana"]
        jaeger --> graf
        am --> graf
    end

    sim -.->|metrics| prom
    api -.->|metrics| prom
    sim -.->|traces| otel
    pipe -.->|traces| otel
```

The server writes a batch to Postgres first and only then pushes it to browsers, so the live feed never shows a position that isn't stored. Kafka offsets are committed only after the write succeeds (at-least-once), and the history table's key `(vehicle_id, event_ts)` makes redelivery harmless. The WebSocket broadcast is non-blocking: a slow browser is dropped rather than allowed to stall the write loop.

| Component | Role |
| --- | --- |
| `simulator` | One goroutine per vehicle doing a random walk in a London bounding box; publishes Protobuf to `positions`, keyed by vehicle ID. Doubles as the load generator (`-vehicles`, `-rate`) |
| Redpanda | Kafka-compatible broker (single node); `positions` has 6 partitions and 1 h retention |
| `server` | Consumes `positions` in a consumer group, batch-writes to Postgres (retrying a failed batch forever with backoff, so an outage shows as lag, not loss), pushes each batch's newest position per vehicle over WebSocket, serves `GET /vehicles`, `/metrics`, `/healthz` and `/readyz` |
| PostgreSQL | `vehicles_latest` (current state per vehicle, never rolled back by a late message) and `positions_history` (every reading, deduplicated on `vehicle_id, event_ts`) |
| `web/map.html` | Mapbox GL JS, embedded in the server; vehicles silent for more than 60 s turn grey |
| Prometheus, Alertmanager, Grafana | Metrics, SLO recording rules, burn-rate and stall alerts, dashboards provisioned as code |
| OTel Collector, Jaeger | Receive and store traces |
| Redpanda Console | Web UI for topics and consumer groups |

**Stack:** Go · Redpanda (franz-go) · PostgreSQL (pgx) · Protobuf · Mapbox GL JS · Prometheus · Alertmanager · Grafana · OpenTelemetry · Jaeger · Docker Compose

## Quick start

**Prerequisites:** Docker Desktop or OrbStack with about 4 GB of memory free, `make`, and a free [Mapbox access token](https://account.mapbox.com/access-tokens/) (the public one, starting `pk.`). Go 1.24+ is only needed to run the tests; the services build inside Docker.

```bash
git clone https://github.com/collinsbwl/Fleet-Pulse.git && cd Fleet-Pulse
cp .env.example .env   # then paste your Mapbox token after MAPBOX_TOKEN=
make up                # build and start the whole stack, create the topic
```

The first `make up` pulls the images and compiles both binaries (a few minutes); later runs take about 25 s. Then open:

| What | URL |
| --- | --- |
| Live map | http://localhost:8080 |
| Grafana dashboards (no login) | http://localhost:3000, folder "Fleet Pulse": [SLO](http://localhost:3000/d/fleet-slo), [Pipeline](http://localhost:3000/d/fleet-pipeline), [Service health](http://localhost:3000/d/fleet-service-health) |
| Jaeger (traces) | http://localhost:16686, service `simulator` |
| Alertmanager | http://localhost:9093 |
| Prometheus | http://localhost:9090 |
| Redpanda Console | http://localhost:8081 |
| PostgreSQL | `localhost:5432`, database `fleet`, user and password `fleet` (local only), or `make psql` |
| Kafka API for host clients | `localhost:19092` |

Without a token everything else still runs, but the map page only shows a message asking for one.

**Things to try**
- `make sim VEHICLES=200` restarts the simulator with a different fleet size.
- On the Pipeline dashboard, click a dot on the "Freshness p50 / p99" panel: it opens that position's trace in Jaeger (simulator publish → server receive → Postgres write → WebSocket push).
- `make drill-postgres` pauses Postgres for 2 minutes and records what happened (see [Failure drills](#failure-drills)).
- `make logs` follows the server and simulator logs; `make down` stops everything and deletes its data. `make help` lists every target.

The server also serves `GET /vehicles` (current position of every vehicle), `/ws` (live updates, same-origin only), `/healthz`, `/readyz` and `/metrics` on port 8080. Each WebSocket message is a JSON array of vehicles in the same shape as `/vehicles`; a client loads `/vehicles` first, then merges updates by `id`, keeping the newer `event_time`.

## SLOs and alerts

| SLO | SLI | Target | Window |
| --- | --- | --- | --- |
| Freshness | Positions written and ready to push ≤ 2 s after the vehicle's event time ÷ all positions | 99% | 7 days |
| API availability | Successful `GET /vehicles` and WebSocket connections ÷ attempts (5xx and shutdown-closed sockets are bad; 4xx are the client's) | 99.5% | 7 days |

- **Burn-rate alerts** (multi-window, multi-burn-rate): page at 14.4× over 1 h and 5 m, ticket at 6× over 6 h and 30 m. Error ratios for every window are recording rules, and every rule is unit-tested with `promtool` (`make test-rules`).
- **`PipelineStalled`** (page): nothing written for about a minute while the simulator is up or records are waiting. Added after it became clear the SLO alerts can't see an outage while it lasts (see below).
- Alerts route through Alertmanager and show in Grafana. Each links to its runbook: [freshness](docs/runbooks/freshness.md), [availability](docs/runbooks/availability.md).
- **Error budget policy:** with more than 50% of a budget spent, reliability work comes before features.

## Observability

- **Metrics:** RED per route, a freshness histogram, consumer lag per partition (from committed offsets, so it keeps rising when the pipeline is stuck), produced/consumed/written rates, batch write latency and errors, WebSocket clients, Go runtime.
- **Traces:** one trace follows a sampled message (5%) from simulator → Redpanda → server → Postgres → WebSocket push, with context carried in Kafka record headers.
- **Logs:** structured JSON on stdout with `trace_id` on every line from a traced request.
- **Correlation:** freshness exemplars link to traces in Jaeger, and each trace's ID appears in the matching log lines.
- **Dashboards as code:** SLO overview, Pipeline and Service health, provisioned from `deploy/grafana/dashboards/`.

## Results

Measured on a laptop (Docker Desktop, 10 CPUs, 8 GB) with 1,000 vehicles reporting once a second.

| Measure | Result |
| --- | --- |
| Throughput | 1,000 positions/s end to end; lag flat at 26–261 records (about one 250 ms batch) |
| Delivery | 10-minute run: 592,252 sent = 592,252 stored, 0 dropped |
| Freshness (event → ready to push) | p50 0.16 s, p99 0.48–0.88 s at steady state |
| Event → browser latency | p50 155 ms, p99 289 ms (3 WebSocket clients) |
| `GET /vehicles` | 1,000 vehicles in about 4 ms (177 KB); API p99 under 5 ms |
| One traced message end to end | 276 ms, mostly the 250 ms batch wait |
| Graceful shutdown | 0.25 s, final batch flushed, browsers get close code 1001 |

### Failure drills

Run with `scripts/drill.sh` (`make drill-*`), which injects the fault, removes it, and records each detection signal and the recovery time as JSON in [`docs/drills/`](docs/drills/).

| Drill | First signal | Page | Recovered | Data | Write-up |
| --- | --- | --- | --- | --- | --- |
| Postgres paused 2 min | `/readyz` 503, ~2 s | `PipelineStalled`, 58 s | 222 s after resume | 0 rows lost (2,794,559 sent = stored) | [runbook](docs/runbooks/postgres-down.md) · [postmortem](docs/postmortems/postgres-down.md) |
| Redpanda stopped 2 min | `/readyz` 503, 6 s | `PipelineStalled`, 57 s | ~20 s after start, no restarts | 11,304 of 120,000 readings in the window were ever produced | [runbook](docs/runbooks/redpanda-down.md) · [postmortem](docs/postmortems/redpanda-down.md) |
| Server killed (SIGKILL), restarted after 10 s | `/readyz` gone, < 1 s | none: the stall (~48 s) was under the alert's ~60 s | writes resumed ~48 s after the kill | at-least-once replay | [runbook](docs/runbooks/consumer-down.md) · [postmortem](docs/postmortems/consumer-down.md) |
| 3 s delay per batch for 5 min | freshness page, 295 s | `FreshnessBurnRatePage`, 295 s | ~40 s after removal | all late, none lost | [runbook](docs/runbooks/latency.md) · [postmortem](docs/postmortems/latency.md) |

**What the drills found**
- **The SLO can't see an outage while it lasts.** Freshness is recorded when a position is written, so during a Postgres or broker outage there is nothing to count, and a 2-minute outage is too short to push the 1 h page window past 14.4%. That is why `PipelineStalled` exists; it caught both outages in under a minute.
- **A killed consumer costs 45 s even after a fast restart.** The new process was ready in 2 s, but the consumer group waited out the dead member's 45 s session timeout before handing over partitions, while `/readyz` already said 200.
- **A broker outage loses data at the source, silently.** The simulator's producer blocks when its buffer fills, so vehicles stop generating readings: no produce errors, no lag, just a gap.
- **A slow pipeline only pages through the SLO, and slowly.** A 3 s delay per batch capped throughput at ~333/s; only the burn-rate page caught it, after ~5 minutes.
- **Postgres slowed down as the history table grew.** About an hour into the run (~3M rows), batch writes went from ~100 ms to 1–4 s with occasional 5 s timeouts, at a steady 1,000/s and with no fault injected. The primary-key index (249 MB at 5.7M rows) had outgrown the default 128 MB `shared_buffers`. Three of the four drills ran on that slower baseline; the postmortems say where it matters.

## Future work

- **Capacity report:** a load ramp to find messages/s per server instance and the saturating resource, starting from the Postgres slowdown above.
- **Faster consumer failover:** lower the session timeout (about 10 s) and rerun the kill drill.
- **Earlier warning for a slow pipeline:** alert when the written rate stays well below the produced rate.
- **Make broker-outage data loss visible:** a missed-readings counter, or a bounded buffer in the simulator.
- **Graceful degradation under overload**, a **topic-flood drill**, and **horizontal scaling** to 2–3 server instances (the topic already has 6 partitions).
- A three-node Redpanda cluster with a real broker failover drill.

## Repo layout

```
cmd/          simulator and server binaries (wiring only)
internal/     config, kafka, store, pipeline, feed, ws, httpapi, wire, sim, telemetry, pb
proto/        Protobuf schema (generated Go code in internal/pb is committed)
web/          map page (embedded in the server binary)
deploy/       Docker Compose, Dockerfile and per-container config (Prometheus rules, Grafana, Alertmanager)
docs/         runbooks, postmortems, drill results
scripts/      drill harness
Makefile      make help
```

## License

MIT
