# Fleet Pulse

**Real-time telemetry, diagnostics and reliability engineering for autonomous vehicle fleets.**

Fleet Pulse is a fleet operations and diagnostics platform that replays historical NYC rideshare demand using simulated robotaxis, monitors vehicle behaviour in real time, and investigates how to distinguish vehicle faults from infrastructure failures. Its event-driven telemetry pipeline has been load-tested with 1,000 simulated vehicles reporting once per second.

![Fleet Pulse live robotaxi dashboard in Manhattan](docs/images/Dashboard.png)

## Problem Statement

As autonomous vehicle fleets scale, their operational reliability depends not only on the vehicles themselves but also on the infrastructure supporting them.

In December 2025, a widespread power outage in San Francisco prompted [Waymo to temporarily suspend operations in the area](https://waymo.com/blog/2025/12/autonomously-navigating-the-real-world/), highlighting the importance of fleet-wide situational awareness and incident response.

A stationary vehicle on an operations dashboard could indicate normal inactivity, a sensor malfunction, delayed telemetry or an infrastructure outage. Each requires a fundamentally different operational response.

**Fleet Pulse explores how real-time telemetry, automated diagnostics and distributed systems observability can distinguish vehicle-level faults from infrastructure failures at scale.**

## Key Features

### Real-Time Fleet Operations

Simulated robotaxis serve 1,000 sampled ride requests across 69 Manhattan zones from [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

- Live GPS, speed, ride state and battery updates through WebSockets.
- Vehicle search, filtering, inspection and stale telemetry indicators.
- Fleet utilization, occupied and empty driving distance, and battery consumption analytics.

![Fleet overview showing utilization, ride activity, distance and battery consumption](docs/images/Overview.png)

### Automated Vehicle Diagnostics

Analyze stored readings to distinguish vehicle-specific symptoms from fleet-wide infrastructure failures.

| Signal | Detection method |
| --- | --- |
| Frozen GPS | Coordinates unchanged for 10 seconds while speed exceeds 10 km/h |
| Excessive battery drain | Above 0.75 percentage points/km over at least 1 km of continuous driving |
| Missing telemetry | Gaps in expected readings or stale updates |
| Infrastructure outage | Fleet-wide ingestion stalls and failed readiness checks |

![Diagnostics interface with GPS and battery drain incident examples](docs/images/Diagnostic.png)

*Interface demonstration with synthetic example incidents; see measured [robotaxi diagnostics](#robotaxi-diagnostics) below.*

### Infrastructure Observability

- Prometheus and Grafana monitor throughput, freshness, consumer lag and database latency.
- OpenTelemetry traces sampled events (5%) across the pipeline; Jaeger and correlated JSON logs help locate bottlenecks.
- SLO-based burn-rate alerts and independent stall detection identify degradation and outages.

## System Architecture

**Tech Stack:** Go · Python · Redpanda (Kafka-compatible, franz-go) · PostgreSQL (pgx) · Protobuf · Mapbox GL JS · Prometheus · Alertmanager · Grafana · OpenTelemetry · Jaeger · Docker Compose

```mermaid
flowchart TB
    subgraph input["Simulation and workload"]
        tlc["NYC TLC trip records"] --> prep["Python demand preparation"]
        prep -->|"Ride requests CSV"| sim["Go vehicle simulator<br/>Dispatch · ride state · battery<br/>Optional fault injection"]
        london["London random-walk mode"] --> sim
    end

    sim -->|"Protobuf · vehicle ID key · 1 Hz"| rp[("Redpanda / Kafka<br/>positions · 6 partitions")]
    rp -->|"Consumer group"| pipe

    subgraph server["Go server"]
        pipe["Ingestion pipeline<br/>Batch · retry · deduplicate on write"]
        hub["WebSocket hub"]
        analytics["Fleet analytics and diagnostics<br/>SQL queries · Go detection rules"]
        api["HTTP API<br/>/vehicles · /fleet · /readyz"]
        pipe -->|"Broadcast after successful write"| hub
        analytics -->|"5-minute report"| api
    end

    pipe -->|"Persist batch"| pg[("PostgreSQL<br/>vehicles_latest<br/>positions_history")]
    pg -->|"Current state"| api
    pg -->|"Stored history"| analytics
    pg -->|"Run-scoped SQL export"| report["Python fleet report<br/>Full-run analytics and diagnostics"]
    sim -->|"Run summary"| report

    hub -->|"/ws · live updates"| dashboard["Fleet operations dashboard<br/>Mapbox GL JS<br/>Map · Overview · Diagnostics"]
    api -->|"JSON snapshots and reports"| dashboard

    subgraph obs["Observability"]
        prom["Prometheus<br/>SLIs · SLO recording rules"] --> am["Alertmanager<br/>Burn-rate and stall alerts"]
        otel["OpenTelemetry Collector"] --> jaeger["Jaeger<br/>Distributed traces"]
        prom --> graf["Grafana<br/>SLO · Pipeline · Service health"]
        jaeger --> graf
        am --> graf
    end

    sim -.->|"Simulator metrics"| prom
    pipe -.->|"Server metrics"| prom
    sim -.->|"Traces"| otel
    pipe -.->|"Traces"| otel
```

**Key engineering decisions:**

- Partitioned streaming decouples producers and consumers; batched PostgreSQL writes reduce overhead.
- Kafka offsets are committed after successful persistence. Idempotent history writes and timestamp-aware upserts handle replay safely.
- Saved readings are broadcast through non-blocking WebSockets, preventing slow clients from stalling ingestion.
- An HTTP snapshot initializes the map; a separate read path analyzes stored history independently of the fault-injection answer key.
- Seven-day SLO targets: 99% of readings ready to display within 2 seconds, and 99.5% API availability. Multi-window burn-rate alerts and an independent `PipelineStalled` alert cover latency and write interruptions.

## Experiments & Results

### Telemetry performance

Local benchmarks with 1,000 vehicles reporting once per second (Docker Desktop, 10 CPUs, 8 GB). Results span separate measured runs.

| Metric | Result |
| --- | --- |
| Sustained throughput | 1,000 positions/sec |
| Delivery completeness (10-minute run, 2026-10-26) | 592,252 sent and stored, zero dropped among sent readings |
| Freshness (event to ready-to-push) | p50 160 ms; p99 480–880 ms |
| Browser delivery latency | p50 155 ms; p99 289 ms (3 clients) |
| Vehicle snapshot API | ~4 ms for 1,000 vehicles |
| Graceful shutdown | 250 ms |

### Robotaxi diagnostics

Four controlled NYC runs (2026-12-21; seed 38; 100 cars for 300 seconds each). Vehicle movement, battery and faults are simulated; the analysis does not read the fault answer key.

| Scenario | Vehicles flagged | Longest write gap | Readings stored |
| --- | --- | --- | --- |
| Healthy | 0 | 1 s | 30,000/30,000 |
| Frozen GPS on 10 cars | 5/10 | 1 s | 30,000/30,000 |
| Double battery drain on 10 cars | 5/10 | 1 s | 30,000/30,000 |
| PostgreSQL paused 62 s | 0 | 66 s | 30,000/30,000 |

No false positives were observed. Missed faults had insufficient movement to satisfy the detection rules. A single seeded trial cannot establish a general detection rate.

### Infrastructure failure drills

| Injected failure | Observed result |
| --- | --- |
| PostgreSQL paused 2 min | Readiness failed in ~2 s; stall alert in 58 s; all sent readings saved after recovery. [Postmortem](docs/postmortems/postgres-down.md) |
| Redpanda stopped 2 min | Stall alert in 57 s; only 11,304 of 120,000 expected readings were generated. [Postmortem](docs/postmortems/redpanda-down.md) |
| Consumer killed and restarted | Writes resumed after ~48 s; uncommitted events could replay. [Postmortem](docs/postmortems/consumer-down.md) |
| Artificial 3 s batch delay | Freshness alert in 295 s; delayed readings recovered without loss. [Postmortem](docs/postmortems/latency.md) |

**Key findings:** Freshness alone cannot detect a total write outage, so an independent stall alert was added. Broker backpressure can stop telemetry at the source, and extended testing revealed database write slowdowns near three million rows (cause unconfirmed).

## Getting Started

**Prerequisites:** Docker Desktop or OrbStack, Make, and a public [Mapbox access token](https://account.mapbox.com/access-tokens/). Go 1.24+ is required for the local NYC replay and Go tests.

```bash
git clone https://github.com/collinsbwl/Fleet-Pulse.git
cd Fleet-Pulse
cp .env.example .env   # add your Mapbox public token
make up
```

| Service | URL |
| --- | --- |
| Fleet dashboard | http://localhost:8080 |
| Grafana | http://localhost:3000 |
| Jaeger | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Alertmanager | http://localhost:9093 |
| Redpanda Console | http://localhost:8081 |

Prepare the NYC demand dataset following the [reproduction instructions](docs/robotaxi-results.md#reproduce), then run:

```bash
make sim-robotaxi VEHICLES=100 TICKS=300
make sim-robotaxi VEHICLES=100 TICKS=300 FAULT=gps  # or FAULT=battery
make fleet-report RUN_ID=nyc-...                  # ID from simulator log
make check
```

Run `make help` for additional commands. **`make down` stops the stack and deletes data volumes.**

## Future Work

- Investigate sustained PostgreSQL write performance and find the pipeline's capacity limit.
- Improve broker-outage buffering, consumer recovery time and horizontal scaling.
- Expand the simulator with street routing, charging and comparative dispatch policies.
- Evaluate firmware regressions through repeated, controlled fleet experiments.

## License

MIT
