# <img src="./atlasuri-asset-library/assets/icons/adaptive/control-flow-dag.svg" width="26" height="26" alt="atlasuri architecture" /> atlasuri: System Architecture (v0.1.2)

**Last Updated:** December 27, 2026

---

## Overview

<img src="./atlasuri-asset-library/assets/icons/adaptive/atlasuri-mark.svg" width="18" height="18" alt="atlasuri" /> **atlasuri** is a Rust-native, AI-first distributed testing, chaos, and closed-loop adaptive load platform. It runs identically as a **zero-dependency single binary** (`SQLite` + embedded worker) or as a **horizontally scaled, zero-trust cluster** (`PostgreSQL` + multi-manager gRPC control plane + autoscaled worker pools).

### Core Subsystems at a Glance

| Component | Icon | Responsibility |
| :--- | :---: | :--- |
| **DSL Parser, Schema Guard & Compiler** | <img src="./atlasuri-asset-library/assets/icons/adaptive/execution-compiler.svg" width="20" height="20" alt="Execution Compiler" /> | Parses `eDSL` YAML (`src/dsl/`), validates keys/variables strictly, and compiles dependency-resolved `ExecutionPlan` graphs (`src/engine/compiler.rs`) |
| **Cluster Control Plane & Adaptive Engine** | <img src="./atlasuri-asset-library/assets/icons/adaptive/run-manager.svg" width="20" height="20" alt="Run Manager" /> | Coordinates gRPC workers (`proto/atlasuri_cluster.proto`), priority/pool shard dispatch, `shard_epoch` failover, closed-loop `AdaptiveController`, and KEDA/Webhook autoscaling (`src/cluster/`, `src/engine/adaptive_controller.rs`) |
| **Zero-Trust Worker Pool & VuWorker** | <img src="./atlasuri-asset-library/assets/icons/adaptive/run-manager.svg" width="20" height="20" alt="Worker Pool" /> | Runs isolated Tokio VU tasks (`watch<usize>` VU parking), `MockRuntime`, `SystemFailureCircuitBreaker`, streaming `HDRHistogram` + `FailureGroupAggregator`, and secret scrubbing |
| **Unified SQL Storage (`src/engine/storage/sql_store/`)** | <img src="./atlasuri-asset-library/assets/icons/adaptive/sled-storage.svg" width="20" height="20" alt="SQL Storage" /> | 12-file domain-modular `SqlStore` over `SQLite` (local WAL) or `PostgreSQL` (`FOR UPDATE SKIP LOCKED`) for runs, shards, leases, metrics, encrypted profiles, and gzip artifacts |
| **Memory-Mapped Feed Store (`FeedStore` / `MappedDataSource`)** | <img src="./atlasuri-asset-library/assets/icons/adaptive/execution-compiler.svg" width="20" height="20" alt="Feed Store" /> | Content-addressed (`<sha256>.data`) local/RWX/S3/Azure Blob storage, broadword Elias-Fano sidecars (`.ef.v1`), `FeistelSchedule` O(1) sampling, and gRPC `StreamDataSource` + `LeaseDataBatch` |
| **10 Protocol Executors** | <img src="./atlasuri-asset-library/assets/icons/adaptive/protocol-http.svg" width="20" height="20" alt="Protocol Executors" /> | HTTP/HTTPS, gRPC (unary/server-streaming), Kafka/Event Hubs (publish + `observe`), PostgreSQL, Cassandra, LDAP/LDAPS, SolrCloud, Azure Cosmos DB NoSQL, Arrow Flight/FlightSQL, and Rhai |
| **Admin UI, REST API, CLI & MCP** | <img src="./atlasuri-asset-library/assets/icons/adaptive/admin-api.svg" width="20" height="20" alt="Admin API" /> | Serves React/Vite dashboard (`:8080`), Simulator (`:8081`), gRPC Cluster Service (`:50051`), MCP (`:8090` Streamable HTTP/SSE/stdio), Prometheus `/metrics`, and `atlasuri` / `atl` / `atlasuri-client` CLIs |

---

## System Context Diagram

```mermaid
flowchart TB
    subgraph Clients["External Consumers & Control"]
        AI["AI Agents (MCP HTTP / SSE / stdio)"]
        Human["Developers & QA (Admin UI / CLI / REST)"]
        Obs["Observability (Prometheus / Grafana / OTLP)"]
        Scaler["Autoscalers (KEDA ScaledObject / Webhook Provisioner)"]
    end

    subgraph ControlPlane["atlasuri Manager Control Plane"]
        API["Admin REST API (:8080) & MCP Server (:8090)"]
        DSL["DSL Parser, Schema Validator & Compiler"]
        Coord["ClusterCoordinator (Leases, Priority/Pool Dispatcher, Reaper, Autoscaler)"]
        GRPC["ManagerGrpcService (:50051) & Adaptive Ticker"]
        Compare["Comparison Engine & Optional AI Narrative"]
    end

    subgraph DataPlane["Unified Storage & Feeds"]
        SQL["SqlStore (SQLite WAL or PostgreSQL)"]
        Feeds["FeedBlobStore (Local / RWX / S3 / Azure Blob + Elias-Fano .ef.v1)"]
    end

    subgraph Workers["Zero-Trust Worker Pool (atlasuri worker --tags pool=...)"]
        Agent["WorkerAgent (gRPC Heartbeats, Dead-Man Switch, SIGTERM Drain)"]
        VUs["VuWorker Pool (watch VU Parking, MockRuntime, CircuitBreaker, HDRHistogram)"]
        Proto["10 Protocol Executors (HTTP, gRPC, Kafka, PG, Cassandra, LDAP, Solr, Cosmos, Flight, Rhai)"]
    end

    SUT["Systems Under Test (APIs, Brokers, Databases, Directories, OLAP)"]

    AI --> API
    Human --> API
    Obs -. "Scrape /metrics" .-> API
    Coord -. "Signed HMAC Webhook" .-> Scaler
    Scaler -. "Spawn / Drain Workers" .-> Agent

    API --> DSL --> Coord
    API --> Compare --> SQL
    Coord <--> SQL
    GRPC <--> SQL
    GRPC <--> Feeds

    Agent <-->|"gRPC :50051 (Bearer Token)"| GRPC
    Agent --> VUs --> Proto --> SUT
```

---

## End-to-End Distributed Execution Flow

```mermaid
sequenceDiagram
    autonumber
    participant Caller as User / AI Agent
    participant Mgr as Manager (REST/MCP + Coordinator)
    participant DB as SqlStore (SQLite / Postgres)
    participant W as WorkerAgent (Zero-Trust)
    participant SUT as System Under Test

    Caller->>Mgr: Submit YAML plan (POST /api/v1/tests/run or MCP run_test)
    Mgr->>Mgr: Validate schema, resolve globals/profiles, compile ExecutionPlan
    Mgr->>DB: Enqueue run (Queued) with priority lane & worker_pool
    Mgr->>DB: Plan resource-aware shards (shard_epoch = 1) -> Pending
    W->>Mgr: gRPC ClaimShard (worker_id, available_vus, tags)
    Mgr->>DB: Atomic claim (FOR UPDATE SKIP LOCKED / soft affinity)
    Mgr-->>W: ExecutionPlan bundle + Feed SHA-256 metadata
    opt Missing data feed locally
        W->>Mgr: StreamDataSource (.data + .ef.v1 sidecar) & LeaseDataBatch
    end
    loop Until duration / iterations / adaptive breakpoint
        W->>SUT: Execute protocol steps across VUs
        W->>Mgr: HeartbeatAndReport (shard_epoch, bucket_duration_ms, HDRHistogram, CPU%)
        Mgr->>Mgr: Decoupled Adaptive Ticker evaluates windowed SLO & CPU cap
        Mgr-->>W: ShardCommand (target_active_vus, cancel, or drain)
    end
    W->>Mgr: CompleteShard (winning shard_epoch, final histogram, failure_groups)
    Mgr->>DB: Aggregate winning-epoch metrics, evaluate business_rules -> Completed/Failed
    Caller->>Mgr: Fetch RunSummary, adaptive_load timeline, rebalance events, or compare_results
```

---

## Closed-Loop Adaptive Load, Failover & Elastic Autoscaling

atlasuri combines **smooth adaptive VU control**, **epoch-fenced shard failover**, and **zero-cloud-SDK worker autoscaling** in one closed loop:

```mermaid
%%{init: {'themeVariables': {'fontSize': '18px'}}}%%
flowchart TB
    subgraph Execution["1. Active Cluster Execution"]
        direction LR
        W["Workers (pool=functional | load)"]
        HB["HeartbeatAndReport (bucket_duration_ms + HDRHistogram + CPU%)"]
        W --> HB
    end

    subgraph Adaptive["2. Decoupled Manager Control Loop"]
        direction LR
        Ticker["Per-Run Adaptive Ticker (evaluation_interval)"]
        Ctrl["AdaptiveController (AIMD + Binary Narrowing + CPU Cap)"]
        Hold["Worker Rebalance Hold (1-window settle)"]
        Ticker --> Ctrl
        Hold --> Ctrl
    end

    subgraph Resilience["3. Dynamic Rebalance & Epoch Fencing"]
        direction LR
        Reaper["Reaper / SIGTERM Drain"]
        Epoch["Increment shard_epoch & Requeue"]
        Elastic["Attach Elastic Shards (is_elastic=true)"]
        Reaper --> Epoch
    end

    subgraph Autoscaling["4. Elastic Worker Autoscaling"]
        direction LR
        Demand["reconcile_autoscaler_once (active + queued + run_shards overlay + headroom)"]
        Prom["Prometheus /metrics (desired_workers)"]
        KEDA["KEDA ScaledObject (AKS / EKS / GKE)"]
        Hook["Signed HMAC-SHA256 Scale Webhook (idle_worker_ids first)"]
        Prov["atlasuri provisioner local|podman or Cloud Controller"]
        Demand --> Prom --> KEDA
        Demand --> Hook --> Prov
    end

    HB --> Ticker
    Ctrl -->|"target_active_vus (watch parking)"| W
    W -. "Crash or SIGTERM" .-> Reaper
    W -. "New Online Worker" .-> Elastic
    Epoch --> Hold
    Elastic --> Hold
    Ctrl -. "Near VU / CPU Ceiling" .-> Demand
    KEDA -. "Scale Replicas" .-> W
    Prov -. "Spawn / Drain Workers" .-> W
```

### Key Control-Plane Invariants
- **Smooth RPS Aggregation:** Workers track per-shard `last_bucket_drain_at` (`bucket_duration_ms`) and sub-sample heartbeats when `evaluation_interval <= 5s`; the Manager evaluates on an independent ticker (`spawn_adaptive_ticker`) and deduplicates by `(shard_id, bucket_start_ms)`.
- **Infra-Only Failover & Stale-Epoch Fencing:** Only worker lease expiry or graceful `SIGTERM` drain triggers shard requeue (`max_shard_reassignments`, `safe_replay` vs `fail_fast`). Every reassignment increments `run_shards.shard_epoch`; zombie worker reports with stale epochs are rejected (`should_cancel: true`, `atlasuri_stale_epoch_rejections_total`), and finalization merges only each shard's winning `shard_epoch`.
- **Priority Lanes & Pool Affinity:** Queued runs sort by `(priority DESC, fifo_idx ASC)` (single-iteration functional runs default to `high`; load runs default to `normal`). Blocked `(priority, worker_pool)` lanes are tracked independently so a queued load run never starves functional tests or other worker pools.
- **Authoritative `run_shards` Overlay:** `reconcile_autoscaler_once` overlays active `run_shards` counts/VUs onto worker heartbeat snapshots so freshly dispatched shards are never miscounted as idle prior to the next heartbeat.
- **Zero Cloud SDK Bloat in Manager:** `atlasuri-manager` exports Prometheus demand gauges (`atlasuri_cluster_desired_workers{pool=...}`, `atlasuri_cluster_adaptive_headroom_vus`, `atlasuri_cluster_vu_demand_ratio`) and optional constant-time HMAC-SHA256 webhooks (`X-Atlasuri-Signature: sha256=<hex>`) with `idle_worker_ids` scale-down hints and `RunLimiter.max_active_vus` clamping.

---

## Core Components

### 1. DSL Parser, Schema Guard & Compiler (`src/dsl/`, `src/engine/compiler.rs`)
- **Strict YAML Parsing:** `serde_yaml` with YAML merge-key (`<<: *anchor`) expansion, recursive unknown-key detection with Levenshtein typo suggestions (`src/dsl/schema_check.rs`), and typed global variable resolution (`src/dsl/globals.rs`).
- **Execution Compilation:** Validates `config.adaptive` (mutually exclusive with `config.ramp_up`), `config.resilience` (`failover_enabled`, `max_shard_reassignments`, `functional_retry_policy`, `worker_pool`, `priority`), `config.iterations` (`N` or `until_eof`), `config.circuit_breaker`, protocol defaults, and `validation.business_rules` into a flat, dependency-ordered `ExecutionPlan`.
- **Load-Test Observe Guard:** Records structured compile warnings whenever an async `observe` step is skipped in a load test; warnings are returned by CLI, REST validation, and Admin UI.

### 2. Cluster Control Plane (`src/cluster/`)
- **Manager Services:** `ClusterCoordinator` (`src/cluster/coordinator.rs`) drives leader-leased background loops (`scheduler`, `reaper`, `dispatcher`, `autoscaler`, `retention`) persisted in `cluster_leases`.
- **gRPC Transport:** `ManagerGrpcService` (`src/cluster/manager_grpc.rs`) implements `proto/atlasuri_cluster.proto` over `tonic` (`:50051`) with optional shared bearer token (`ATLASURI_WORKER_TOKEN`), worker registration with capability tags (`--tags KEY=VALUE`), shard claiming, heartbeat ingestion, data-feed streaming, and live state merging.
- **Built-In Provisioner:** `atlasuri provisioner local|podman` (`src/cluster/provisioner.rs`) verifies `X-Atlasuri-Signature`, deduplicates `event_id`, clamps `[min_workers, max_workers]`, scales down idle managed workers first, and cleans up spawned workers on shutdown.

### 3. Zero-Trust Worker Pool (`src/cluster/worker_agent.rs`, `src/engine/worker.rs`)
- **Zero-Trust Security Boundary:** Remote workers mount **only** `ATLASURI_WORKER_TOKEN` and never hold `DATABASE_URL` or `ATLASURI_MASTER_KEY`.
- **Execution Engine:** Runs isolated Tokio `VuWorker` tasks supporting sequential steps, `parallel` branches, `do` blocks, `loop` (`count` / `over` / `continue_on_failure`), `on_success` / `on_failure` branching, `within` temporal polling, `async` / `wait_for`, `delay`, `think_time`, and graceful `watch<usize>` VU parking.
- **Resilience & Redaction:** Enforces `SystemFailureCircuitBreaker` (separating infrastructure outages from business errors), dead-man switch cancellation if all Managers become unreachable (`> 30s`), graceful `SIGTERM` drain, and centralized `SecretString` zeroization + `sanitize_trace_and_status` scrubbing (`src/profiles/secret_value.rs`).

### 4. Protocol Engines (`src/engine/`, `src/protocols/`)
All executors implement `ProtocolExecutor` and return typed `ConnectorResult<ProtocolResponse>` (`src/engine/error.rs`), classifying failures into `transport`, `timeout`, `rate_limited`, `auth`, `tls`, `config`, `protocol`, `business`, or `cancelled`:

| Protocol | Driver / Crate | Key Capabilities |
| :--- | :--- | :--- |
| **HTTP / HTTPS** | `reqwest` | REST/JSON/form/raw, TLS/mTLS profiles, OAuth2 client credentials, shared or `isolated_client` pools |
| **gRPC** | `tonic` + `prost-reflect` + `protox` | Unary & server-streaming, Server Reflection v1/v1alpha, `preserve_proto_field_names`, `grpc-status-details-bin`, TLS/mTLS |
| **Kafka / Event Hubs** | `rdkafka` | Produce & `mode: observe` (`within`, `since:`, `expect:`), PLAIN/SCRAM/SSL/mTLS/OAUTHBEARER/Azure Entra Workload Identity |
| **PostgreSQL** | `sqlx` | Parameterized reads & writes/mutations, row extraction, connection pooling, finite data source |
| **Cassandra** | `scylla` (vendored 0.14 TLS SNI patch) | CQL reads & writes, keyspace support, OpenSSL TLS profiles |
| **LDAP / LDAPS** | `simple-ldap` + `deadpool` | Bind/search/add/modify/delete, LDAPS & STARTTLS custom CA, finite data source |
| **Apache Solr / SolrCloud** | `reqwest` | Query, update, delete, collection routing, finite data source |
| **Azure Cosmos DB NoSQL** | `reqwest` + HMAC-SHA256 | Document CRUD/query, signed partition-aware requests, finite data source |
| **Arrow Flight / FlightSQL** | `arrow-flight` + `tonic` | OLAP query/read/write, streaming RecordBatches, finite data source |
| **Rhai Scripting** | `rhai` | Sandboxed pure-Rust AST execution with operation/call-depth caps and bidirectional `VuContext` access |

*(Planned future protocols: gRPC client/bidirectional streaming, JMS/AMQP, plugin ABI.)*

### 5. Unified Relational Storage (`src/engine/storage/sql_store/`)
`SqlStore` is organized as a 12-file domain directory module sharing identical SQLite (`WAL`, `<data_dir>/atlasuri.db`) and PostgreSQL (`DATABASE_URL`, `FOR UPDATE SKIP LOCKED`) parity:

| Submodule | Responsibility |
| :--- | :--- |
| `mod.rs` | Public DTOs, `SqlBackend`, `SqlStoreInner`, `SqlStore`, pool initialization & health |
| `schema.rs` | Idempotent SQLite & PostgreSQL DDL and additive migrations |
| `helpers.rs` | Tokio SQL runtime bridge (`run_sync`/`run_async`), timestamp/filter/plan/trace parsers, gzip |
| `kv.rs` | Raw KV (`put_raw`, `get_raw`, `delete_raw`, `scan_prefix_raw`) and `ensure_run_stub` |
| `runs.rs` | Run CRUD, VU context, summaries/YAML, pagination/filters, deletion, retention pruning |
| `cluster.rs` | Leader `cluster_leases`, Managers, Workers, offline/release helpers |
| `shards.rs` | `run_shards` creation, claiming, renewal, `shard_epoch` fencing, failover requeue, reaping |
| `telemetry.rs` | `run_metric_buckets`, `step_traces`, gzip `run_artifacts`, `run_live_snapshots`, `MetricsStore`/`ArtifactStore` |
| `data_feeds.rs` | `data_sources` CRUD/ref-counting, `data_feed_leases` (`claim_data_feed_batch`) |
| `settings.rs` | `server_settings` (concurrency limits, storage pool, Arrow Flight limits, encrypted AI provider) |
| `traits.rs` | `ControlPlaneStore` async trait implementation |
| `tests.rs` | SQLite & PostgreSQL parity test suite |

**Memory-Mapped Data Feeds, Elias-Fano Sidecars & O(1) HA Failover (`FeedStore` + `MappedDataSource`):**
- Datasets uploaded via `POST /api/v1/data-sources` or MCP `upload_data_source` (up to `ATLASURI_MAX_FEED_BYTES`, default `2 GiB`) are stored content-addressed at `<sha256>.data` (`0444` atomic rename) with an immutable checksummed broadword **Elias-Fano** byte-offset sidecar `<sha256>.ef.v1`, replicated to `file://`, `s3://`, or `az://`/`abfs://` (`ATLASURI_FEED_STORE_URL`).
- `MappedDataSource` (`src/engine/elias_fano.rs`) + `FeistelSchedule` (`src/engine/feistel.rs`) serve multi-million-row CSV (headered or headerless), JSON, and NDJSON feeds via `Arc<Mmap>` in `O(1)` heap memory and expected `O(1)` time for `sample_size`, `shuffle`, `max_uses`, and `random` modes.
- Workers check `ATLASURI_SHARED_FEEDS_DIR` then local `/tmp/atlasuri-feeds`, streaming missing blobs/sidecars over gRPC `StreamDataSource` (`64 KiB` chunks + SHA-256 verification) and claiming batches via `LeaseDataBatch`. On Primary Manager failure, any Secondary Manager reconstructs the schedule from `rng_seed` and `data_feed_leases.next_cursor` with zero duplicate dispatches.

**Streaming Collector & Bounded Persistence:**
- Workers aggregate latency into streaming `HDRHistogram`, bounded `BoundedTraceBuffer`, and bounded `FailureGroupAggregator` (`src/metrics/failure_summary.rs`, capped at `MAX_FAILURE_GROUPS = 200`).
- Persisted `StepResult` rows honor `trace_mode` (`full` default for small functional runs, `failures_only` default for load/duration runs, or `off`) and enforce `ATLASURI_MAX_STORED_TRACES_PER_RUN` (`10,000` default) while preserving exact percentiles, custom metrics, and `failure_groups`.

---

## Simulation, Mocking & Test Run Lifecycle

atlasuri intercepts mocked steps in-process at the executor layer without binding local mock ports. Every test run creates an isolated `MockRuntime` and per-VU `VuContext` pool that are destroyed cleanly on run completion or cancellation:

```mermaid
flowchart TB
    subgraph RunInstance["TestRun Instance (Created on Run Start, Destroyed on Complete/Cancel)"]
        Plan["Compiled ExecutionPlan (DAG + Config + Business Rules)"]
        subgraph Runtime["Per-Run Execution State"]
            Mock["MockRuntime (Per-VU Call Counters, Response Sequences, Seeded Chaos RNG)"]
            CB["SystemFailureCircuitBreaker (Moving Window Outage Guard)"]
            Collector["StepTelemetryCollector (HDRHistogram + FailureGroupAggregator)"]
        end
        subgraph VUPool["Isolated Virtual User Pool (Gated by watch channel target_active_vus)"]
            VU0["VU 0: VuContext (vars, extracts, loop state)"]
            VU1["VU 1: VuContext (vars, extracts, loop state)"]
            VUN["VU N: VuContext (vars, extracts, loop state)"]
        end
        Plan --> VUPool
        VUPool -->|"mock_strategy allows mock"| Mock
        VUPool -->|"real wire call"| Real["Real Protocol Executor"]
        Mock --> Collector
        Real --> CB --> Collector
    end
```

---

## Deployment Architecture

### Single-Node vs Distributed Cluster

```mermaid
flowchart TB
    subgraph Single["Single-Node Mode (atlasuri server)"]
        SMgr["Manager (API/UI :8080, Sim :8081, MCP :8090, gRPC :50051)"]
        SEmb["Embedded WorkerAgent"]
        SSQL["SqlStore (SQLite WAL default or PostgreSQL)"]
        SEmb <-->|"Local gRPC"| SMgr
        SMgr <--> SSQL
    end

    subgraph Distributed["Distributed HA Mode (Kubernetes / ACA / Podman)"]
        Ingress["API/UI (:8080) · Prometheus (/metrics) · MCP (:8090)"]
        M1["Manager 1 (--manager-only, Leader Lease)"]
        M2["Manager 2 (--manager-only, Standby / API)"]
        PG[("PostgreSQL (Shared ACID State)")]
        Blob[("FeedBlobStore (RWX / S3 / Azure Blob)")]
        KEDA2["KEDA / Scale Webhook Provisioner"]

        subgraph WPool["Zero-Trust Workers (Mount ATLASURI_WORKER_TOKEN only)"]
            W1["Worker 1 (--tags pool=functional)"]
            W2["Worker 2 (--tags pool=load)"]
            WN["Worker N (--tags pool=load, Autoscaled)"]
        end

        Ingress --> M1
        Ingress --> M2
        M1 <--> PG
        M2 <--> PG
        M1 <--> Blob
        M2 <--> Blob
        M1 -. "Metrics / Signed Webhook" .-> KEDA2
        KEDA2 -. "Scale Replicas" .-> WPool
        W1 <-->|"gRPC :50051"| M1
        W2 <-->|"gRPC :50051"| M1
        WN <-->|"gRPC :50051"| M2
    end
```

- **KEDA Autoscaling:** Reference `ScaledObject` manifest ships at [`deploy/keda/worker-scaledobject.yaml`](./deploy/keda/worker-scaledobject.yaml) triggering on `atlasuri_cluster_desired_workers{pool="all"}` (with optional dedicated `pool="functional"` scaler).
- **Multi-Arch Containers & Homebrew:** Published via GitHub Actions for `linux/amd64` and `linux/arm64` (`Dockerfile`, `.github/workflows/release-docker.yml`, `.github/workflows/release.yml`) and macOS Homebrew (`Formula/atlasuri.rb`).
- **Admin UI Cluster View:** Displays Manager cards (`Leader` badge, capacity KPIs) and Worker availability pills (`Available`, `Busy`, `Saturated`, `Offline`), sorted by liveness (`Online` leader first, then `Stale`, then `Offline`) and most recent heartbeat.

---

## AI Agent Integration Architecture (MCP + REST)

```mermaid
sequenceDiagram
    autonumber
    participant Agent as AI Coding Agent
    participant MCP as atlasuri mcp (HTTP :8090 / SSE / stdio)
    participant Server as atlasuri Manager
    participant Target as System Under Test

    Agent->>MCP: get_dsl_specification (reads authoritative DSL_SPECIFICATION.md)
    Agent->>MCP: validate_dsl (static schema + optional live ProtocolProbe)
    opt Test dataset required
        Agent->>MCP: upload_data_source (streaming CSV / JSON / NDJSON)
    end
    Agent->>MCP: run_test (submits YAML plan)
    MCP->>Server: Dispatch across local or distributed workers
    Server->>Target: Execute multi-protocol scenario
    Agent->>MCP: get_run_results (RunSummary, adaptive_load, rebalance, failure_groups)
    Agent->>MCP: compare_results (baseline vs candidate deltas + deterministic/AI inferences)
    Agent->>Agent: Inspect diffs, patch SUT or test plan, and re-run until SLA passes
```

---

## Security Architecture

- **API & MCP Authentication (`src/admin/auth.rs`):** Optional static Bearer tokens (`--auth-token` / `ATLASURI_AUTH_TOKEN`, comma-separated rotation with constant-time `subtle::ConstantTimeEq`) and OIDC RS256/ES256 JWT validation (`--oidc-issuer`, `--oidc-audience`, auto-refreshing JWKS on unknown `kid`). `/health`, `/metrics`, and static UI assets remain open; `/api/*` and `/debug/*` enforce auth when configured.
- **Worker Authentication & Zero-Trust:** Workers authenticate gRPC RPCs via `ATLASURI_WORKER_TOKEN` and never access `DATABASE_URL` or `ATLASURI_MASTER_KEY`.
- **Signed Scale Webhooks (`src/cluster/autoscaler.rs`, `src/cluster/provisioner.rs`):** Outbound scale notifications include `X-Atlasuri-Event-Id`, `X-Atlasuri-Timestamp`, and `X-Atlasuri-Signature: sha256=<hmac_hex>` (RFC-2104 HMAC-SHA256 verified in constant time; unsigned/invalid payloads return `401 Unauthorized`).
- **Encryption at Rest & Redaction:** Profiles, secret variables, and AI provider keys are encrypted via `Aes256GcmCipher` (`enc:v1:...`); runtime `SecretString` zeroizes on drop and `sanitize_trace_and_status` scrubs secrets before persisting logs, traces, errors, or replay YAML.

---

## Operational Subsystems & Production Details

### Live In-Run Telemetry & Test Run Progress
- **Configurable Snapshot Interval:** `ATLASURI_LIVE_STATS_INTERVAL` / `--live-stats-interval` (`1m` default, `5m`, or `10m`); invalid values fail loudly at `atlasuri server` startup. Operators can override the refresh interval per view in the Admin UI Run Inspector (`1 min`, `5 min`, `10 min`).
- **Live Snapshot & Push Streaming:** `LiveRunRegistry` (`src/metrics/live.rs`) samples streaming `StepTelemetryCollector` HDRHistograms, `sysinfo` `ResourceSampler` handles, `VuStats`, and `DataSourceRegistry` / `data_feed_leases` usage at each interval tick, persists active-run snapshots in `run_live_snapshots` + conditional `runs.summary_json`, and pushes updates via SSE (`GET /api/v1/tests/runs/{run_id}/stream`) and polling (`GET /api/v1/tests/runs/{run_id}/summary?live=true&interval=...`). Live snapshots cascade automatically with parent runs under global retention settings (`--retention-ttl`, `--retention-max-runs`, `--retention-sweep-interval`) via `ON DELETE CASCADE`.
- **Cluster Merging & RunProgress ETA:** In distributed runs, Workers report `ShardLiveStateProto` deltas on heartbeat (`src/cluster/manager_grpc.rs` -> `shard_live:*` run artifacts), and `build_live_summary_from_store` merges shard buckets, resources, VU states (`pending`, `active`, `completed`, `failed`, `stopped`, `cancelled`), and data-feed row consumption cluster-wide. `compute_run_progress` calculates `phase` (`ramp_up`, `steady_state`, `draining`), `overall_percent`, and `eta_ms` as the earlier of duration end and finite data-feed exhaustion (`sample_size * max_uses`).
- **Prometheus, Grafana & Graceful Degradation:** Bounded active-run gauges `atlasuri_run_progress_ratio{namespace,env}` and `atlasuri_data_feed_rows_remaining{namespace,source}` (zero `run_id` labels) drive panels in the [Grafana dashboard](./deploy/grafana/atlasuri-dashboard.json). In the Admin UI, `RunInspector` shows `LIVE`/`STALE` badges, snapshot age, and `#run-progress-card`, automatically falls back to polling if SSE disconnects, and refreshes `/summary`, `/results`, and `/shards` cleanly on terminal state transitions without page reload. Live snapshot errors never stop or throttle test execution.

### In-Process Profiling (`tokio-console`, `hotpath-rs`, Manager & Worker `pprof`)
- **Opt-In `tokio-console` & `hotpath-rs`:** `tokio-console` activates via `--features tokio-console` (`RUSTFLAGS="--cfg tokio_unstable"`). `hotpath-rs` (`--features hotpath,hotpath-alloc,hotpath-prometheus`) instruments key paths, allocations, and SQLx queries.
- **Manager & Worker `pprof` Endpoints (`src/admin/pprof.rs`):**
  - `GET /debug/pprof/profile?seconds=30&frequency=99&format=proto|flamegraph` captures on-demand Unix CPU profiles (gzipped protobuf `profile.pb.gz` or SVG flamegraph).
  - `GET /debug/pprof/heap?format=proto|stats` returns `501 Not Implemented` with build/runtime instructions in default builds, or jemalloc heap pprof dumps when compiled with `--features profiling-heap` and `_RJEM_MALLOC_CONF=prof:true`; `?format=stats` returns JSON process RSS/virtual memory stats in all builds.
- **Zero-Trust Worker Debug Server (`src/cluster/worker_debug.rs`):** `atlasuri worker --debug-port <PORT>` (default `--debug-host 127.0.0.1`) runs an isolated Actix listener serving `/health`, bounded `/metrics` (`atlasuri_worker_*` gauges/counters without `run_id`), and `/debug/pprof/*` without touching `DATABASE_URL` or `ATLASURI_MASTER_KEY`.
- **Security Considerations:** Manager `/debug/*` enforces `ServerAuthConfig` Bearer/OIDC auth when enabled. Worker binds loopback (`127.0.0.1`) by default, keeps `/health` and `/metrics` open for cluster probes/Prometheus, requires `Authorization: Bearer <ATLASURI_WORKER_TOKEN>` on `/debug/pprof/*` when configured, bounds CPU capture parameters (`seconds` in `1..=300`, `frequency` in `1..=1000`), and enforces a single-flight `Semaphore(1)` lock returning `409 Conflict` on concurrent CPU captures.

### Runtime-Editable Server Concurrency Limits
- **Atomic Admission Control (`src/admin/server.rs`):** `RunLimiter` stores `max_concurrent_runs` (`AtomicUsize`, `1..=10_000`, default `10`) and `max_active_vus` (`AtomicU32`, `1..=100_000`, default `500`) using `Acquire`/`Release` ordering under `guard` so live updates take effect immediately on `try_acquire` without killing or interrupting active test runs.
- **Persistence & Multi-Manager Sync (`src/engine/storage/sql_store/settings.rs`):** Runtime updates are persisted fail-closed in `server_settings` (`key = "concurrency_limits"`) for both SQLite and PostgreSQL before mutating in-memory atomics (`503 Service Unavailable` on DB write error). Managers load persisted limits on startup (with explicit CLI `--max-concurrent-runs`/`--max-active-vus` or `ATLASURI_MAX_CONCURRENT_RUNS`/`ATLASURI_MAX_ACTIVE_VUS` taking startup precedence) and sync newer writes every `5s` and on `GET`.
- **REST, Prometheus, MCP & Admin UI:** Authenticated endpoints `GET /api/v1/admin/settings/concurrency` and `PUT /api/v1/admin/settings/concurrency`, MCP tools `get_concurrency_limits` and `update_concurrency_limits`, immediate Prometheus gauge reflection (`atlasuri_max_concurrent_runs`, `atlasuri_max_active_vus`), and the Dashboard **Server Concurrency Limits** card (`ui/src/pages/DashboardPage.tsx`) surface current vs configured caps and an `Over Limit` indicator when active usage exceeds lowered caps.

### Standardized Run, Test Case & Suite Comparison + AI Provider Config
- **Comparison Engine (`src/metrics/compare.rs`):** Produces `RunComparisonReport` comparing any two `run`, `test_case` (`id[@version]` or explicit `left_version`/`right_version` plus optional `left_run_id`/`right_run_id` overrides with mismatch `400` and zero-run `404`), or `suite` (`suite_run_id`) targets across throughput, HDRHistogram latency percentiles (`min`/`avg`/`p50`/`p95`/`p99`/`max`), error rate, `unrecovered_failures`, `adaptive_load`, `custom_metrics` (with `by_dimension` breakdowns), `validation.business_rules`, VU latency/state summaries, host `resources`, redacted `config_diffs`, and per-member `suite_members` diffs (`added`, `removed`, `regressed`, `improved`, `unchanged`).
- **Deterministic Inferences & Optional AI Narrative (`src/metrics/ai_provider.rs`):** Evaluates zero-dependency deterministic bottleneck diagnostics (backend saturation, client CPU/RSS pressure, error/timeout/5xx spikes, p95/p99 tail regressions, business rule flips, throughput improvement, config drift, and suite member regressions) and optionally generates an LLM narrative supporting both **Local Small LLM** (Ollama / llama.cpp / LM Studio, default `http://127.0.0.1:11434/v1/chat/completions`, model `llama3.2:3b`, optional API key) and **External LLM** (OpenAI-compatible endpoint).
- **Security & Graceful Degradation:** Stores runtime AI provider configuration in `server_settings` (`key = "ai_provider"`) with API keys encrypted at rest via `Aes256GcmCipher` (`enc:v1:...`) and masked as `"[REDACTED]"` on reads; builds LLM prompts solely from redacted aggregate comparison deltas and rule diagnostics (never raw secrets or step payloads); falls back cleanly to deterministic inferences when the LLM is disabled, offline, or times out (`ai_summary.status = "fallback"`).
- **REST, MCP & Admin UI:** Exposes authenticated `POST /api/v1/tests/compare`, `GET /api/v1/tests/compare` (`?kind=...&a=...&b=...&format=markdown`), `GET`/`PUT /api/v1/admin/settings/ai-provider`, `POST /api/v1/admin/settings/ai-provider/test`, MCP tool `compare_results`, and the Admin UI **Compare** tab (`ui/src/pages/ComparePage.tsx`) with one-click launchers from Runs, Test Cases, and Suite Runs plus JSON and Markdown export.

### Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI
- **Single-Line Header & Pass/Fail Banner (`ui/src/components/RunInspector.tsx`):** Failed runs keep the sticky header strictly single-line (`truncate`), render a Pass vs Fail breakdown (`VUs: X completed / Y failed`, `Steps: A passed / B failed (C% success)` + proportional bar), display clickable sample VU chips that jump to the VU timeline, expand `<= 3` error groups by default (collapsing `> 3`), and gracefully deduplicate legacy `; `-joined `RunState::Failed` strings when `failure_groups` is absent.

### Cassandra TLS
Cassandra connections use the Scylla driver's OpenSSL transport when a TLS profile is present. The pool key includes the nodes, keyspace, credentials, and resolved TLS material. The driver uses one certificate name for all nodes in a session. Set `tls_profile.domain_name` for multiple nodes. The vendored Scylla 0.14 driver sends the certificate name as server name indication via the local session-builder patch.

### Event Hubs Workload Identity and LDAP TLS
Event Hubs workload identity uses the Azure SDK and the projected service account token. Atlasuri acquires a token before connecting to Kafka, caches tokens, and reports token acquisition failures.

LDAP resolves a TLS profile before creating a connection and adds custom CA certificates to its local trust store for LDAPS and STARTTLS. Search, ping, and filter lookups reuse the service account pool; user authentication opens an isolated connection with the same TLS settings.

### Live Connection Probes
CLI validation, REST validation, and MCP `validate_dsl` share `compile_for_validation` and `engine::probe::validate_plan`. Static validation returns before any connector check unless probes are enabled. `ProtocolProbe` checks real targets in nested steps and PostgreSQL feeds with up to four concurrent checks, per-check deadlines, and a temporary `PoolManager` (creating no run, starting no VUs, and storing no traces). `ProbeReport` classifies errors without leaking raw driver errors or server response bodies (see [DSL_SPECIFICATION.md §3.10](./DSL_SPECIFICATION.md#310-live-connection-probes)).

### Connector Identity and Shutdown
`src/engine/connector_common.rs` defines `PoolKey`, `TlsFingerprint`, and the shared rustls builder for LDAP and gRPC. Typed keys separate endpoints, credential fingerprints, TLS settings, and protocol limits. The gRPC connector negotiates HTTP/2 with TLS, uses asynchronous descriptor reads, compiles protos on a blocking worker, shares one decoder across reflection v1/v1alpha, and refreshes expired dynamic tokens once. Kafka and HTTP share OAuth client-credentials token code (`src/profiles/oauth.rs`). Shutdown closes HTTP semaphores, LDAP pools, and PostgreSQL pools, clears the token cache, flushes Kafka producers for up to 1s, and bounds asynchronous cleanup to 5s while rejecting new acquisitions.

### Admin UI Settings and Request Overrides
The browser stores display preferences and selected filters in local storage. Environment deletion checks stored profiles and variables before returning success while preserving the `default` environment. Managed test case launches apply request overrides to uniquely named HTTP steps before compilation; Replay applies JSON or raw request bodies at the same point while keeping original test case and source run YAML intact.
