# <img src="./atlasuri-asset-library/assets/icons/adaptive/control-flow-dag.svg" width="26" height="26" alt="atlas-uri architecture" /> atlas-uri: System Architecture (C1 Level)

## Date: July 18, 2026

---

## Overview

<img src="./atlasuri-asset-library/assets/icons/adaptive/atlasuri-mark.svg" width="18" height="18" alt="atlas-uri" /> atlas-uri is an AI-first distributed testing and validation platform designed for agentic software development. This document provides the C1 (Context Level 1) architecture showing the major system components and their interactions.

### Core Subsystems at a Glance

| Component | Icon | Responsibility |
| :--- | :---: | :--- |
| **DSL Parser & Compiler** | <img src="./atlasuri-asset-library/assets/icons/adaptive/execution-compiler.svg" width="20" height="20" alt="Execution Compiler" /> | Parses `eDSL` YAML and compiles dependency-resolved `ExecutionPlan` graphs |
| **Run Manager & VuWorker** | <img src="./atlasuri-asset-library/assets/icons/adaptive/run-manager.svg" width="20" height="20" alt="Run Manager" /> | Dispatches Tokio virtual user pools and evaluates business rules |
| **Unified SQL Storage (`SQLite` / `PostgreSQL`)** | <img src="./atlasuri-asset-library/assets/icons/adaptive/sled-storage.svg" width="20" height="20" alt="SQL Storage" /> | Persists plans, YAML, cluster leases/shards, `data_sources` + `data_feed_leases`, summaries, and bounded step telemetry |
| **Memory-Mapped Feed Store (`FeedStore` / `MappedDataSource`)** | <img src="./atlasuri-asset-library/assets/icons/adaptive/execution-compiler.svg" width="20" height="20" alt="Feed Store" /> | Content-addressed (`<sha256>.data`) local/RWX/S3/Azure Blob storage, zero-copy `mmap` byte-span indexing, and gRPC `StreamDataSource` + `LeaseDataBatch` |
| **Protocol Executors** | <img src="./atlasuri-asset-library/assets/icons/adaptive/protocol-http.svg" width="20" height="20" alt="Protocol Executors" /> | Executes HTTP/HTTPS, gRPC, Arrow Flight / FlightSQL, Azure Cosmos DB NoSQL, Apache Solr / SolrCloud, LDAP, PostgreSQL, Cassandra, Kafka, and Rhai |
| **Admin UI, API & MCP** | <img src="./atlasuri-asset-library/assets/icons/adaptive/admin-api.svg" width="20" height="20" alt="Admin API" /> | Serves air-gapped `shadcn/ui` dashboard + Cluster view, Run Replay APIs, gRPC Cluster Service, and MCP SSE/stdio |

---

## System Context Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                         atlasuri Platform                              │
│                                                                       │
│  ┌─────────────────┐         ┌──────────────────┐                  │
│  │   DSL Parser    │────────▶│  Test Executor   │                  │
│  │   & Validator   │         │    (Manager)     │                  │
│  └─────────────────┘         └──────────────────┘                  │
│           │                           │                              │
│           │                           │                              │
│           ▼                           ▼                              │
│  ┌─────────────────┐         ┌──────────────────┐                  │
│  │ Unified Storage │         │   Worker Pool    │                  │
│  │ (SQLite / PG +  │◀────────│ (gRPC Workers +  │                  │
│  │  FeedBlobStore) │ Stream/ │  MappedDataSource│                  │
│  └─────────────────┘ Lease   │  + Local Cache)  │                  │
│           │          Data    └──────────────────┘                  │
│           │                            ▼                             │
│           │                   ┌──────────────────┐                  │
│           │                   │ Protocol Engines │                  │
│           │                   │ HTTP│Kafka│gRPC  │                  │
│           │                   │  DB │ JMS │SOAP  │                  │
│           │                   └──────────────────┘                  │
│           │                            │                             │
│           ▼                            │                             │
│  ┌─────────────────┐                  │                             │
│  │  Insight Engine │◀─────────────────┘                             │
│  │  (AI Analysis)  │                                                │
│  └─────────────────┘                                                │
│           │                                                          │
│           ▼                                                          │
│  ┌─────────────────┐                                                │
│  │ Results & APIs  │                                                │
│  └─────────────────┘                                                │
└───────────┬─────────────────────────────────────────────────────────┘
            │
            │  Interfaces
            │
            ▼
   ┌──────────────────────────────────────────────┐
   │         External Interfaces                   │
   │                                               │
   │  ┌──────────────┐      ┌─────────────────┐  │
   │  │  AI Agents   │      │ Human Users     │  │
   │  │  (API/SDK)   │      │ (CLI/API)       │  │
   │  └──────────────┘      └─────────────────┘  │
   │                                               │
   │  ┌──────────────┐      ┌─────────────────┐  │
   │  │ Observability│      │ Systems Under   │  │
   │  │ Platforms    │      │ Test            │  │
   │  │(Prometheus,  │      │(HTTP, Kafka,    │  │
   │  │ Grafana)     │      │ gRPC, DBs, etc.)│  │
   │  └──────────────┘      └─────────────────┘  │
   └──────────────────────────────────────────────┘
```

---

## Core Components

### 1. DSL Parser & Validator

**Responsibility:** Parse YAML test definitions, validate syntax and semantics.

**Key Functions:**
- Parse YAML test definitions
- Validate schema and structure
- Resolve imports and modules
- Compile test graph (steps, dependencies, control flow)
- Handle external script references

**Inputs:**
- YAML test files
- Module imports
- External script references

**Outputs:**
- Validated test execution plan (DAG - Directed Acyclic Graph with cycles for loops)
- Compilation errors/warnings

The compiler records a structured warning for each observe step skipped in a load test.
The execution plan stores these warnings for API clients and the Admin UI.
Validation and run submission return the warnings. CLI runs print them to standard error.

**Technology:**
- Rust: `serde_yaml` for parsing
- Custom validation engine
- Graph representation: `petgraph` crate

---

### 2. Test Executor (Manager)

**Responsibility:** Orchestrate test execution, manage job queue, coordinate workers.

**Key Functions:**
- Job queue management (FIFO, priority-based)
- Worker registry and health monitoring
- Work distribution and load balancing
- State coordination across distributed steps
- Real-time progress tracking
- Execution mode handling (real-time, replay, scheduled)

**Architecture Pattern:** Manager-Worker (Master-Slave)

**Communication Protocol Options:**
- **Primary:** gRPC (bi-directional streaming, strong typing)
- **Alternative:** NATS (cloud-native, pub-sub patterns)

**Inputs:**
- Test execution plans from DSL Parser
- Worker registration and heartbeats
- Result streams from workers

**Outputs:**
- Work assignments to workers
- Aggregated metrics and results
- Test status updates

**Technology:**
- Rust: `tokio` for async runtime
- gRPC: `tonic` + `prost` crate (`proto/atlasuri_cluster.proto`, optional shared `ATLASURI_WORKER_TOKEN`)
- Job queue & shard leases: `ControlPlaneStore` over unified `SqlStore` (`SQLite` local WAL or `PostgreSQL` `FOR UPDATE SKIP LOCKED`)
- Leader election: DB-backed `cluster_leases` (`scheduler`, `reaper`, `dispatcher`)

---

### 3. Worker Pool

**Responsibility:** Execute test steps, generate data, send requests, collect metrics.

**Key Functions:**
- Receive work assignments from manager (`config.duration`, `config.iterations: N | until_eof`, and `data_sources[].repeat`)
- Execute test steps (protocol requests, `loop.continue_on_failure`, and `do`-block sibling `on_failure`/`on_success` recovery)
- Expose read-only run metadata to templates and Rhai scripts. Pace steps without adding latency samples or step results.
- Generate test data (faker, database sampling, headerless/headered zero-copy feeds)
- Collect step-level metrics (`failure_class` and typed `error_kind`) and enforce moving-window **System vs Business Failure Circuit Breaker** (`SystemFailureCircuitBreaker`, classifying HTTP/Kafka/EventHub `5xx`, gRPC/LDAP server errors, and `transport`/`timeout`/`rate_limited` errors as `system`, reporting `atlasuri_circuit_breaker_trips_total` on outage trips)
- Enforce centralized secret redaction (`src/profiles/secret_value.rs`): `SecretString` (zeroized on drop, redacting `Debug`/`Display`/`Serialize`), `EnforceSecret` policy, canonical `SENSITIVE_KEY_FRAGMENTS`, and unconditional `sanitize_trace_and_status` scrubbing across URLs, headers, JSON/form/XML/SQL bodies, `validations`, `poll_diagnostics`, logs, panic messages, `failure_groups`, and stored replay YAML
- Stream results back to manager
- Handle cancellable step retries, `ConnectorError` fail-fast classification, and `on_failure` error recovery
- Execute external scripts (Rhai, WASM / external adapters)

**Deployment Models:**
- **Local Mode:** Workers on same machine as manager (threads/processes)
- **Distributed Mode:** Workers on separate machines
- **Auto-scaling:** Dynamic worker provisioning based on queue depth

**Inputs:**
- Work assignments (test steps to execute)
- Test data generation instructions
- Context/state from previous steps

**Outputs:**
- Request/response data
- Step-level metrics
- Execution status (success, failure, retry)

**Technology:**
- Rust: `tokio` for async execution
- Protocol-specific clients (see Protocol Engines)

---

### 4. Protocol Engines

**Responsibility:** Abstract protocol-specific communication details, provide unified interface.

**Supported Protocols (MVP → Full):**

#### MVP Phase
- **HTTP/HTTPS:** `reqwest` crate, OAuth2, mTLS support
- **Kafka:** `rdkafka` crate, Avro/Protobuf/JSON support, Schema Registry integration
- **PostgreSQL:** `tokio-postgres` crate, query execution, result parsing

#### Expansion Phase
- **gRPC:** `tonic` crate, reflection, streaming
- **JMS:** ActiveMQ, IBM MQ, RabbitMQ adapters
- **SOAP:** WSDL parsing, XML generation
- **MongoDB:** `mongodb` crate
- **Redis:** `redis` crate
- **Custom protocols:** Plugin system

**Interface Design:**
All protocol executors (`HttpExecutor`, `GrpcExecutor`, `LdapExecutor`, `PostgresExecutor`, `CassandraExecutor`, `KafkaExecutor`, `ScriptExecutor`) implement `ProtocolExecutor` and return `ConnectorResult<ProtocolResponse>` (`src/engine/error.rs`), classifying failures into `transport`, `timeout`, `rate_limited`, `auth`, `tls`, `config`, `protocol`, `business`, or `cancelled`:
```rust
#[async_trait]
pub trait ProtocolExecutor {
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse>;
}
```

**Key Features:**
- Protocol-agnostic request/response model
- Observation mode (for CDC, event streams)
- Built-in metric collection
- Error handling and retry logic

---

### 5. Unified Relational Storage (`SQLite` & `PostgreSQL` via `SqlStore`)

**Responsibility:** Persist test definitions, versioned test cases/suites/schedules, AES-256-GCM encrypted profiles/variables, cluster coordination tables, compressed `data_sources` bundles (`run_artifacts`), streaming `RunSummary` aggregates, and bounded step telemetry.

**Strategy: Single Unified `SqlStore` Engine**
- **Local Single-Node (`SQLite` WAL mode, default):** Zero external dependencies at `<data_dir>/atlasuri.db` using `sqlx` (`SqlitePool`), ideal for local development, CI, and CLI workflows.
- **Distributed Multi-Manager & Kubernetes (`PostgreSQL` via `DATABASE_URL`):** Shared ACID state across stateless `Manager` replicas with `FOR UPDATE SKIP LOCKED` shard claiming and advisory/table-backed `cluster_leases`.

**Control-Plane & Telemetry Tables:**
- `runs`, `run_summaries`, `step_results`, `run_artifacts`
- `data_sources`, `data_feed_leases` (atomic `next_cursor` batch leasing + Feistel `rng_seed` for `O(1)` HA failover)
- `profiles`, `variables`, `test_cases`, `test_case_versions`, `suites`, `suite_runs`, `schedules`
- `cluster_managers`, `cluster_workers`, `cluster_leases`, `run_shards`, `shard_summaries`

**Memory-Mapped Data Feeds, Elias-Fano Sidecar Indexing & Multi-Manager HA Failover (`FeedStore` + `MappedDataSource`):**
- **Content-Addressed `FeedBlobStore` & `<sha256>.ef.v1` Sidecars:** Datasets uploaded via `POST /api/v1/data-sources` (up to `ATLASURI_MAX_FEED_BYTES`, default `2 GiB`) or local file paths are streamed once to `<ATLASURI_FEEDS_DIR>/<sha256>.data` (`0444` read-only via temp + `fsync` + atomic rename) alongside an immutable checksummed Elias-Fano index sidecar `<sha256>.ef.v1`, and both are replicated to the configured durable backend (`file://` local/RWX PVC, `s3://` AWS S3, or `az://`/`abfs://` Azure Blob Storage via `ATLASURI_FEED_STORE_URL`). Missing, corrupt, truncated, or version-mismatched sidecars degrade gracefully via a logged single-pass rebuild and atomic self-heal on writable Manager caches without failing runs.
- **Zero-Copy `MappedDataSource` (`src/engine/elias_fano.rs`) & Zero-Memory `FeistelSchedule`:** Indexes RFC-4180 CSV (headered or headerless via `has_header: false`, `columns` ordered/mapped lists, positional `col_0..` keys, and strict uniform row-width checks), JSON arrays, and NDJSON into pure-Rust broadword **Elias-Fano** monotone byte-offset sequences (`~2 + ceil(log2(U/n))` bits/row with `O(1)` `select1` and contiguous range iteration) over `Arc<Mmap>`, parsing one row slice per VU iteration and dropping immediately without loading multi-million-row files into worker RAM. `FeistelSchedule` (`src/engine/feistel.rs`, unified across both `MappedSchedule` and in-memory `LoadedTabularSource`) evaluates `sample_size` subsets, per-epoch `shuffle`, `max_uses` permutations, and `random` draws in `O(1)` heap memory and expected `O(1)` time via cycle-walking balanced Feistel bijections.
- **Deterministic HA Leasing (`StreamDataSource` + `LeaseDataBatch`):** On `ClaimShard`, Workers check `ATLASURI_SHARED_FEEDS_DIR` (`hit_shared`) then local `/tmp/atlasuri-feeds` (`hit_local`), streaming missing `.data` blobs and best-effort `.ef.v1` sidecars (`sidecar: true`) in `64 KiB` chunks with SHA-256 verification (`miss`). Workers claim `(start_byte, byte_len)` batches atomically via `LeaseDataBatch` (`FeistelSchedule` + PostgreSQL `data_feed_leases.next_cursor`). Manager Prometheus `/metrics` exposes `atlasuri_data_feed_index_bytes{format}`, `atlasuri_data_feed_index_build_seconds`, and `atlasuri_data_feed_sidecar_total{result}` (`hit`, `miss`, `corrupt`, `version_mismatch`). If the Primary Manager dies mid-run, any Secondary Manager hydrates `<sha256>.data` and `<sha256>.ef.v1` from `FeedBlobStore`, reconstructs the `FeistelSchedule` from the persisted `rng_seed` with zero CSV rescan and zero array allocation, and resumes at `O(1)` cost from `next_cursor` with zero duplicate dispatches.

**Streaming Collector & Bounded Persistence:**
- Workers aggregate per-step metrics into a streaming `HDRHistogram`, bounded `BoundedTraceBuffer`, and bounded `FailureGroupAggregator` (`src/metrics/failure_summary.rs`, capped at `MAX_FAILURE_GROUPS = 200` unique normalized groups with `"Other errors (<N> distinct)"` overflow) inside RAM without holding raw `StepResult` vectors for multi-million-step runs.
- `RunSummary.failure_groups` records `(signature, step_name, count, affected_vu_count, sample_vu_ids, first_seen, last_seen, sample_message)` across all `trace_mode` settings (`full`, `failures_only`, `off`), non-step VU panics/timeouts, circuit breaker trips, business rules, and distributed shards (`CompleteShardRequest.failure_groups_json` / `ShardLiveStateProto.failure_groups_json`), while top-level `RunState::Failed` is capped to a single-line headline (`X/Y VUs failed (A/B steps passed) — <top 3 groups>; +M more error group(s)`).
- Persisted `StepResult` rows follow `trace_mode` (`full` default for small functional runs, `failures_only` default for load/duration runs, or `off`) and enforce a `10,000`-row cap (`ATLASURI_MAX_STORED_TRACES_PER_RUN`), flagging `step_traces_truncated: true` when reached while preserving exact percentiles, custom metrics, and `failure_groups`.

---

### 6. Insight Engine (AI Analysis)

**Responsibility:** Analyze test results, identify patterns, generate actionable suggestions.

**Key Functions:**
- **Failure Analysis:** Root cause identification
- **Performance Analysis:** Bottleneck detection, latency patterns
- **Pattern Recognition:** Recurring issues, anomalies
- **Suggestion Generation:** Code locations, fixes, optimizations
- **Trend Analysis:** Compare with baseline, historical data
- **Business Impact:** Estimate consequences (revenue, UX impact)

**Analysis Techniques:**
- **Statistical:** Percentile analysis, outlier detection, correlation
- **Rule-based:** Known failure patterns, threshold violations
- **ML-based (future):** Anomaly detection, predictive analysis

**Output Format (AI-Friendly JSON):**
```json
{
  "insights": [
    {
      "type": "performance_bottleneck",
      "severity": "high",
      "description": "Database queries in checkout flow exceed 500ms at P99",
      "affected_component": "checkout_service",
      "code_locations": ["src/handlers/checkout.rs:142"],
      "suggested_fixes": [
        "Add database index on orders.customer_id",
        "Implement query result caching",
        "Consider read replica for query load"
      ],
      "evidence": {
        "query_time_p99_ms": 847,
        "threshold_ms": 500,
        "affected_requests_pct": 15.3
      }
    }
  ]
}
```

**Technology:**
- Rust statistical libraries
- Streaming `HDRHistogram` & unified `SqlStore` (`SQLite` / `PostgreSQL`) for metric queries
- Future: Integration with LLM APIs for semantic analysis

---

### 7. Results & APIs

**Responsibility:** Expose test results and control interfaces for external consumers.

**Interfaces:**

#### REST API
```
POST   /api/v1/tests/run           # Submit test for execution
GET    /api/v1/tests/runs/{id}     # Get test run status
GET    /api/v1/tests/runs/{id}/results  # Get results
GET    /api/v1/tests/runs/{id}/insights # Get AI insights
DELETE /api/v1/tests/runs/{id}     # Cancel running test
GET    /api/v1/tests/metrics       # Query metrics
POST   /api/v1/plugins/register    # Register custom plugin
```

#### CLI
```bash
# Start the persistent Atlasuri Server (API, UI, Engine, MCP)
atlasuri server --port 8080

# Execute a test locally (convenience wrapper)
atlasuri run test.yaml

# External Client (atlasuri-client) interacting with server
atlasuri-client run --server http://localhost:8080 --plan test.yaml
atlasuri-client status --server http://localhost:8080 --run-id {uuid}
atlasuri-client list --server http://localhost:8080
atlasuri-client results {run-id} --format json|yaml|html
atlasuri-client schedule test.yaml --cron "0 2 * * *"
```

#### SDK (for AI Agents)
```rust
// Rust SDK
let client = AtlasuriClient::new("http://atlasuri:8080");
let test = Test::from_yaml("test.yaml")?;
let run = client.submit_test(test).await?;
let results = run.wait_for_completion().await?;
let insights = results.insights();
```

```python
# Python SDK (for AI agents)
from atlasuri_sdk import AtlasuriClient

client = AtlasuriClient("http://atlasuri:8080")
run = client.run_test("test.yaml")
results = run.wait()
insights = results.insights()

for insight in insights.failures:
    print(f"Issue: {insight.description}")
    print(f"Fix: {insight.suggested_fixes}")
```

**Output Formats:**
- JSON (default, AI-friendly)
- YAML (human-readable)
- HTML (dashboard view)
- Prometheus metrics export
- CSV/Parquet (bulk export)

---

## Component Interaction Flow

### Test Execution Flow

```
┌──────────┐
│ AI Agent │
│  or User │
└────┬─────┘
     │
     │ 1. Submit test.yaml
     ▼
┌─────────────────┐
│   DSL Parser    │
│  & Validator    │
└────┬────────────┘
     │
     │ 2. Parsed test plan (DAG)
     ▼
┌─────────────────┐
│ Test Executor   │
│   (Manager)     │
└────┬────────────┘
     │
     │ 3. Enqueue run (Queued -> shard planning)
     ▼
┌─────────────────────┐
│  ControlPlaneStore  │
│ (SQLite / Postgres) │
└────┬────────────────┘
     │
     │ 4. Workers pull shards & bundle via gRPC (50051)
     ▼
┌─────────────────┐
│  Worker Pool    │
│ (gRPC Workers)  │
└────┬────────────┘
     │
     │ 5. Execute steps
     ▼
┌─────────────────┐
│ Protocol Engines│
│ (HTTP, Kafka,..)│
└────┬────────────┘
     │
     │ 6. Send requests
     ▼
┌─────────────────┐
│  System Under   │
│      Test       │
└────┬────────────┘
     │
     │ 7. Responses & metrics
     ▼
┌─────────────────┐
│  Worker Pool    │
└────┬────────────┘
     │
     │ 8. Stream HDR summaries + capped traces (gRPC)
     ▼
┌─────────────────┐
│ Test Executor   │
│   (Manager)     │
└────┬────────────┘
     │
     │ 9. Merge shards & persist
     ▼
┌─────────────────────┐
│  ControlPlaneStore  │
│ (SQLite / Postgres) │
└────┬────────────────┘
     │
     │ 10. Analyze
     ▼
┌─────────────────┐
│ Insight Engine  │
└────┬────────────┘
     │
     │ 11. Generate insights
     ▼
┌─────────────────┐
│  Results & APIs │
└────┬────────────┘
     │
     │ 12. Return results
     ▼
┌──────────┐
│ AI Agent │
│  or User │
└──────────┘
```

---

## Data Flow Architecture

### Metrics Pipeline

```
Worker Execution
    │
    ├─→ Request Latency ─────┐
    ├─→ Response Status ──────┤
    ├─→ Protocol Metrics ─────┤
    ├─→ Business Metrics ─────┤
    │                         │
    │                         ▼
    │                  ┌─────────────────┐
    │                  │ Worker & Manager│
    │                  │  HDRHistogram   │
    │                  └──────┬──────────┘
    │                         │
    │                         ▼
    │                  ┌─────────────────┐
    │                  │   SqlStore      │
    │                  │(SQLite/Postgres)│
    │                  └──────┬──────────┘
    │                         │
    │                         ├─→ Admin UI & Cluster Tab
    │                         ├─→ Prometheus /metrics export
    │                         └─→ Insight Engine

### State Management

```
Test Context State & Coordination
    │
    ├─→ Per-VU Context (extract, loop, scripts) ──→ Local Worker RAM (isolated per VU)
    ├─→ Encrypted Profiles & Data Artifacts ─────→ SqlStore ──(gRPC bundle)──▶ Worker RAM
    └─→ Shards, Leases & Heartbeats ────────────→ ControlPlaneStore (SQLite / PostgreSQL)
```

---

## Simulation & Mocking Architecture

atlasuri includes a first-class mocking engine that acts as a **simulation interceptor** at the executor layer. It does *not* spin up actual mock servers on local ports. Instead, it intercepts outbound requests based on the step configuration and immediately returns synthesized responses.

### Real Protocol vs Simulation

The `mock_strategy` controls the simulation boundary:
- **Mocked Steps (Simulation):** When a step has a `mock` block (and the strategy permits it), the engine **never touches the network**. It fabricates a response, applies simulated latency/errors, and proceeds to `extract`/`validate`.
- **Non-Mocked Steps (Real Protocol):** The engine makes actual HTTP requests (via `reqwest`), Kafka publishes/consumes (via `rdkafka`), and DB queries (via `tokio-postgres`).

### Mock Lifecycle Management (MockRuntime)

Because mocks can be stateful (e.g. sequences of responses, failure injection tracking, call counts), the mock state is not global. To handle this, atlasuri introduces the **MockRuntime** component, which strictly ties mock simulation state to the lifecycle of a specific test run.

```
                    Test Run Lifecycle
                    
  ┌──────────────────────────────────────────────┐
  │              TestRun Instance                 │
  │                                               │
  │  ┌──────────────┐    ┌────────────────────┐  │
  │  │ MockRuntime  │    │  ExecutionPlan     │  │
  │  │ (per-run)    │    │                    │  │
  │  │              │    └────────────────────┘  │
  │  │  ┌────────┐  │                            │
  │  │  │VU-0    │  │    ┌────────────────────┐  │
  │  │  │counters│  │    │  VuContext (0..N)  │  │
  │  │  └────────┘  │    │                    │  │
  │  │  ┌────────┐  │    └────────────────────┘  │
  │  │  │VU-1    │  │                            │
  │  │  │counters│  │    ┌────────────────────┐  │
  │  │  └────────┘  │    │  Worker Pool       │  │
  │  │  ...         │    │                    │  │
  │  └──────────────┘    └────────────────────┘  │
  │                                               │
  │  Created: on run start                       │
  │  Destroyed: on run complete/cancel            │
  └──────────────────────────────────────────────┘
```

- A **MockRuntime** is instantiated *per-test-run*.
- It tracks the call counters, sequences, and random number generator state per Virtual User (VU) and per Step.
- The `MockRuntime` intercepts execution right before the `StepExecutor` delegates to a real protocol driver, rendering dynamic templates (like `$request.*` and `$mock.call_count`) and simulating timeouts or errors before injecting the result back into the standard VU context flow.
- The `MockRuntime` is destroyed when the test run ends, ensuring complete isolation between test executions and preventing cross-test state leakage.

---

## Deployment Architecture

### Single-Node Deployment (Development / Small Tests)

```
┌─────────────────────────────────────┐
│    atlasuri server (Single Process)   │
│                                     │
│  ┌──────────┐    ┌───────────────┐  │
│  │ Manager  │◄───│ Embedded      │  │
│  │          │    │ WorkerAgent   │  │
│  └────┬─────┘    └───────────────┘  │
│       │                             │
│  ┌────▼──────────────────────────┐  │
│  │ SqlStore (SQLite WAL default  │  │
│  │ or PostgreSQL via DATABASE_URL)│  │
│  └───────────────────────────────┘  │
│                                     │
│  API/UI: :8080  gRPC: :50051        │
│  Sim:    :8081  MCP:  :8090         │
└─────────────────────────────────────┘
```

### Distributed Deployment (Multi-Manager + Zero-Trust Workers)

```
       Admin UI (:8080) · Cluster Tab · Prometheus /metrics · MCP (:8090)
                                      │
          ┌───────────────────────────┴───────────────────────────┐
          ▼                                                       ▼
┌───────────────────────────┐                           ┌───────────────────────────┐
│   Manager Pod (--manager-only)                        │   Manager Pod (--manager-only)
│   - HTTP/UI/MCP + gRPC (:50051)                       │   - HTTP/UI/MCP + gRPC (:50051)
│   - Leader Leases (cluster_leases)                    │   - Shard Placement & Reaper
└─────────────┬─────────────┘                           └─────────────┬─────────────┘
              │                                                       │
              └───────────────────────────┬───────────────────────────┘
                                          ▼
                             ┌─────────────────────────┐
                             │       PostgreSQL        │
                             │  (Shared ACID Store)    │
                             └─────────────────────────┘
              ▲                           ▲                           ▲
              │ gRPC (:50051, Bearer token, resource heartbeats,      │
              │       dead-man switch, zero DB/master-key access)     │
   ┌──────────┴──────────┐     ┌──────────┴──────────┐     ┌──────────┴──────────┐
   │  atlasuri worker 1    │     │  atlasuri worker 2    │     │  atlasuri worker N    │
   │  (--max-vus N)      │     │  (--max-vus N)      │     │  (--max-vus N)      │
   └─────────────────────┘     └─────────────────────┘     └─────────────────────┘
```

### Kubernetes Deployment (Cloud-Native, `k8s/`)

Shipped as Kustomize manifests under `k8s/base/` and `k8s/overlays/kind-local/`:
- **Stateless `Deployment/atlasuri-manager`** (`replicas: 2+`, `--manager-only --grpc-port 50051`): reads `DATABASE_URL`, `ATLASURI_MASTER_KEY`, and `ATLASURI_WORKER_TOKEN` from `Secret/atlasuri-secrets`.
- **Auto-scalable `Deployment/atlasuri-worker`** (`replicas: 3+`, `worker --manager http://atlasuri-manager:50051`): mounts ONLY `ATLASURI_WORKER_TOKEN` (never `DATABASE_URL` or `ATLASURI_MASTER_KEY`), reports CPU/RAM/VU capacity every 5s, runs resource-aware VU shards, and stops active runs if all Managers become unreachable for >30s (dead-man's switch).
- **Admin navigation:** The sidebar groups Test Runs, Test Cases, and Compare under Test. Data Sources and Profiles appear under Profile. Cluster and Dashboard appear under Operations.
- **Storage status:** The Dashboard recognizes both PostgreSQL and postgres storage backend values.
- **Observability:** Admin UI **Cluster** tab displays Manager cards (`Leader` badge, cluster capacity KPIs) with color-coded Worker availability pills (`Available` green, `Busy` amber, `Saturated` slate/blue, `Offline` red). Manager and Worker telemetry use distinct labels and higher-contrast values. The UI orders online managers first, with the online scheduler leader at the top. Stale managers follow online managers. Offline managers appear last. Within each liveness group, the most recent heartbeat appears first, with node IDs breaking ties. Associated and unassigned worker lists use the same liveness and heartbeat ordering. Sorting is applied to display copies and runs again after each topology refresh.

---

## Technology Stack

### Core Platform
- **Language:** Rust (Edition 2024 — performance, safety, concurrency)
- **Async Runtime:** Tokio
- **Serialization:** Serde (YAML, JSON)

### Databases
- **Unified Control-Plane & Telemetry Store (`SqlStore` via `sqlx`):**
  - **Local Single-Node:** Embedded `SQLite` (`WAL` mode) at `<data_dir>/atlasuri.db`
  - **Multi-Manager & Kubernetes:** `PostgreSQL` (`DATABASE_URL` / `--database-url`) with `FOR UPDATE SKIP LOCKED` shard claiming

### Networking & Protocols
- **HTTP/HTTPS Client:** `reqwest`
- **Kafka and Event Hubs** use `rdkafka` and librdkafka.
- **PostgreSQL:** `sqlx`
- **Cassandra:** `scylla`
- **LDAP / LDAPS:** `simple-ldap` + `deadpool`
- **gRPC (SUT & Distributed Manager-Worker Cluster):** `tonic` + `prost` + `prost-reflect` + `protox`

### APIs & Interfaces
- **REST API & Admin UI:** Actix-web (`:8080`) + Simulator HTTP server (`:8081`) + gRPC ClusterService (`:50051`)
- **AI agent interface** uses MCP Streamable HTTP on port 8090, legacy SSE, or stdio.
- **CLI:** `clap` (`atlasuri` with `server`/`worker`, and `atlasuri-client`)

### Observability
- **Metrics:** Step-level latency percentiles (`p50`/`p95`/`p99`), error rate, `sysinfo` host telemetry
- **Logging:** `tracing` / `tracing-subscriber`

### Data Generation & Scripting
- **Template Generators:** Built-in `$faker.*`, `$random.*`, `$context.*`, `$request.body.*`, `$mock.call_count`, `${ENV_VAR}`
- **Embedded Scripting:** Sandboxed `rhai` engine (`max_operations`, `max_call_levels`, size caps)

---

## Security Architecture

### Authentication & Authorization
```
┌──────────────┐
│  API Request │
└──────┬───────┘
       │
       │ 1. Extract token
       ▼
┌──────────────┐
│   API Gateway│
│  Auth Verify │
└──────┬───────┘
       │
       │ 2. Validate JWT/API Key
       ▼
┌──────────────┐
│ Authorization│
│    Engine    │
└──────┬───────┘
       │
       │ 3. Check permissions
       ▼
┌──────────────┐
│   Process    │
│   Request    │
└──────────────┘
```

### Security Features
- **API Authentication:** JWT tokens, API keys
- **Role-Based Access Control:** Admin, Developer, Agent roles
- **TLS/mTLS:** Secure manager-worker communication
- **Secrets Management:** Integration with HashiCorp Vault, K8s Secrets
- **Audit Logging:** All API calls and test executions logged

---

## Scalability & Performance

### Performance Targets
- **Throughput:** 10,000+ requests/second per worker node
- **Latency:** < 10ms manager-worker communication overhead
- **Workers:** Scale to 1,000+ concurrent workers
- **Test Scale:** Handle 100,000+ concurrent virtual users

### Scalability Strategies

**Horizontal Scaling:**
- Add more worker nodes dynamically
- Manager can coordinate 1,000+ workers
- Kubernetes HPA for auto-scaling

**Vertical Scaling:**
- Workers utilize all CPU cores (tokio multi-threaded runtime)
- Zero-copy optimizations where possible
- Memory-efficient data structures

**Data Partitioning & Bounded Telemetry:**
- Metrics, shard summaries, and `run_artifacts` partitioned by `run_id`
- `HDRHistogram` streaming aggregation in Worker RAM with bounded `trace_mode` persistence (`10,000`-row per-run safety cap)
- Configurable run retention pruning (`ATLASURI_RETENTION_TTL`, `ATLASURI_RETENTION_MAX_RUNS`)

---

## Observability & Monitoring

### Internal Metrics (atlasuri self-monitoring)
- Manager queue depth
- Worker utilization
- Database write throughput
- gRPC communication latency
- Memory and CPU usage

### Export Integrations
```
atlasuri Metrics
    │
    ├─→ Prometheus (pull/push)
    ├─→ Grafana (dashboards)
    ├─→ Datadog
    ├─→ New Relic
    └─→ Custom webhook
```

### Logging Strategy
- **Structured Logging:** JSON format
- **Log Levels:** Error, Warn, Info, Debug, Trace
- **Centralized:** Forward to ELK, Loki, CloudWatch

### Live In-Run Telemetry & Test Run Progress
- **Configurable Snapshot Interval:** `ATLASURI_LIVE_STATS_INTERVAL` / `--live-stats-interval` (`1m` default, `5m`, or `10m`); invalid values fail loudly at `atlasuri server` startup. Operators can override the refresh interval per view in the Admin UI Run Inspector (`1 min`, `5 min`, `10 min`).
- **Live Snapshot & Push Streaming:** `LiveRunRegistry` (`src/metrics/live.rs`) samples streaming `StepTelemetryCollector` HDRHistograms, `sysinfo` `ResourceSampler` handles, `VuStats`, and `DataSourceRegistry` / `data_feed_leases` usage at each interval tick, persists active-run snapshots in `run_live_snapshots` + conditional `runs.summary_json`, and pushes updates via SSE (`GET /api/v1/tests/runs/{run_id}/stream`) and polling (`GET /api/v1/tests/runs/{run_id}/summary?live=true&interval=...`). Live snapshots cascade automatically with parent runs under global retention settings (`--retention-ttl`, `--retention-max-runs`, `--retention-sweep-interval`) via `ON DELETE CASCADE`.
- **Cluster Merging & RunProgress ETA:** In distributed runs, Workers report `ShardLiveStateProto` deltas on heartbeat (`src/cluster/manager_grpc.rs` -> `shard_live:*` run artifacts), and `build_live_summary_from_store` merges shard buckets, resources, VU states (`pending`, `active`, `completed`, `failed`, `stopped`, `cancelled`), and data-feed row consumption cluster-wide. `compute_run_progress` calculates `phase` (`ramp_up`, `steady_state`, `draining`), `overall_percent`, and `eta_ms` as the earlier of duration end and finite data-feed exhaustion (`sample_size * max_uses`).
- **Prometheus, Grafana & Graceful Degradation:** Bounded active-run gauges `atlasuri_run_progress_ratio{namespace,env}` and `atlasuri_data_feed_rows_remaining{namespace,source}` (zero `run_id` labels) drive panels in the [Grafana dashboard](./deploy/grafana/atlasuri-dashboard.json). In the Admin UI, `RunInspector` shows `LIVE`/`STALE` badges, snapshot age, and `#run-progress-card`, automatically falls back to polling if SSE disconnects, and refreshes `/summary`, `/results`, and `/shards` cleanly on terminal state transitions without page reload. Live snapshot errors never stop or throttle test execution.

### In-Process Profiling (`tokio-console`, Manager & Worker `pprof`)
- **Opt-In `tokio-console`:** Enabled at compile time with `--features tokio-console` and `RUSTFLAGS="--cfg tokio_unstable"`, and activated at runtime via `--tokio-console`, `ATLASURI_TOKIO_CONSOLE=true`, or `TOKIO_CONSOLE_BIND=<addr:port>` (`src/telemetry.rs`). Both Manager and Worker binaries fail-warn clearly if requested without the compile-time feature/`cfg`.
- **Manager & Worker `pprof` Endpoints (`src/admin/pprof.rs`):**
  - `GET /debug/pprof/profile?seconds=30&frequency=99&format=proto|flamegraph` captures on-demand Unix CPU profiles (gzipped protobuf `profile.pb.gz` or SVG flamegraph).
  - `GET /debug/pprof/heap?format=proto|stats` returns `501 Not Implemented` with build/runtime instructions in default builds, or jemalloc heap pprof dumps when compiled with `--features profiling-heap` and `_RJEM_MALLOC_CONF=prof:true`; `?format=stats` returns JSON process RSS/virtual memory stats in all builds.
- **Zero-Trust Worker Debug Server (`src/cluster/worker_debug.rs`):** `atlasuri worker --debug-port <PORT>` (default `--debug-host 127.0.0.1`) runs an isolated Actix listener serving `/health`, bounded `/metrics` (`atlasuri_worker_*` gauges/counters without `run_id`), and `/debug/pprof/*` without touching `DATABASE_URL` or `ATLASURI_MASTER_KEY`.
- **Security Considerations:** Manager `/debug/*` is excluded from public bypass routes in `is_public_http_path` (`src/admin/auth.rs`) and enforced by `ServerAuthConfig` Bearer/OIDC auth when enabled. Worker binds loopback (`127.0.0.1`) by default, keeps `/health` and `/metrics` open for cluster probes/Prometheus, requires `Authorization: Bearer <ATLASURI_WORKER_TOKEN>` on `/debug/pprof/*` when configured, bounds CPU capture parameters (`seconds` in `1..=300`, `frequency` in `1..=1000`), and enforces a single-flight `Semaphore(1)` lock returning `409 Conflict` on concurrent CPU captures.

### Runtime-Editable Server Concurrency Limits
- **Atomic Admission Control (`src/admin/server.rs`):** `RunLimiter` stores `max_concurrent_runs` (`AtomicUsize`, `1..=10_000`, default `10`) and `max_active_vus` (`AtomicU32`, `1..=100_000`, default `500`) using `Acquire`/`Release` ordering under `guard` so live updates take effect immediately on `try_acquire` without killing or interrupting active test runs.
- **Persistence & Multi-Manager Sync (`src/engine/storage/sql_store.rs`):** Runtime updates are persisted fail-closed in `server_settings` (`key = "concurrency_limits"`) for both SQLite and PostgreSQL before mutating in-memory atomics (`503 Service Unavailable` on DB write error). Managers load persisted limits on startup (with explicit CLI `--max-concurrent-runs`/`--max-active-vus` or `ATLASURI_MAX_CONCURRENT_RUNS`/`ATLASURI_MAX_ACTIVE_VUS` taking startup precedence) and sync newer writes every `5s` and on `GET`.
- **REST, Prometheus, MCP & Admin UI:** Authenticated endpoints `GET /api/v1/admin/settings/concurrency` and `PUT /api/v1/admin/settings/concurrency`, MCP tools `get_concurrency_limits` and `update_concurrency_limits`, immediate Prometheus gauge reflection (`atlasuri_max_concurrent_runs`, `atlasuri_max_active_vus`), and the Dashboard **Server Concurrency Limits** card (`ui/src/pages/DashboardPage.tsx`) surface current vs configured caps and an `Over Limit` indicator when active usage exceeds lowered caps.

### Standardized Run, Test Case & Suite Comparison + AI Provider Config
- **Comparison Engine (`src/metrics/compare.rs`):** Produces `RunComparisonReport` comparing any two `run`, `test_case` (`id[@version]` or explicit `left_version`/`right_version` plus optional `left_run_id`/`right_run_id` overrides with mismatch `400` and zero-run `404`), or `suite` (`suite_run_id`) targets across throughput, HDRHistogram latency percentiles (`min`/`avg`/`p50`/`p95`/`p99`/`max`), error rate, `unrecovered_failures`, `custom_metrics` (with `by_dimension` breakdowns), `validation.business_rules`, VU latency/state summaries, host `resources`, redacted `config_diffs`, and per-member `suite_members` diffs (`added`, `removed`, `regressed`, `improved`, `unchanged`).
- **Deterministic Inferences & Optional AI Narrative (`src/metrics/ai_provider.rs`):** Evaluates zero-dependency deterministic bottleneck diagnostics (backend saturation, client CPU/RSS pressure, error/timeout/5xx spikes, p95/p99 tail regressions, business rule flips, throughput improvement, config drift, and suite member regressions) and optionally generates an LLM narrative supporting both **Local Small LLM** (Ollama / llama.cpp / LM Studio, default `http://127.0.0.1:11434/v1/chat/completions`, model `llama3.2:3b`, optional API key) and **External LLM** (OpenAI-compatible endpoint).
- **Security & Graceful Degradation:** Stores runtime AI provider configuration in `server_settings` (`key = "ai_provider"`) with API keys encrypted at rest via `Aes256GcmCipher` (`enc:v1:...`) and masked as `"[REDACTED]"` on reads; builds LLM prompts solely from redacted aggregate comparison deltas and rule diagnostics (never raw secrets or step payloads); falls back cleanly to deterministic inferences when the LLM is disabled, offline, or times out (`ai_summary.status = "fallback"`).
- **REST, MCP & Admin UI:** Exposes authenticated `POST /api/v1/tests/compare`, `GET /api/v1/tests/compare` (`?kind=...&a=...&b=...&format=markdown`), `GET`/`PUT /api/v1/admin/settings/ai-provider`, `POST /api/v1/admin/settings/ai-provider/test`, MCP tool `compare_results`, and the Admin UI **Compare** tab (`ui/src/pages/ComparePage.tsx`) with one-click launchers from Runs, Test Cases, and Suite Runs plus JSON and Markdown export.

### Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI
- **Single-Line Header & Pass/Fail Banner (`ui/src/components/RunInspector.tsx`):** Failed runs keep the sticky header strictly single-line (`truncate`), render a Pass vs Fail breakdown (`VUs: X completed / Y failed`, `Steps: A passed / B failed (C% success)` + proportional bar), display clickable sample VU chips that jump to the VU timeline, expand `<= 3` error groups by default (collapsing `> 3`), and gracefully deduplicate legacy `; `-joined `RunState::Failed` strings when `failure_groups` is absent.

---

## Extensibility & Plugin System

### Plugin Types

1. **Protocol Plugins:** Add new communication protocols
2. **Data Generator Plugins:** Custom fake data generators
3. **Validator Plugins:** Custom validation logic
4. **Transformer Plugins:** Data transformation functions
5. **Metrics Collector Plugins:** Custom metric extraction

### Plugin Interface

```rust
// Protocol plugin example
pub trait ProtocolPlugin: Send + Sync {
    fn name(&self) -> &str;
    fn version(&self) -> &str;
    
    async fn send_request(
        &self,
        request: ProtocolRequest,
    ) -> Result<ProtocolResponse>;
    
    async fn observe(
        &self,
        config: ObservationConfig,
    ) -> Result<ObservedEvent>;
    
    fn metrics(&self) -> Vec<Metric>;
}

// Register plugin
#[no_mangle]
pub extern "C" fn atlasuri_plugin_register() -> Box<dyn ProtocolPlugin> {
    Box::new(MyCustomProtocol::new())
}
```

### Plugin Distribution
- **Local:** Compiled `.so`/`.dylib`/`.dll` files
- **Registry:** Future package registry (crates.io-like)
- **Git:** Direct from git repositories

---

## AI Agent Integration Architecture

### Agent Interaction Model

```
┌─────────────────┐
│   AI Agent      │
│   Framework     │
└────────┬────────┘
         │
         │ 1. Generate test from code
         ▼
┌─────────────────┐
│ atlasuri SDK      │
│ (Python/Rust)   │
└────────┬────────┘
         │
         │ 2. Submit test
         ▼
┌─────────────────┐
│ atlasuri API      │
│ (REST/gRPC)     │
└────────┬────────┘
         │
         │ 3. Execute
         ▼
┌─────────────────┐
│ atlasuri Platform │
└────────┬────────┘
         │
         │ 4. Stream results
         ▼
┌─────────────────┐
│ Insight Engine  │
└────────┬────────┘
         │
         │ 5. Structured insights
         ▼
┌─────────────────┐
│   AI Agent      │
│ (Parse & Act)   │
└─────────────────┘
```

### Key Design Decisions for AI Agents

1. **Machine-Readable Everything:**
   - YAML input (structured, parseable)
   - JSON output (schema-defined)
   - Clear success/failure semantics

2. **Self-Describing Tests:**
   - Test metadata includes purpose, author, version
   - Steps have descriptions explaining intent
   - Results include context for failures

3. **Actionable Insights:**
   - Not just "failed" but "why" and "how to fix"
   - Code location references
   - Multiple suggested solutions ranked by likelihood

4. **Idempotency:**
   - Same test → same results (given same system state)
   - Deterministic data generation (seedable randomness)
   - Reproducible test runs

5. **Streaming Results:**
   - Real-time progress updates
   - Early failure detection
   - Agent can react mid-test

---

## MVP Implementation Roadmap

### Phase 1: Core Foundation (Month 1-3)

**Components to Build:**
1. DSL Parser (YAML → Test Plan)
2. Manager (single-node, in-process workers)
3. 3 Protocol Engines (HTTP, Kafka, PostgreSQL)
4. Unified SQL storage setup (`SQLite` local WAL / `PostgreSQL` shared)
5. Basic metrics collection
6. CLI interface

**Deliverables:**
- Run simple HTTP test
- Kafka produce/consume test
- Database query test
- Store streaming `HDRHistogram` summaries and bounded step telemetry in `SqlStore`
- Query test results

### Phase 2: Distribution & AI (Month 4-6)

**Components to Build:**
1. gRPC manager-worker protocol
2. Distributed worker deployment
3. Insight Engine (rule-based)
4. REST API
5. Python SDK
6. AI-friendly output format

**Deliverables:**
- Distribute test across multiple workers
- Generate actionable insights
- AI agent can run tests via API
- Example agent integration

### Phase 3: Advanced Features (Month 7-9)

**Components to Build:**
1. External script execution (Rust functions, Python)
2. Plugin system
3. Module system (imports, inheritance)
4. Chaos engineering features
5. Scheduling and replay modes

**Deliverables:**
- Complex control flow (loops, branches)
- Custom protocol via plugin
- Scheduled test execution
- Replay production traffic

### Phase 4: Enterprise & Polish (Month 10-12)

**Components to Build:**
1. Built-in visualization dashboard
2. Team collaboration features
3. RBAC and security
4. More protocol engines (gRPC, JMS, SOAP)
5. CI/CD integrations
6. Performance optimizations

**Deliverables:**
- Web UI for viewing results
- Multi-user support
- Enterprise protocol support
- Production-ready deployment

---

## Critical Design Decisions

### 1. Manager-Worker Protocol: gRPC

**Rationale:**
- Strong typing (protobuf schemas)
- Bi-directional streaming (results, cancellation)
- Wide language support (future polyglot workers)
- Excellent performance
- Built-in auth and encryption

**Alternative Considered:** NATS (more cloud-native, but less typed)

### 2. Unified Storage: SQLite Local + PostgreSQL Distributed (`SqlStore`)

**Rationale:**
- **Single-Node Simplicity:** Embedded `SQLite` (`WAL` mode) gives zero-dependency local runs with one shared ACID relational schema
- **Horizontal Multi-Manager Scaling:** Switching to `PostgreSQL` via `DATABASE_URL` enables stateless multi-manager pods, `FOR UPDATE SKIP LOCKED` shard claiming, `cluster_leases` leader election, and shared `run_artifacts`
- **Streaming Telemetry:** `HDRHistogram` aggregation on Workers avoids high-volume per-step row writes during load tests unless `trace_mode` explicitly requests traces

### 3. DSL: YAML

**Rationale:**
- Human-readable
- Machine-parseable
- Standard format (no learning curve)
- Supports comments
- Extensible via external scripts

**Alternative Considered:** Custom syntax (more power, steeper learning curve)

### 4. Language: Rust

**Rationale:**
- Performance (10x+ over Python)
- Memory safety (no GC pauses during load tests)
- Excellent async support (tokio)
- Growing ecosystem
- Binary distribution (no runtime dependencies)

---

## Risk Mitigation

### Technical Risks

**Risk:** Complexity of distributed coordination
**Mitigation:** Start single-node, add distribution incrementally

**Risk:** Protocol plugin API stability
**Mitigation:** Version plugins, provide migration tools

**Risk:** High write volume during extreme load tests impacting shared PostgreSQL
**Mitigation:** Default `trace_mode: failures_only` on load runs, stream `HDRHistogram` buckets once at shard completion (plus periodic heartbeats), and enforce the `10,000`-row per-run step trace cap (`ATLASURI_MAX_STORED_TRACES_PER_RUN`)

**Risk:** Insight Engine quality (false positives)
**Mitigation:** Start conservative (rule-based), add confidence scores, user feedback loop

### Adoption Risks

**Risk:** Learning curve for DSL
**Mitigation:** Extensive examples, templates, AI agent can generate tests

**Risk:** Competition from established tools
**Mitigation:** Focus on AI-first differentiation, modern DevEx, multi-protocol support

---

## Success Metrics

### Technical Metrics
- **Performance:** 10,000+ req/sec per worker
- **Latency:** < 10ms overhead
- **Scale:** Support 1,000+ workers
- **Reliability:** 99.9% uptime for manager

### Adoption Metrics
- **GitHub Stars:** 1,000+ in first 6 months
- **AI Agent Integrations:** 5+ frameworks
- **Community Contributors:** 50+ contributors
- **Enterprise Pilots:** 10+ companies

### Business Metrics (Future)
- **Open Source Users:** 10,000+ downloads
- **Enterprise Customers:** 100+ paying customers
- **Cloud Service Users:** 1,000+ registered users

---

## Next Steps

1. **Validate Architecture:** Review with potential users and Rust experts
2. **Prototype Core Components:** DSL Parser, Manager, Single Protocol Engine
3. **Benchmark & Scale Testing:** Profile PostgreSQL shard write throughput at high VU counts under `k8s/` multi-worker runs
4. **Design gRPC Protocol:** Define manager-worker protobuf schemas
5. **Create Detailed Component Specs:** Break down each component into modules
6. **Set Up Development Environment:** Rust toolchain, CI/CD, testing framework

---

## Open Questions

1. **gRPC vs NATS for manager-worker?** (Start gRPC, evaluate NATS for cloud)
2. **How to handle very large test results?** (Streaming? Pagination? Compression?)
3. **Plugin sandboxing?** (WASM? Linux namespaces? Trust model?)
4. **Multi-tenancy in cloud service?** (Database per tenant? Shared with isolation?)
5. **LLM integration for insight engine?** (Self-hosted? API-based? Privacy concerns?)

### Cassandra TLS

Cassandra connections use the Scylla driver's OpenSSL transport when a TLS profile is present.
The pool key includes the nodes, keyspace, credentials, and resolved TLS material.
The driver uses one certificate name for all nodes in a session.
Set `tls_profile.domain_name` for multiple nodes.
The vendored Scylla 0.14 driver sends the certificate name as server name indication.
The local patch adds the TLS server name to the session builder.


### Event Hubs workload identity and LDAP TLS

Event Hubs workload identity uses the Azure SDK and the projected service account token.
Atlasuri acquires a token before it connects to Kafka.
The Kafka client caches tokens and reports token acquisition failures.

LDAP resolves a TLS profile before it creates a connection.
The LDAP client adds custom CA certificates to its local trust store for LDAPS and STARTTLS.
Search, ping, and filter lookups reuse the service account pool.
User authentication opens an isolated connection with the same TLS settings.

### Live connection probes

CLI validation, REST validation, and MCP `validate_dsl` share `compile_for_validation` and `engine::probe::validate_plan`.
Static validation returns before any connector check unless the caller enables probes.
The validator passes the compiled plan and resolved variables directly to the probe engine.

`ProtocolProbe` checks real targets in nested steps and PostgreSQL feeds.
It groups repeated configurations and preserves authentication overrides.
Up to four checks run concurrently. Each check has its own deadline.
The engine uses a temporary `PoolManager` and closes it after collecting the reports.
It creates no run, starts no virtual users, and stores no traces.
The NoSQL probe signs an HTTPS database list request using the resolved account key.
It reports the HTTP status and discards the database list.
Remote MCP forwards the options to REST. The server performs the checks.

`ProbeReport` contains `step`, `protocol`, `target`, `ok`, `latency_ms`, and `detail`.
The validator classifies errors without returning raw driver errors or server response bodies.
See [the probe operations](./DSL_SPECIFICATION.md#310-live-connection-probes).

### Connector identity and shutdown

`src/engine/connector_common.rs` defines `PoolKey`, `TlsFingerprint`, and the shared rustls builder for LDAP and gRPC.
Typed keys separate endpoints, credential fingerprints, TLS settings, and protocol limits.
PostgreSQL includes the resolved credentials and auth profile version.
Standalone executors use a local pool manager when no run manager exists.

The gRPC connector negotiates HTTP/2 with TLS and preserves the HTTPS origin.
Descriptor reads use asynchronous I/O. Proto compilation runs on a blocking worker.
Reflection v1 and v1alpha share one decoder and send the same metadata as the RPC.
An unauthenticated call can refresh a dynamic token once before it returns any messages.

Kafka and HTTP use the same OAuth client credentials request code in `src/profiles/oauth.rs`.
Kafka caches tokens per broker identity. The callback uses a shared Tokio runtime.
The producer delegates unkeyed partition selection to librdkafka.

Shutdown closes HTTP semaphores, LDAP pools, and PostgreSQL pools. It clears the token cache.
Kafka producers get one second to flush before the client purges pending records.
The manager drops HTTP clients, gRPC channels, and Cassandra sessions. Outstanding clones release sockets on last drop.
The manager limits asynchronous cleanup to five seconds and rejects new pool acquisitions.


### Admin UI settings and request overrides

The browser stores display preferences and selected filters in local storage.
Environment deletion checks stored profiles and variables before returning success.
The default environment remains available.

Managed test case launches apply request overrides to uniquely named HTTP steps before compilation.
Replay applies JSON or raw request bodies at the same point.
The original test case and source run YAML stay intact.
