# atlasuri Icon & Visual Asset Index

All 48 icons follow a unified 24×24 optical grid and ship as:
- **Adaptive GitHub SVGs** (`./assets/icons/adaptive/*.svg`) — auto-switching light/dark via `prefers-color-scheme`
- **Light / Dark / Badge SVGs** (`./assets/icons/light`, `dark`, `badges`)
- **shadcn/ui React Components** (`components/icons/atlasuri-icons.tsx`) — drop-in Lucide-compatible API

## Brand & Core Engine

Primary brand mark, YAML DSL parser, ExecutionCompiler, VuWorker runtime, VuContext, and Sled embedded storage.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/atlasuri-mark.svg" width="24" height="24" alt="atlasuri Brand Mark" /> | **atlasuri Brand Mark** | `AtlasuriMarkIcon` | `atlasuri` | Implemented | Primary atlasuri emblem depicting directed causal DAG nodes converging into a verified execution loop. |
| <img src="./assets/icons/adaptive/yaml-dsl.svg" width="24" height="24" alt="YAML DSL Spec" /> | **YAML DSL Spec** | `YamlDslIcon` | `test: / scenario:` | Implemented | Declarative eDSL document parser supporting scenario steps, nested configs, extractors, and validators. |
| <img src="./assets/icons/adaptive/execution-compiler.svg" width="24" height="24" alt="Execution Compiler" /> | **Execution Compiler** | `ExecutionCompilerIcon` | `DSL -> ExecutionPlan` | Implemented | Transforms parsed YAML DSL into a dependency-resolved ExecutionPlan graph of ExecutionTask nodes. |
| <img src="./assets/icons/adaptive/run-manager.svg" width="24" height="24" alt="Run Manager" /> | **Run Manager** | `RunManagerIcon` | `RunManager` | Implemented | Central orchestrator coordinating plan compilation, VuWorker pool dispatch, run lifecycle, and completion state. |
| <img src="./assets/icons/adaptive/vu-worker.svg" width="24" height="24" alt="VuWorker Runtime" /> | **VuWorker Runtime** | `VuWorkerIcon` | `VuWorker` | Implemented | Async Tokio virtual user worker walking the task graph independently with retry, timeout, and branching state. |
| <img src="./assets/icons/adaptive/vu-context.svg" width="24" height="24" alt="VuContext & Variables" /> | **VuContext & Variables** | `VuContextIcon` | `${variable}` | Implemented | Thread-local variable store supporting ${variable} interpolation, protocol extraction, and Rhai context mutation. |
| <img src="./assets/icons/adaptive/sled-storage.svg" width="24" height="24" alt="Sled Embedded Store" /> | **Sled Embedded Store** | `SledStorageIcon` | `sled 0.34` | Implemented | Zero-config embedded Rust key-value store persisting run plans, states, step telemetry, and context snapshots. |

---

## Protocol Executors

Protocol-agnostic Tokio executors spanning HTTP, PostgreSQL, Cassandra, Kafka/EventHub, Rhai scripting, gRPC, and CDC.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/protocol-http.svg" width="24" height="24" alt="HTTP Executor" /> | **HTTP Executor** | `ProtocolHttpIcon` | `protocol: http` | Implemented | reqwest-based HTTP/TLS client supporting GET/POST/PUT/DELETE, JSON serialization, header extraction, and cookies. |
| <img src="./assets/icons/adaptive/protocol-postgres.svg" width="24" height="24" alt="PostgreSQL Executor" /> | **PostgreSQL Executor** | `ProtocolPostgresIcon` | `protocol: postgres` | Implemented | sqlx-based async PostgreSQL executor with parameterized queries, connection pooling, and row value extraction. |
| <img src="./assets/icons/adaptive/protocol-cassandra.svg" width="24" height="24" alt="Cassandra Executor" /> | **Cassandra Executor** | `ProtocolCassandraIcon` | `protocol: cassandra` | Implemented | scylla-based CQL driver for distributed wide-column queries, keyspaces, and eventual consistency verification. |
| <img src="./assets/icons/adaptive/protocol-kafka.svg" width="24" height="24" alt="Kafka / EventHub" /> | **Kafka / EventHub** | `ProtocolKafkaIcon` | `protocol: kafka` | Implemented | Pure-Rust rskafka executor for partition-aware topic publishing, event consumption, and message validation. |
| <img src="./assets/icons/adaptive/protocol-rhai.svg" width="24" height="24" alt="Rhai Script Engine" /> | **Rhai Script Engine** | `ProtocolRhaiIcon` | `runtime: rhai` | Implemented | Embedded sandboxed Rust-native scripting engine compiling directly to AST with bidirectional VuContext access. |
| <img src="./assets/icons/adaptive/protocol-grpc.svg" width="24" height="24" alt="gRPC Stream" /> | **gRPC Stream** | `ProtocolGrpcIcon` | `protocol: grpc` | Implemented | Dynamic unary & server-streaming protobuf RPC orchestration (`tonic` + `prost-reflect` + `protox`) with Server Reflection and TLS/mTLS. |
| <img src="./assets/icons/adaptive/protocol-cdc.svg" width="24" height="24" alt="CDC Pipeline Track" /> | **CDC Pipeline Track** | `ProtocolCdcIcon` | `CDC tracking` | Implemented | Change Data Capture verification tracking database writes propagating into downstream event streams and read models. |

---

## Control Flow & Temporal

Directed execution graphs, temporal polling (within), causal branching (on_success/on_failure), loops, async sync, and timeouts.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/control-flow-dag.svg" width="24" height="24" alt="Control Flow DAG" /> | **Control Flow DAG** | `ControlFlowDagIcon` | `scenario DAG` | Implemented | Directed graph of stateful, protocol-agnostic execution tasks supporting non-linear dependencies and branching. |
| <img src="./assets/icons/adaptive/temporal-within.svg" width="24" height="24" alt="Temporal Within" /> | **Temporal Within** | `TemporalWithinIcon` | `within: 5s` | Implemented | First-class temporal assertion (within: 5s) that polls a step repeatedly until conditions converge or deadline expires. |
| <img src="./assets/icons/adaptive/branch-on-success.svg" width="24" height="24" alt="on_success Branch" /> | **on_success Branch** | `BranchOnSuccessIcon` | `on_success:` | Implemented | Causal control flow transition routing execution to a named target step when validation succeeds. |
| <img src="./assets/icons/adaptive/branch-on-failure.svg" width="24" height="24" alt="on_failure Recovery" /> | **on_failure Recovery** | `BranchOnFailureIcon` | `on_failure:` | Implemented | First-class failure routing executing dedicated recovery, alerting, or compensation steps when a check fails. |
| <img src="./assets/icons/adaptive/loop-iterator.svg" width="24" height="24" alt="Loop Semantics" /> | **Loop Semantics** | `LoopIteratorIcon` | `loop: / over:` | Implemented | Fixed count loops (count: 5), collection iteration (over/from), and dynamic count resolution from VuContext. |
| <img src="./assets/icons/adaptive/async-background.svg" width="24" height="24" alt="Async Background" /> | **Async Background** | `AsyncBackgroundIcon` | `async: true` | Implemented | Non-blocking step declaration (async: true) spawning concurrent background Tokio execution alongside main flow. |
| <img src="./assets/icons/adaptive/wait-for-sync.svg" width="24" height="24" alt="wait_for Barrier" /> | **wait_for Barrier** | `WaitForSyncIcon` | `wait_for: [...]` | Implemented | Explicit dependency synchronization barrier pausing downstream execution until listed async tasks complete. |
| <img src="./assets/icons/adaptive/step-timeout.svg" width="24" height="24" alt="Execution Timeout" /> | **Execution Timeout** | `StepTimeoutIcon` | `timeout: 10s` | Implemented | Hard tokio::time::timeout guardrail wrapping individual steps or capping global run duration. |

---

## Mock & Chaos Engineering

Declarative chaos injection, probabilistic error rates, latency simulation, built-in Mock Simulator (:8081), and resilience checks.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/chaos-injection.svg" width="24" height="24" alt="Chaos Injection" /> | **Chaos Injection** | `ChaosInjectionIcon` | `mock.behavior` | Implemented | Declarative chaos engineering embedded directly inside YAML DSL to inject faults and test hypothesis boundaries. |
| <img src="./assets/icons/adaptive/error-rate.svg" width="24" height="24" alt="Probabilistic Error Rate" /> | **Probabilistic Error Rate** | `ErrorRateIcon` | `error_rate: 0.1` | Implemented | Configurable probabilistic failure injection (e.g. error_rate: 0.1 returning 503) to stress retry recovery paths. |
| <img src="./assets/icons/adaptive/latency-delay.svg" width="24" height="24" alt="Simulated Latency" /> | **Simulated Latency** | `LatencyDelayIcon` | `latency.fixed` | Implemented | Injected fixed or jittered network delay (latency.fixed: 200ms) for boundary discovery and SLA stress tests. |
| <img src="./assets/icons/adaptive/mock-simulator.svg" width="24" height="24" alt="Mock Simulator (:8081)" /> | **Mock Simulator (:8081)** | `MockSimulatorIcon` | `Simulator :8081` | Implemented | Built-in mock HTTP simulator server on port 8081 enabling zero-dependency isolated scenario testing. |
| <img src="./assets/icons/adaptive/mock-strategy.svg" width="24" height="24" alt="Mock Strategy Mode" /> | **Mock Strategy Mode** | `MockStrategyIcon` | `auto | disabled | required` | Implemented | Global or step-level mock override switchboard controlling auto, disabled, or required mock execution. |
| <img src="./assets/icons/adaptive/resilience-check.svg" width="24" height="24" alt="Resilience Validation" /> | **Resilience Validation** | `ResilienceCheckIcon` | `Resilience` | Implemented | Verifies that retry logic, circuit breakers, and on_failure recovery flows succeed under active chaos. |

---

## AI Agent & Closed Loop

Autonomous verification loops, machine-readable YAML/JSON I/O, context_before/after diffs, MCP tooling, and failure insights.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/agent-closed-loop.svg" width="24" height="24" alt="Agent Closed Loop" /> | **Agent Closed Loop** | `AgentClosedLoopIcon` | `Agent Loop` | Implemented | Autonomous write -> submit -> telemetry -> diagnose -> fix verification loop closing the gap for AI coding agents. |
| <img src="./assets/icons/adaptive/ai-agent.svg" width="24" height="24" alt="AI Coding Agent" /> | **AI Coding Agent** | `AiAgentIcon` | `Primary User #1` | Implemented | First-class autonomous user persona generating YAML test plans, querying results, and patching distributed systems. |
| <img src="./assets/icons/adaptive/context-diff.svg" width="24" height="24" alt="Context Snapshot Diff" /> | **Context Snapshot Diff** | `ContextDiffIcon` | `context_before / after` | Implemented | Structured comparison of context_before and context_after variable snapshots for deterministic root-cause analysis. |
| <img src="./assets/icons/adaptive/machine-io.svg" width="24" height="24" alt="Machine-Readable I/O" /> | **Machine-Readable I/O** | `MachineIoIcon` | `YAML -> JSON` | Implemented | Programmatic contract pairing declarative YAML plans in with structured, causally-rich JSON telemetry out. |
| <img src="./assets/icons/adaptive/mcp-tooling.svg" width="24" height="24" alt="MCP Integration" /> | **MCP Integration** | `McpToolingIcon` | `MCP Server` | Implemented | Model Context Protocol (`sse` & `stdio`) server exposing atlasuri test submission, validation, and failure diagnostics directly to AI IDEs. |
| <img src="./assets/icons/adaptive/insight-engine.svg" width="24" height="24" alt="Causal Insight Engine" /> | **Causal Insight Engine** | `InsightEngineIcon` | `Insight Engine` | Planned | Automated failure analysis correlating multi-step latency spikes, 503 cascades, and root-cause code locations. |

---

## Telemetry & Load Metrics

Step-level telemetry traces, latency percentiles, RPS throughput, ramp-up scaling, track_metric, Prometheus export, and validation rules.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/step-telemetry.svg" width="24" height="24" alt="Step Telemetry Trace" /> | **Step Telemetry Trace** | `StepTelemetryIcon` | `telemetry` | Implemented | Per-step execution record capturing latency_ms, status, retry_attempt, UTC timestamp, and context transitions. |
| <img src="./assets/icons/adaptive/latency-percentile.svg" width="24" height="24" alt="Latency Percentiles" /> | **Latency Percentiles** | `LatencyPercentileIcon` | `p50 / p95 / p99` | Implemented | Distribution histogram tracking min, mean, p50, p95, p99, and max response latency across protocols. |
| <img src="./assets/icons/adaptive/throughput-rps.svg" width="24" height="24" alt="Throughput (RPS)" /> | **Throughput (RPS)** | `ThroughputRpsIcon` | `RPS` | Implemented | Steps-per-second throughput meter aggregated across virtual user runs and surfaced in CLI, REST, MCP, and Admin UI. |
| <img src="./assets/icons/adaptive/ramp-up-load.svg" width="24" height="24" alt="VU Ramp-Up Profile" /> | **VU Ramp-Up Profile** | `RampUpLoadIcon` | `ramp_up` | Implemented | Configurable virtual user scaling (`linear`, `step`, `normal_distribution`) pacing load across test duration. |
| <img src="./assets/icons/adaptive/track-metric.svg" width="24" height="24" alt="track_metric Counter" /> | **track_metric Counter** | `TrackMetricIcon` | `track_metric` | Implemented | Custom domain business metric collection with dimensions and global `validation.business_rules` evaluation. |
| <img src="./assets/icons/adaptive/prometheus-export.svg" width="24" height="24" alt="Prometheus Export" /> | **Prometheus Export** | `PrometheusExportIcon` | `Prometheus / Grafana` | Planned | Real-time telemetry push and scrape integration for Prometheus and Grafana observability stacks. |
| <img src="./assets/icons/adaptive/status-verify.svg" width="24" height="24" alt="Validation Assertion" /> | **Validation Assertion** | `StatusVerifyIcon` | `validate:` | Implemented | Boolean rule evaluation for step validate: blocks and global end-of-run quality gates. |

---

## Infrastructure & Extensibility

Actix-web REST API, atlasuri-client CLI, distributed workers, subflow modules, Rust trait plugins, CRON scheduling, and traffic replay.

| Icon | Name | React Component | DSL / Tech | Phase | Description |
| :---: | :--- | :--- | :--- | :--- | :--- |
| <img src="./assets/icons/adaptive/admin-api.svg" width="24" height="24" alt="Admin REST API (:8080)" /> | **Admin REST API (:8080)** | `AdminApiIcon` | `actix-web :8080` | Implemented | High-performance Actix-web REST server exposing /api/v1/tests/run, run listings, status, and step results. |
| <img src="./assets/icons/adaptive/atlasuri-client-cli.svg" width="24" height="24" alt="atlasuri-client CLI" /> | **atlasuri-client CLI** | `AtlasuriCliIcon` | `atlasuri-client run` | Implemented | Clap-powered command-line tool for submitting YAML plans, inspecting run status, and listing executions. |
| <img src="./assets/icons/adaptive/distributed-workers.svg" width="24" height="24" alt="Distributed Workers" /> | **Distributed Workers** | `DistributedWorkersIcon` | `Cluster Workers` | Planned | Manager-worker cluster architecture scaling multi-machine load generation across nodes. |
| <img src="./assets/icons/adaptive/subflow-module.svg" width="24" height="24" alt="Subflow Module" /> | **Subflow Module** | `SubflowModuleIcon` | `subflow / extends` | Planned | Reusable composable test fragments with typed inputs, outputs, and inheritance overrides. |
| <img src="./assets/icons/adaptive/plugin-trait.svg" width="24" height="24" alt="Rust Trait Plugin" /> | **Rust Trait Plugin** | `PluginTraitIcon` | `Trait / WASM` | Planned | Rust trait and WASM extension interface for custom protocols, validators, and synthetic data generators. |
| <img src="./assets/icons/adaptive/scheduled-cron.svg" width="24" height="24" alt="Scheduled Mode (CRON)" /> | **Scheduled Mode (CRON)** | `ScheduledCronIcon` | `mode: scheduled` | Planned | CRON-based recurring execution schedules for continuous synthetic validation and SLA monitoring. |
| <img src="./assets/icons/adaptive/replay-traffic.svg" width="24" height="24" alt="Run & Traffic Replay" /> | **Run & Traffic Replay** | `ReplayTrafficIcon` | `POST /replay` | Implemented (Run Replay) | Single and batch historical Run Replay with overrides and lineage tracking in Admin UI (`ui/`); production traffic capture replay planned. |
