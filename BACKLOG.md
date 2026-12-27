# atlasuri Product Backlog

## Index

### Open

*(No open backlog items.)*

### Partially completed

- [15. Async Observation & Additional Protocols — PARTIALLY COMPLETED (Kafka Observe & gRPC Unary/Server-Streaming Completed)](#15-async-observation-additional-protocols-partially-completed-kafka-observe-grpc-unaryserver-streaming-completed)
- [16. Security, Auth, API Pagination & Sled Retention — COMPLETED (API/MCP Auth, Pagination, Retention & Prometheus `/metrics`; Admin UI SSO Login Deferred)](#16-security-auth-api-pagination-sled-retention-completed-apimcp-auth-pagination-retention-prometheus-metrics-admin-ui-sso-login-deferred)
- [43. Bug: Event Hubs `azure_entra: workload_identity` (`OAUTHBEARER`) Times Out in `kafka_client.rs`](#43-bug-event-hubs-azure_entra-workload_identity-oauthbearer-times-out-in-kafka_clientrs)

### Deferred

- [17. Packaging & Developer Experience](#17-packaging-developer-experience)
- [28. Time-Series Graphs for Load Tests in Admin UI — DEFERRED](#28-time-series-graphs-for-load-tests-in-admin-ui-deferred)
- [35. Geometric / Exponential Skip Reservoir Sampling for Streaming Feeds — DEFERRED](#35-geometric-exponential-skip-reservoir-sampling-for-streaming-feeds-deferred)
- [45. Declarative Run-Level Error Budget / SLA (`config.sla`)](#45-declarative-run-level-error-budget-sla-configsla)
- [63. Unified Validation, `UnknownFields` Enforcement, and Hot-Reload Runtime Contract (PR 4)](#63-unified-validation-unknownfields-enforcement-and-hot-reload-runtime-contract-pr-4)

### Completed

- [79. Elastic Worker Autoscaling (KEDA/Prometheus, Scale Webhook & Local Podman Provisioner) — COMPLETED](#79-elastic-worker-autoscaling-kedaprometheus-scale-webhook-local-podman-provisioner--completed)
- [78. Dynamic Worker Rebalancing & Resilient Shard Failover (Functional + Load) — COMPLETED](#78-dynamic-worker-rebalancing--resilient-shard-failover-functional--load--completed)
- [77. Decoupled Distributed Adaptive Control-Loop Timer & Smooth RPS Aggregation — COMPLETED](#77-decoupled-distributed-adaptive-control-loop-timer--smooth-rps-aggregation--completed)
- [48. Add `config.grpc.preserve_proto_field_names` Option for gRPC JSON Responses — COMPLETED](#48-add-configgrpcpreserve_proto_field_names-option-for-grpc-json-responses--completed)
- [29. MCP Dataset Upload Tool (`upload_data_source`, `update_data_source`, `delete_data_source`) — COMPLETED](#29-mcp-dataset-upload-tool-upload_data_source-update_data_source-delete_data_source-completed)
- [59. Profiling with `hotpath-rs` + Prometheus/Grafana Dashboard — COMPLETED](#59-profiling-with-hotpath-rs--prometheusgrafana-dashboard--completed)
- [66. Accurate Circuit Breaker Status and VU Display — COMPLETED](#66-accurate-circuit-breaker-status-and-vu-display--completed)
- [67A. Full Write & Mutation Support for LDAP — COMPLETED](#67a-full-write-mutation-support-for-ldap--completed)
- [67B. Full Write & Mutation Support for PostgreSQL — COMPLETED](#67b-full-write-mutation-support-for-postgresql--completed)
- [67C. Full Write & Mutation Support for Cassandra — COMPLETED](#67c-full-write-mutation-support-for-cassandra)

- [1. Run-Level Wall-Clock Duration & Lifecycle Timestamps — COMPLETED](#1-run-level-wall-clock-duration-lifecycle-timestamps-completed)
- [2. Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage) — COMPLETED](#2-per-run-resource-utilization-stats-cpu-memory-network-storage-completed)
- [3. Real Per-VU Progress & Operational Breakdown — COMPLETED](#3-real-per-vu-progress-operational-breakdown-completed)
- [4. Run-Level Throughput & Latency Summary Card in Admin UI — COMPLETED](#4-run-level-throughput-latency-summary-card-in-admin-ui-completed)
- [5. Duration-Based VU Looping & Ramp-Up Pacing — COMPLETED](#5-duration-based-vu-looping-ramp-up-pacing-completed)
- [6. Strict YAML Unknown-Key Warnings — COMPLETED](#6-strict-yaml-unknown-key-warnings-completed)
- [7. Data Sources (`csv`, `json`, `database`) & Initial Variable Seeding — COMPLETED](#7-data-sources-csv-json-database-initial-variable-seeding-completed)
- [8. End-of-Run Business Rules (`validation.business_rules`) & `track_metric` — COMPLETED](#8-end-of-run-business-rules-validationbusiness_rules-track_metric-completed)
- [9. Typed Context Values or Rhai Type Helpers — COMPLETED](#9-typed-context-values-or-rhai-type-helpers-completed)
- [10. Configurable Non-2xx Handling (`extract` & `validate` on 4xx/5xx) — COMPLETED](#10-configurable-non-2xx-handling-extract-validate-on-4xx5xx-completed)
- [11. Strict Unresolved-Variable Mode — COMPLETED](#11-strict-unresolved-variable-mode-completed)
- [12. Comprehensive Test Matrix Expansion (`TESTING_GUIDELINES.md`) — COMPLETED](#12-comprehensive-test-matrix-expansion-testing_guidelinesmd-completed)
- [13. Compound `validate` Expressions (`&&`, `||`, Regex, and `null` Assertions) — COMPLETED](#13-compound-validate-expressions-regex-and-null-assertions-completed)
- [14. Non-Blocking `delay` & Conditional `poll` (`until`) Steps — COMPLETED](#14-non-blocking-delay-conditional-poll-until-steps-completed)
- [18. Headerless CSV Data Sources — COMPLETED](#18-headerless-csv-data-sources-completed)
- [19. Admin UI Run Replay — COMPLETED](#19-admin-ui-run-replay-completed)
- [20. Table of Contents for eDSL Specification — COMPLETED](#20-table-of-contents-for-edsl-specification-completed)
- [21. Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation — COMPLETED](#21-iteration-controls-data-source-exhaustion-loop-failure-continuation-completed)
- [22. Centralized Named Auth, Certificate & Connection Profiles — COMPLETED](#22-centralized-named-auth-certificate-connection-profiles-completed)
- [23. Managed Test Cases, Suites & Scheduled Execution — COMPLETED](#23-managed-test-cases-suites-scheduled-execution-completed)
- [24. Namespaced Scoped Global Variables (`ProfileKind::Variables`) — COMPLETED](#24-namespaced-scoped-global-variables-profilekindvariables-completed)
- [25. In-Process Continuous & On-Demand Profiling (Manager & Worker) — COMPLETED](#25-in-process-continuous-on-demand-profiling-manager-worker-completed)
- [26. Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability — COMPLETED](#26-memory-mapped-data_sources-ha-leasing-pluggable-blob-store-mcp-discovery-grafana-observability-completed)
- [27. Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage) — COMPLETED](#27-live-in-run-telemetry-test-run-progress-run-duration-throughputlatency-resource-usage-completed)
- [30. Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed` — COMPLETED](#30-bug-runinspector-does-not-re-fetch-summary-when-a-run-transitions-from-running-to-completed-completed)
- [31. Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI — COMPLETED](#31-runtime-editable-server-concurrency-limits-max_active_vus-max_concurrent_runs-in-admin-ui-completed)
- [32. Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP) — COMPLETED](#32-standardized-run-test-case-suite-comparison-with-ai-generated-inferences-admin-ui-rest-mcp-completed)
- [33. Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE) — COMPLETED](#33-zero-memory-shuffling-with-small-domain-feistel-bijections-cycle-walking-fpe-completed)
- [34. Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar) — COMPLETED](#34-elias-fano-quasi-succinct-byte-offset-index-for-mappeddatasource-on-disk-sidecar-completed)
- [36. Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI — COMPLETED](#36-readable-deduplicated-run-failure-summary-passfail-breakdown-in-admin-ui-completed)
- [37. Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `atlasuri server` (LDAP / `RunManager`) — COMPLETED](#37-bug-can-call-blocking-only-when-running-on-the-multi-threaded-runtime-panic-in-atlasuri-server-ldap-runmanager-completed)
- [38. Poll Timeout and Run Limit Diagnostics — COMPLETED](#38-poll-timeout-and-run-limit-diagnostics-completed)
- [39. Admin UI Page Titles, Tables, Cards & Theme Styling — COMPLETED](#39-admin-ui-page-titles-tables-cards-theme-styling-completed)
- [40. Add TLS Support for Cassandra & Cosmos DB](#40-add-tls-support-for-cassandra-cosmos-db)
- [41. Bug: Dashboard Unified Storage Card Displays `SQLite` When `storage_backend` is `PostgreSQL`](#41-bug-dashboard-unified-storage-card-displays-sqlite-when-storage_backend-is-postgresql)
- [42. Admin UI Typography, Font Hierarchy & Contrast Improvements on Cluster Stats](#42-admin-ui-typography-font-hierarchy-contrast-improvements-on-cluster-stats)
- [44. Support Custom `ca_cert` from `tls_profile` in `ldap.rs`](#44-support-custom-ca_cert-from-tls_profile-in-ldaprs)
- [46. Compile-Time Warning When `mode: observe` Is Used in a Load Test](#46-compile-time-warning-when-mode-observe-is-used-in-a-load-test)
- [47. Expose Read-Only Built-In VU & Run Metadata (`${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, `${$env}`)](#47-expose-read-only-built-in-vu-run-metadata-vuid-vuiteration-runid-env)
- [49. Add Explicit Schema Typo Hint for `step_timeout` on Steps + Cookbook Example](#49-add-explicit-schema-typo-hint-for-step_timeout-on-steps-cookbook-example)
- [50. First-Class Step Pacing (`think_time`) Excluded from Wire Metrics](#50-first-class-step-pacing-think_time-excluded-from-wire-metrics)
- [51. Treat `delay: 0ms` / `0s` as a Valid No-Op — COMPLETED](#51-treat-delay-0ms-0s-as-a-valid-no-op-completed)
- [52. Add Unified Protocol-Agnostic `response.ok` Boolean — COMPLETED](#52-add-unified-protocol-agnostic-responseok-boolean-completed)
- [53. Compile-Time Error & Hint When `body:` Is Used on `grpc` Steps — COMPLETED](#53-compile-time-error-hint-when-body-is-used-on-grpc-steps-completed)
- [54. Standardize Protocol Naming (`postgres` & `https` Alias in `ConnectionProfile`) — COMPLETED](#54-standardize-protocol-naming-postgres-https-alias-in-connectionprofile-completed)
- [55. Sort Online Managers and Workers First in Cluster Topology UI — COMPLETED](#55-sort-online-managers-and-workers-first-in-cluster-topology-ui-completed)
- [56. Graceful `SIGTERM` Node Deregistration for Sub-Second Rolling Updates — COMPLETED](#56-graceful-sigterm-node-deregistration-for-sub-second-rolling-updates-completed)
- [57. Default Worker-Shared `reqwest::Client` Pool for HTTP Steps — COMPLETED](#57-default-worker-shared-reqwestclient-pool-for-http-steps-completed)
- [58. Configurable PostgreSQL Storage Pool Size (`--db-max-connections` / `ATLASURI_DB_MAX_CONNECTIONS`) — COMPLETED](#58-configurable-postgresql-storage-pool-size---db-max-connections-atlasuri_db_max_connections-completed)
- [68. Azure Cosmos DB NoSQL Protocol Connector (Read & Write) — COMPLETED](#68-azure-cosmos-db-nosql-protocol-connector-read-write)
- [69. Apache Solr Protocol Connector (Read & Write) — COMPLETED](#69-apache-solr-protocol-connector-read-write)
- [60. Unified `ConnectorError` Taxonomy, Cancellable Retry Backoff & Circuit-Breaker Classification (PR 1) — COMPLETED](#60-unified-connectorerror-taxonomy-cancellable-retry-backoff-circuit-breaker-classification-pr-1-completed)
- [61. `SecretString` Wrapper, `EnforceSecret` Policy & Centralized Redaction Gate (PR 2) — COMPLETED](#61-secretstring-wrapper-enforcesecret-policy-centralized-redaction-gate-pr-2-completed)
- [62. Shared TLS/OAuth Builders, Typed `PoolKey`, and Bounded Pool Lifecycle (PR 3)](#62-shared-tlsoauth-builders-typed-poolkey-and-bounded-pool-lifecycle-pr-3)
- [64. Live Pre-Flight Connectivity & Auth Probe (`atlasuri validate --probe` / `validate_dsl`) (PR 5)](#64-live-pre-flight-connectivity-auth-probe-atlasuri-validate---probe-validate_dsl-pr-5)
- [65. Admin UI Minor Polish: Recorded Failures Layout & Search Input Accessibility](#65-admin-ui-minor-polish-recorded-failures-layout-search-input-accessibility)
- [39b. Left-Hand Navigation Menu Reorganization](#39b-left-hand-navigation-menu-reorganization)
- [71. Admin UI Tabbed Settings Modal (Theme, Relative Font Scale & Typography)](#71-admin-ui-tabbed-settings-modal-theme-relative-font-scale-typography)
- [72. Retain Last Selected UI Options & Environment State](#72-retain-last-selected-ui-options-environment-state)
- [73. Delete / Remove Environment in Profiles & Connections](#73-delete-remove-environment-in-profiles-connections)
- [74. Test Case Run Parameter Prompt (Path, Query, Header & Remembered Values)](#74-test-case-run-parameter-prompt-path-query-header-remembered-values)
- [75. Replay Dialog: Pre-Listed Variables, Auto-Fit Sizing & Body Override](#75-replay-dialog-pre-listed-variables-auto-fit-sizing-body-override)
- [76. Replay Dialog: HTTPie-Style Live Request Editor (`Params`, `Headers`, `Auth`, `Body`, `Variables`) & Visible Current Config — COMPLETED](#76-replay-dialog-httpie-style-live-request-editor-params-headers-auth-body-variables-visible-current-config-completed)
- [70. OLAP Arrow Flight & FlightSQL Connector (Read, Write & Data Source) — COMPLETED](#70-olap-arrow-flight-flightsql-connector-read-write-data-source)

## Open

*(No open items.)*

---

### 59. Profiling with `hotpath-rs` + Prometheus/Grafana Dashboard — COMPLETED
- **Observed:** In `v0.4.7` container images, `/debug/pprof/heap?format=stats` returned `heap_profiler_compiled: false`.
- **Implemented (`hotpath v0.34.0`):**
  - Added opt-in features `hotpath`, `hotpath-alloc`, `hotpath-prometheus`, and `[profile.hotpath]` in `Cargo.toml` (with `tokio`, `sqlx`, and dev-dep `criterion-0-5`).
  - Wrapped the global allocator in `src/main.rs` with `hotpath::CountingAllocator` (preserving `tikv_jemallocator::Jemalloc` under `profiling-heap`), initialized `HotpathGuardBuilder` (with `Format::None` for stdio MCP and `Validate`), and started `hotpath::tokio_runtime!()`.
  - Wired `hotpath::sqlx_tracing_layer()` into `src/telemetry.rs` with per-layer `EnvFilter` so `sqlx::query` events are captured regardless of `RUST_LOG`.
  - Instrumented core functions and locks across DSL, compiler, engine, pools, protocol executors, Feistel/Elias-Fano, storage, metrics, admin, scheduler, topology, and profiles, and converted both Criterion benchmarks (`benches/feistel_schedule_bench.rs`, `benches/elias_fano_index_bench.rs`) to `hotpath::criterion`.
  - Added local Podman Prometheus/Grafana stack (`scripts/start-hotpath-grafana.sh`, `deploy/grafana/prometheus-local.yml`, `deploy/grafana/hotpath-dashboard.json` with `31/32` live non-empty queries and `0` errors).
- **Remaining (optional):** Publish an optional `-profiling` container image tag with `profiling-heap` / `hotpath-alloc,hotpath-prometheus` if container-level leak triage is needed without rebuilding.


---

## Partially completed

### 15. Async Observation & Additional Protocols — PARTIALLY COMPLETED (Kafka Observe & gRPC Unary/Server-Streaming Completed)
- **COMPLETED** — Implemented Kafka `mode: observe` (`src/engine/kafka_observe.rs`, `within` temporal assertions, `since:` anchors, `expect:` matching, `max_scan_records`, and `tests/kafka_observe_container_test.rs` covering PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, SSL, mTLS, and OAUTHBEARER).
- Extract full rows (`json.rows`) in `CassandraExecutor`.
- Generic `gRPC` unary & server-streaming (`tonic`, `prost-reflect`, `protox`, Server Reflection, `DescriptorPool` cache, `config.grpc` defaults, TLS/mTLS, `grpc-status-details-bin` decoding) is **COMPLETED**; add client/bidirectional gRPC streaming and `JMS`/`AMQP` protocol executors.

### 16. Security, Auth, API Pagination & Sled Retention — COMPLETED (API/MCP Auth, Pagination, Retention & Prometheus `/metrics`; Admin UI SSO Login Deferred)
- **COMPLETED** — Added opt-in static Bearer tokens (`--auth-token` / `ATLASURI_AUTH_TOKEN`, comma-separated rotation with constant-time `subtle::ConstantTimeEq` matching) and OIDC RS256/ES256 JWT validation (`--oidc-issuer` / `--oidc-audience`, `.well-known/openid-configuration` + cached `jwks_uri` auto-refresh on unknown `kid`) in `src/admin/auth.rs`, enforcing `401 Unauthorized` on REST `/api/*` while keeping `/health`, `/metrics`, and UI assets public, plus an Actix-web streaming auth proxy for MCP SSE (`src/mcp/server.rs`) and Bearer token forwarding across CLI `atlasuri profiles`, `atlasuri mcp`, and `atlasuri-client`.
- **COMPLETED** — Added newest-first pagination and filtering (`limit`, `offset`, `namespace`, `state`, `env`) to `GET /api/v1/tests/runs` (keeping unparameterized bare calls backwards-compatible as `Vec<String>`) and MCP `list_runs`, plus Sled retention (`--retention-ttl`, default `30d`, `--retention-max-runs`, `--retention-sweep-interval`, background Tokio sweeper, `POST /api/v1/admin/retention/prune`, active `Submitted`/`Running` run protection, and strict `plan:`/`run:` key isolation preserving `profile:*` keys) in `src/engine/storage/sled_store.rs`.
- **COMPLETED** — Rebuilt the Admin UI in `ui/` using React 19, TypeScript, Vite, Tailwind CSS v4, `shadcn/ui`, Recharts, and `js-yaml` with zero external CDN dependencies, embedded into the `atlasuri` binary via `rust-embed` (`ui/dist/`).
- **COMPLETED** — Exposed `GET /metrics` in Prometheus `0.0.4` text exposition format (`src/admin/metrics.rs`) tracking `atlasuri_active_runs`, `atlasuri_active_vus`, `atlasuri_max_concurrent_runs`, `atlasuri_max_active_vus`, `atlasuri_runs_total{state,namespace,env}`, `atlasuri_steps_total{protocol,status,namespace,env}`, `atlasuri_step_duration_seconds`, `atlasuri_http_requests_total{route,status}`, `atlasuri_sled_runs_stored`, `atlasuri_retention_pruned_runs_total`, and `atlasuri_process_*` resource gauges without high-cardinality `run_id` labels.
- *Open follow-up:* Admin UI SSO / OIDC login flow (`ui/` browser sign-in gate).

### 43. Bug: Event Hubs `azure_entra: workload_identity` (`OAUTHBEARER`) Times Out in `kafka_client.rs`
- **Observed:** On AKS with Workload Identity env vars (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE`) injected into Worker pods, `protocol: eventhub` with `azure_entra: { credential: "workload_identity" }` timed out at 10s/30s on `FutureProducer::send`, whereas `connection_string` (`SASL_SSL` / `PLAIN`) succeeded in 259ms.
- **Status:** Token preflight and explicit workload identity errors are implemented. Simulated token exchange tests pass.
- **Remaining validation:** Run the fix on AKS with Event Hubs and a federated identity.

---

## Deferred

### 17. Packaging & Developer Experience
- Add an in-browser YAML editor (`Validate` + `Run Now`) and report export (`JSON` / `JUnit`) to the `shadcn/ui` Admin UI (`ui/`).
- Publish `atlasuri` to `crates.io` (`cargo install atlasuri`).
- Add `x86_64-apple-darwin` cross-compiled binary target on `ubuntu-latest` or `macos-latest` so Intel Macs also get pre-built Homebrew binaries.

### 28. Time-Series Graphs for Load Tests in Admin UI — DEFERRED
- Deferred: Grafana dashboards already cover graphs (`deploy/grafana/atlasuri-dashboard.json`). Do not build Admin UI charts for now.
- Item 27 adds the progress gauges to Prometheus, so Grafana can show them.

### 35. Geometric / Exponential Skip Reservoir Sampling for Streaming Feeds — DEFERRED
- **Status:** DEFERRED. Do not implement now. Do items 33 and 34 first.
- **Academic basis:** Vitter, *Random Sampling with a Reservoir* (Algorithm Z), and Jayaram et al., *Weighted Reservoir Sampling from Distributed Streams* (PODS / arXiv:1904.04126).
- **Technique:** To sample `k` items from a very large or unknown-size stream of `N` items, draw skip lengths from a geometric/exponential distribution. This skips many records at a time in `O(k · log(N/k))` random draws, not one random draw per row (`O(N)`).
- **Future application in `atlasuri`:**
  - Streaming mode for files with 100M+ rows (for example, 50 GB) and for feeds read directly from S3/HTTP object storage without a full local download. Extract the `sample_size` rows in a single pass, without a full-file index.
  - Weighted workload sampling (for example, 80% "read" rows and 20% "checkout" rows) without building the full dataset.
- **Conditions to start this item:** datasets larger than `ATLASURI_MAX_FEED_BYTES` (default `2 GiB`), a requirement to stream from object storage with no local disk or PVC, or a requirement for weighted row selection.
- **Notes for the future design:**
  - Deterministic HA: the same `seed` over the same immutable object (same SHA-256) must give the same sample. Persist the sampled offsets (an Elias-Fano index of `k` offsets, item 34) after the first pass, so failover does not repeat the stream read.
  - A single pass still reads the stream bytes. The skips save random draws and parsing work, not network transfer, unless the source supports HTTP range reads.

### 45. Declarative Run-Level Error Budget / SLA (`config.sla`)
- **Problem:** Atlasuri currently marks any run as `Failed` if even a single unrecovered step fails. During the Azure Phase 13 3-minute soak (`6cb363c8`), `2,753,582 / 2,753,584` steps passed (`99.99993%`) and only `2` steps hit a 10s timeout (`0.00007%` error rate), yet the run was marked `Failed`.
- **Goal:** Add an optional `config.sla` block (for example `max_error_rate: 0.001`, `max_p99_ms: 250`, `min_throughput_rps`) and allow `validation.business_rules` to govern terminal `Completed` vs `Failed` status when transient step errors stay within SLA, while still recording individual `failure_groups` for triage.

### 63. Unified Validation, `UnknownFields` Enforcement, and Hot-Reload Runtime Contract (PR 4)
- **Deferred:** Further work is postponed.
- **Partially implemented:** CLI, REST, and MCP share validation diagnostics. Schema keys derive from Serde fields. Unimplemented fields produce warnings. Startup checks retention and telemetry environment values.
- **Remaining:** Define and enforce the live runtime options contract. Step timeout, retry, and rate-limit changes do not yet hot-reload into active runs.
- **Context & Gap:**
  - `src/main.rs` (`validate_with_registry` vs default `atlasuri validate`) and `src/mcp/server.rs` (`McpBackend::Embedded::validate_dsl` vs `validate_dsl_payload`) run 3 divergent validation paths; default `atlasuri validate` discards `validate_profile_references_with_vars` errors and drops structured `unknown_keys` on parse failure.
  - `src/dsl/schema_check.rs` relies on hand-maintained `const *_KEYS` allowlists (`InlineStepBody` covers only 21 of 52 `Step` fields), and both parser and schema checker silently accept unimplemented AST fields (`config.mode`, `config.source`, `config.speed`, `config.cron`, `Step.runtime`, `Step.transform`, `TestPlan.functions`, `TestPlan.base`, `TestPlan.extends`).
  - `StorageConfig::default` (`src/engine/config.rs`) silently falls back to defaults on invalid `ATLASURI_RETENTION_*` and `ATLASURI_LIVE_STATS_INTERVAL` env vars.
- **Goal:**
  - Unify CLI and MCP validation into a single `validate_plan_full(...)` pipeline with consistent `unknown_keys`, global variable, and profile-reference diagnostics.
  - Replace manual key allowlists with serde `#[serde(flatten)]` `UnknownFields` capture + CI drift tests (mirroring RisingWave's `with_options.rs` / `lib.rs` `expect_file!` pattern), and emit explicit warnings/errors for unimplemented AST fields (syncing `[PLANNED / NOT YET IMPLEMENTED]` tags in `DSL_SPECIFICATION.md`).
  - Introduce a `ValidatedOptions` / `HOT_RELOADABLE_FIELDS` contract separating immutable connection-pool keys from dynamically mutable runtime fields (`timeout`, `retry`, `rate_limit`), and enforce strict startup parsing on retention and live-stats env vars.

## Completed

### 1. Run-Level Wall-Clock Duration & Lifecycle Timestamps — COMPLETED
- Recorded `started_at`, `completed_at`, and `elapsed_ms` in `RunOperationalStats` / `SledStore` (`run:<id>:meta`), exposed via `GET /api/v1/tests/runs/{run_id}`, `GET /api/v1/tests/runs/{run_id}/summary`, `atlasuri run`, MCP `get_run_results`, and rendered in the Admin UI Run Duration card.

### 2. Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage) — COMPLETED
- Added background `sysinfo` `ResourceSampler` (`ATLASURI_RESOURCE_SAMPLE_MS`, default 1s) tracking `avg_cpu_pct`, `peak_cpu_pct`, `avg_rss_mb`, `peak_rss_mb`, `net_rx_bytes`, `net_tx_bytes`, and `samples`, rendered in the Admin UI Resource Usage card.

### 3. Real Per-VU Progress & Operational Breakdown — COMPLETED
- Tracked per-VU `VuStats` (`vu_id`, `state`, `started_at`, `completed_at`, `elapsed_ms`, `steps_passed`, `steps_failed`, `avg_latency_ms`) and rendered proportional pass/fail progress bars, duration, step counts, and avg latency in the VU Instances table.

### 4. Run-Level Throughput & Latency Summary Card in Admin UI — COMPLETED
- Added `throughput_steps_per_sec` to `RunSummary` (`summarize_results_with_meta`), fetched `/summary` from `loadRunDetailsData`, and rendered Throughput, Total/Passed/Failed/Unrecovered counts, Error Rate, and `min/avg/p50/p95/p99/max` latency in the Admin UI Run Inspector.

---

### 5. Duration-Based VU Looping & Ramp-Up Pacing — COMPLETED
- Separated `config.duration` (`run_duration_ms`) from `config.timeout` (`timeout_ms`, auto-extended when omitted for duration/ramp-up runs), rejecting invalid/zero values, `virtual_users == 0`, and `timeout < ramp_up + duration`.
- Added steady-state VU iteration looping until `ramp_up + duration` with immediate mid-iteration stop on duration expiry, continue-on-unrecovered-failure load semantics, per-iteration `ResettableCookieJar` / `VuContext` variable reset (keeping TCP/protocol pools warm), and `iter:{}`-scoped Sled result keys.
- Implemented `linear`, `step`, and `normal_distribution` VU startup pacing in `RunManager::execute` with cancellation-aware ramp-up wait and `failures_only` default `trace_mode` when `duration` is set.

### 6. Strict YAML Unknown-Key Warnings — COMPLETED
- Added recursive YAML schema key validation and Levenshtein typo suggestions in `src/dsl/schema_check.rs` (handling YAML anchors/`<<` merges while allowing `x-` extension keys and arbitrary user-data maps such as `headers`, `params`, `body`, `extract`, `metadata`, `with`, `fields`, `dimensions`, `mock.response.*`, and JSON schemas).
- Enforced strict unknown-key rejection across `TestPlan::from_yaml_str`, `ModuleDefinition::from_yaml_str`, CLI `atlasuri validate`/`atlasuri run`, REST `POST /api/v1/tests/run`, and MCP `validate_dsl`/`run_test`, returning structured `unknown_keys` diagnostics with suggestions.

### 7. Data Sources (`csv`, `json`, `database`) & Initial Variable Seeding — COMPLETED
- Implemented `DataSourceRegistry` in `src/engine/data_source.rs` loading RFC-4180 CSV, JSON/NDJSON, Postgres SQL queries, and `faker` generators (including `from_source(source.col)` referential integrity) with `sequential`, `random`, and `shuffle` wrap-around sampling per VU iteration.
- Added compile-time validation in `Compiler::compile`, fail-loud pre-launch handling in `RunManager::execute` (`RunState::Failed`), namespaced `<source>.<col>` + `<source>` seeding in `VuWorker`, and recursive JSON secret redaction in `redact_map` so Admin UI `Initial VU Variables` renders safely.

### 8. End-of-Run Business Rules (`validation.business_rules`) & `track_metric` — COMPLETED
- Evaluated step-level `track_metric` (`evaluate_track_metric` supporting boolean assertions, numeric paths/interpolations, `request.body.*`/`context.*`/`json.*` dimensions with secret redaction) and persisted `TrackedMetricSample` in `StepResult`.
- Aggregated `RunSummary.custom_metrics` (with per-dimension `by_dimension` breakdowns) and evaluated `validation.business_rules` via sandboxed Rhai (`operator` support `>=`/`<=`/`>`/`<`/`==`/`!=` + boolean-only expressions, smart boolean-rate vs numeric-sum defaults, and duration SLA gating) across `RunManager`, CLI, REST API, and Admin UI.

### 9. Typed Context Values or Rhai Type Helpers — COMPLETED
- Added lossless `typed_values: HashMap<String, serde_json::Value>` alongside `variables` in `VuContext` (`set_typed`, `resolve_typed_expression`, `interpolate_json_value`), updating `extract`, `loop` items, `data_sources`, `parallel` branch merges, HTTP/Kafka JSON bodies, and gRPC Protobuf payloads while keeping `"00123"` strings uncoerced and escaping embedded strings cleanly.
- Exposed native `typed` map in `ScriptExecutor` alongside backward-compatible `context`, and registered `as_int`, `as_float`, `as_bool`, `as_str`, `as_json`, and idempotent `parse_int`/`parse_float` Rhai helpers.

### 10. Configurable Non-2xx Handling (`extract` & `validate` on 4xx/5xx) — COMPLETED
- Implemented `expected_status`, `fail_on_http_error`, status-aware `validate`, `in [...]` validator operator, always-on `extract` for 4xx/5xx payloads, structured `params`/`query_params`, `retry.retry_on`, and `RunState::Failed` propagation for unrecovered step failures.

### 11. Strict Unresolved-Variable Mode — COMPLETED
- Added opt-in `config.strict_variables` (`false` by default) across the AST, schema validator (`src/dsl/schema_check.rs`), `Compiler`, CLI (`--strict-vars`), REST `POST /api/v1/tests/run` (`strict_variables`), and MCP `run_test` (`strict_variables`).
- Added single-pass `VuContext::interpolate_checked`, `find_unresolved_in_str`, `try_interpolate`, and `find_unresolved_in_json` supporting `$${literal}` escaping and treating defined `""` and JSON `null` values as resolved while failing missing keys, empty `${}`, and invalid generators.
- Enforced fail-fast pre-dispatch strict validation across `data_sources`, `loop.from`/`loop.count`, protocol request fields (including `params` keys/values and active `config.grpc`/`config.ldap` defaults), `mock`, and post-extraction `validate` / `track_metric` expressions (skipping raw Rhai `script` blocks), blocking wire requests and bypassing retries while still honoring `on_failure` transitions.

### 12. Comprehensive Test Matrix Expansion (`TESTING_GUIDELINES.md`) — COMPLETED
- Removed all 13 orphaned `tests/*.yaml` fixtures after migrating their distinct control-flow, Rhai math/error-routing, `async`/`wait_for`, `within` polling, simulator mock, and multi-protocol scenarios into Rust integration tests, and fixed `HttpExecutor` to avoid emitting duplicate `Content-Type` headers when explicitly overridden.
- Added `tests/matrix_integration_test.rs` covering all 6 layers of `TESTING_GUIDELINES.md`: compiler boundary rejections, `async`/`wait_for` & Rhai error recovery, live HTTP verbs/`302` redirects/`step_timeout`/connection-refused/`HTTP_PROXY`+`NO_PROXY` routing, closed-port Postgres/Kafka/Cassandra failures plus `#[ignore]` live broker tests, 1,000-item loops & `> 1 MB` payloads, malformed-JSON/XML/HTML-502/204/form/binary payloads, multi-VU live cookie isolation, end-to-end secret redaction, and CLI smoke tests.

### 13. Compound `validate` Expressions (`&&`, `||`, Regex, and `null` Assertions) — COMPLETED
- Added `src/engine/validate_expr.rs` using `regex` (`RegexBuilder` with 1 MiB size limit) implementing a recursive-descent parser and evaluator for `||`, `&&`, unary `!`, parentheses `(...)`, `=~`/`!~` (quoted patterns and `/pattern/flags`), `!contains`, `!in`, `!exists`, bare boolean paths, and unquoted `null` assertions (matching both explicit JSON `null` and omitted keys while keeping `exists` key-presence strict).
- Wired compile-time rule syntax and static regex validation into `Compiler::compile` (including nested `parallel` and `loop.do` steps) and fail-loud `Result<bool, String>` evaluation into `VuContext::try_evaluate_boolean_rule` and `VuWorker` (preventing `!` from inverting errors and recognizing `response.status` anywhere inside compound rules).

### 14. Non-Blocking `delay` & Conditional `poll` (`until`) Steps — COMPLETED
- Added `delay` (string duration or structured `duration`/`min`/`max` + additive `jitter`) and `poll` (`interval`, `within`, `max_attempts`, optional `backoff`, `max_interval`, `jitter`, and `until`) AST nodes and strict schema keys in `src/dsl/dsl_parser.rs` and `src/dsl/schema_check.rs`.
- Enforced `100ms` `poll.interval` floor, mandatory `within` + `max_attempts >= 1`, `until` syntax/regex checks, backoff/jitter bounds, and mutual-exclusion rules in `Compiler::compile`.
- Implemented cancellable non-blocking sleeps, transient error/status continuation, fail-fast deterministic strict/syntax errors, and final-result-only Sled persistence in `VuWorker` (`src/engine/worker.rs`).

---

### 18. Headerless CSV Data Sources — COMPLETED
- Added `has_header` (boolean, default `true`) and optional `columns` (`Vec<String>`, `{ name: idx }`, or `{ idx: name }`) to `DataSource` in `src/dsl/dsl_parser.rs` for `source: csv`.
- Implemented positional fallback keys (`col_0`, `col_1`, ...) and strict uniform row-width validation across `src/engine/mapped_data_source.rs`, `src/engine/feed_store.rs`, `src/engine/data_source.rs`, and `DataFeedManifest` gRPC distribution (`proto/atlasuri_cluster.proto`, `src/cluster/worker_agent.rs`).
- Validated `has_header` and `columns` in `src/dsl/schema_check.rs` and `src/engine/data_source.rs`, added `RunManager` + distributed cluster runtime tests (`tests/headerless_csv_and_iterations_test.rs`), added Cookbook Recipe 5.10 (`cookbook/recipes/05_data_sources/10_headerless_csv_columns_and_positional_keys.yaml`), and updated `DSL_SPECIFICATION.md`.

### 19. Admin UI Run Replay — COMPLETED
- Added `run:<id>:yaml` persistence (`SledStore::store_run_yaml` / `get_run_yaml`) across `POST /api/v1/tests/run`, replay, MCP `run_test`, and `atlasuri run`, plus `replayed_from_run_id` lineage across `PlanMetadata`, `RunOperationalStats`, `RunSummary`, and `GET /api/v1/tests/runs/{run_id}` (`replayable` + `replayed_from_run_id`).
- Added single and batch replay endpoints (`POST /api/v1/tests/runs/{run_id}/replay`, `POST /api/runs/{run_id}/replay`, `POST /api/v1/tests/runs/replay`, `POST /api/runs/replay`) with optional `config` and `variables` overrides, `redact_map` secret protection on persisted plans, and explicit failure status codes (`404`, `422`, `400`, `429`, and `207 Multi-Status` for partial batch failures).
- Added single-run `Replay`, multi-select batch `Replay Selected`, `ReplayDialog` overrides, clickable status banner, and parent/child lineage links in `ui/` (`RunsPage.tsx`, `RunInspector.tsx`, `ReplayDialog.tsx`), covered by Vitest and end-to-end `tests/admin_ui_test.rs` runtime tests.

### 20. Table of Contents for eDSL Specification — COMPLETED
- Added a maintained `## Table of Contents` with clickable GitHub-style anchor links and RFC/implementation status markers (`Implemented`, `Partial`, `Planned`) at the top of `DSL_SPECIFICATION.md`, and reordered Section `3.4` (`Mock Resolution Strategy`) into proper sequence after `3.3`.
- Added `test_67_dsl_specification_toc_consistency` in `src/dsl/tests.rs` to verify that every non-fenced heading in `DSL_SPECIFICATION.md` appears in the Table of Contents and all anchor links resolve without drift.

### 21. Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation — COMPLETED
- Added `config.iterations` (`integer >= 1` or `"until_eof"`) and `data_sources[].repeat` (`"forever"` default | `"once"`) in `src/dsl/dsl_parser.rs`, `src/engine/data_source.rs`, `src/engine/worker.rs`, and `src/cluster/manager_grpc.rs` / `worker_agent.rs` so single-VU, multi-VU, and distributed cluster runs consume every row once and stop cleanly at EOF (or earlier `duration` deadline) without wrapping.
- Added System vs Business Failure Moving-Window Circuit Breaker (`config.circuit_breaker` via `src/engine/circuit_breaker.rs`, default-enabled on multi-iteration runs, plus `atlasuri_circuit_breaker_trips_total` in `src/admin/metrics.rs`) distinguishing transport/`5xx`/gRPC outage failures from expected `4xx`/validation/script/recovered failures.
- Added `loop.continue_on_failure` (default `false`) and inner `do:` sibling `on_failure`/`on_success` transitions in `src/engine/compiler.rs` and `src/engine/worker.rs`, verified with `RunManager` runtime tests (`tests/headerless_csv_and_iterations_test.rs`, `tests/cookbook_test.rs`), Cookbook Recipes 3.11, 5.11, and 7.9, and `DSL_SPECIFICATION.md`.

### 22. Centralized Named Auth, Certificate & Connection Profiles — COMPLETED
- Implemented `src/profiles/` (`models.rs`, `secrets.rs`, `tls_validate.rs`, `store.rs`, `oauth.rs`) with environment-namespaced `auth_profiles`, `tls_profiles`, and `connections` (`(env, name) -> ("default", name)` fallback), AES-256-GCM at-rest encryption (`enc:v1:...` via `ATLASURI_MASTER_KEY` or `0600` `<data_dir>/master.key`), pluggable `SecretResolver` (`env://` / `${VAR}`), cryptographic `rustls` + `x509-parser` TLS/mTLS validation, single-flight `OAuthTokenCache` (`oauth2_client_credentials` + generic `token_endpoint` with 401 refresh), and `409 Conflict` referential delete protection.
- Added worker-shared `PoolManager` (`src/engine/pool.rs`) wired through `RunManager`, `VuWorker`, `VuContext`, `DataSourceRegistry`, and all protocol executors (`http`/`https`, `grpc`, `postgres`, `ldap`, `kafka`, `cassandra`), plus eDSL `config.env`, `connection`, `path`, `auth_profile`, `tls_profile`, strict pre-run validation, CLI (`--profiles`, `--env`, `atlasuri profiles ...`), REST API (`/api/v1/environments/...`, `/api/v1/profiles/validate-tls`), MCP tools (`list_profiles`, `create_profile`, `update_profile`, `delete_profile`, `validate_tls_profile`), Admin UI `Profiles` page + `ReplayDialog`/`RunInspector` env support, `DSL_SPECIFICATION.md`, and `COOKBOOK.md` Chapter 10.

### 23. Managed Test Cases, Suites & Scheduled Execution — COMPLETED
- Added `src/testcases/` (`models.rs`, `store.rs`, `suite_runner.rs`, `scheduler.rs`) with Sled-isolated `tc:*`, `suite:*`, `suiterun:*`, and `sched:*` storage, immutable `TestCaseVersion` snapshots (`v1`, `v2`, ...), `draft` (profile-tolerant) vs `active`/`archived` validation, `409 Conflict` delete protection (`?force=true`), `verify_story_tests`, first-class `Suite` execution (`concurrency` semaphore + `fail_fast` skip gate), and background `TestScheduler` (5/6-field cron + IANA `chrono-tz`, one-time `run_at`, overlap skip `skipped_overlap`, startup misfire skip `missed_on_restart`, 429 retry/`throttled`), plus `PlanMetadata`/`RunListItem` lineage (`test_case_id`, `test_case_version`, `suite_run_id`, `schedule_id`).
- Added REST endpoints (`/api/v1/testcases/...`, `/api/v1/suites/...`, `/api/v1/suite-runs/...`, `/api/v1/schedules/...`) in `src/admin/testcases_api.rs`, dual-mode CLI (`atlasuri testcases / suites / schedules` with folder `import`/`export`), 11 MCP tools (`create_test_case`, `update_test_case`, `get_test_case`, `list_test_cases`, `delete_test_case`, `run_test_case`, `create_suite`, `list_suites`, `run_suite`, `schedule_test_case`, `verify_story_tests`), bounded Prometheus gauges/counters (`atlasuri_test_cases_total`, `atlasuri_suites_total`, `atlasuri_schedules_enabled`, `atlasuri_scheduled_runs_total`, `atlasuri_suite_runs_total`), Admin UI `TestCasesPage.tsx` + `RunInspector.tsx` lineage links + Vitest/integration coverage, and docs (`DSL_SPECIFICATION.md`, `README.md`, `wiki/Admin-UI-and-Run-Replay.md`).

### 24. Namespaced Scoped Global Variables (`ProfileKind::Variables`) — COMPLETED
- Extended `src/profiles/` (`models.rs`, `secrets.rs`, `variables.rs`, `store.rs`) with `ProfileKind::Variables`, strongly-typed `VariableValue` (`string`, `integer`, `float`, `bool`), dotted namespace scopes (`*` or `[A-Za-z0-9._-]+`), two-dimensional `(env, test_namespace)` precedence resolution (`payments.checkout.smoke -> payments.checkout -> payments -> * -> default`), AES-256-GCM at-rest encryption + `[REDACTED]` masking/preserve-on-`PUT` for `secret: true`, variable-to-variable `{{other_var}}` graph resolution with DFS cycle detection + depth cap `8`, `SecretResolver` URI expansion, `profiles.yaml` `variables:` loader (shorthand scalar, typed/untagged object, multi-scope list), and in-memory cross-profile interpolation (`connections` + `auth_profiles`).
- Added `src/dsl/globals.rs` (`resolve_yaml_globals`) for injection-safe `serde_yaml::Value` AST parameterization over `config` and `data_sources` (guarding against `config.env` self-references and type mismatches), `config.variables` local seeding, `VuContext`/`VuWorker`/`RunManager` precedence & secret scrubbing across traces/status, non-secret `resolved_global_variables` + `secret_variable_names` audit snapshots in `RunOperationalStats`/`RunSummary`, REST CRUD (`/api/v1/environments/{env}/variables` + `POST /api/v1/tests/validate`), CLI `--kind variables` flags, dedicated MCP variable tools (`list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`) plus documented `create_profile`/`update_profile` variable schemas, Admin UI `ProfilesPage` Variables tab + `RunInspector` card, `DSL_SPECIFICATION.md` §3.9, and Cookbook Chapter 11 (`docs/cookbook/11_global_variables.md`).

### 25. In-Process Continuous & On-Demand Profiling (Manager & Worker) — COMPLETED
- Added opt-in `tokio-console` instrumentation (`console-subscriber` behind `--features tokio-console` + `--cfg tokio_unstable`, enabled via `--tokio-console` / `ATLASURI_TOKIO_CONSOLE` / `TOKIO_CONSOLE_BIND` in `src/telemetry.rs` with clear warning when compiled without feature/cfg).
- Implemented on-demand `pprof` CPU profiling (`GET /debug/pprof/profile?seconds=1..300&frequency=1..1000&format=proto|flamegraph` with single-flight `Semaphore(1)` returning `409 Conflict`) and heap/stats profiling (`GET /debug/pprof/heap`, opt-in `--features profiling-heap` using `tikv-jemallocator` + `jemalloc_pprof` or `501 Not Implemented` with build/runtime instructions, plus `?format=stats` JSON in all builds) in `src/admin/pprof.rs`, protected by `ServerAuthConfig` in `src/admin/auth.rs` & `src/admin/server.rs`.
- Added opt-in Worker debug listener (`atlasuri worker --debug-port <PORT> --debug-host 127.0.0.1` in `src/cluster/worker_debug.rs`) exposing open `/health` + bounded `/metrics` (`atlasuri_worker_*`, zero `run_id` labels) and `ATLASURI_WORKER_TOKEN`-protected `/debug/pprof/*` while preserving the zero-trust Worker invariant (no `DATABASE_URL` or `ATLASURI_MASTER_KEY`).
- Covered in `tests/profiling_and_live_telemetry_test.rs` and documented in `ARCHITECTURE.md` and `DSL_SPECIFICATION.md`.

### 26. Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability — COMPLETED
- Implemented zero-copy `MappedDataSource` (`memmap2` + `csv::ByteRecord` + streaming JSON array/NDJSON byte-span indexer) and deterministic `ChaCha8Rng` `MappedSchedule` supporting `sample_size`, `max_uses` (including permutation-backed `random` + `max_uses`), `lease_batch_size`, `on_exhausted` (`stop_vu` | `fail`), `seed`, and `path: "dataset://<id_or_name>"`.
- Added pluggable content-addressed `FeedStore` (`file://` local/RWX PVC, `s3://` AWS S3, `az://`/`abfs://` Azure Blob Storage via `object_store`) with streaming upload limit `ATLASURI_MAX_FEED_BYTES` (default `2 GiB`), `413 Payload Too Large` enforcement, `0444` atomic rename immutability, Secondary Manager cache-miss hydration, `data_sources` + `data_feed_leases` SQLite/PostgreSQL tables, and atomic `claim_data_feed_batch`.
- Extended `ClusterService` gRPC with `StreamDataSource` (`64 KiB` chunks + SHA-256 verification), `LeaseDataBatch`, `DataFeedManifest`, and `WorkerFeedMetricsDelta`, plus `FailoverClusterClient` and `WorkerFeedCache` refcounted cleanup.
- Added `/api/v1/data-sources` streaming REST CRUD endpoints (`409 Conflict` active-run delete guard), Admin UI `DataSourcesPage.tsx`, 3 MCP tools (`list_data_sources`, `inspect_data_source` hard-capped at 20 rows, `suggest_data_feed_config`), 4 Prometheus `atlasuri_data_feed_*` metrics, `deploy/grafana/atlasuri-dashboard.json` + `atlasuri-alerts.yaml`, Cookbook Recipe 5.9, and `tests/data_feed_ha_test.rs` + `tests/mcp_data_sources_test.rs`.

### 27. Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage) — COMPLETED
- Added `LiveStatsInterval` (`1m`, `5m`, `10m`) configurable server-wide via `ATLASURI_LIVE_STATS_INTERVAL` / `--live-stats-interval` (rejecting invalid values loudly at startup) and per-view in `RunInspector` (`src/engine/config.rs`, `src/cli/parser.rs`).
- Implemented `LiveRunRegistry`, `LiveVuTracker`, `compute_run_progress`, and `build_live_summary_from_store` (`src/metrics/live.rs`, `src/engine/manager.rs`, `src/engine/worker.rs`, `src/engine/data_source.rs`) streaming live `RunSummary` (`is_live`, `snapshot_at`, `live_interval`, `rolling_throughput_steps_per_sec`, cumulative metrics, latency percentiles, custom metrics, live host resources, VU states including `"Stopped"` on `stop_vu`, and `RunProgress` with phase, data-feed rows/remaining/%, and earlier-of-feed-or-duration ETA).
- Added `run_live_snapshots` persistence (`SqlStore` SQLite + PostgreSQL `ON DELETE CASCADE` under global retention `--retention-ttl`/`--retention-max-runs`/`--retention-sweep-interval`), distributed worker `ShardLiveStateProto` heartbeat deltas (`proto/atlasuri_cluster.proto`, `src/cluster/manager_grpc.rs`), `GET /api/v1/tests/runs/{run_id}/summary?live=true&interval=...`, SSE `GET /api/v1/tests/runs/{run_id}/stream`, bounded Prometheus gauges `atlasuri_run_progress_ratio` and `atlasuri_data_feed_rows_remaining` + Grafana dashboard panels (`deploy/grafana/atlasuri-dashboard.json`), and live MCP `get_run_results` & `list_runs` output (`src/mcp/server.rs`).
- Updated Admin UI (`RunInspector.tsx`, `RunsPage.tsx`, `App.tsx`) with SSE live card updates, `LIVE`/`STALE` badges, snapshot age ticker, interval selector, polling fallback on disconnect, `#run-progress-card`, and inline progress/ETA in `RunsPage`, verified with Vitest and `tests/profiling_and_live_telemetry_test.rs`.

### 30. Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed` — COMPLETED
- Fixed `ui/src/components/RunInspector.tsx` `useEffect` dependencies (`[run.run_id, stateInfo.isActive, run.completed_at]`) so terminal transitions re-fetch `/summary`, `/results`, and `/shards` in place without losing state or requiring a reload, surfaced `#run-summary-error-alert` instead of swallowing errors silently, added active-run polling in `App.tsx`, and verified with Vitest (`ui/src/components/RunInspector.test.tsx`).

### 31. Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI — COMPLETED
- Replaced plain `max_concurrent_runs` and `max_active_vus` fields on `RunLimiter` (`src/admin/server.rs`) with `AtomicUsize` / `AtomicU32` (`Acquire`/`Release` under `guard`), added `1..=10_000` / `1..=100_000` validation in `src/engine/config.rs` (including loud startup validation in `src/main.rs`), and allowed lowering below active counts without interrupting in-flight runs.
- Added `server_settings` persistence (`SqlStore` SQLite + PostgreSQL in `src/engine/storage/sql_store.rs`), startup CLI/env override precedence (`init_limiter_from_store`), `5s` background multi-Manager sync (`sync_concurrency_limits_from_store`), fail-closed `PUT /api/v1/admin/settings/concurrency` (`503` on DB error, `400` on invalid input) and `GET /api/v1/admin/settings/concurrency` (`src/admin/api.rs`), immediate Prometheus gauge reflection (`src/admin/metrics.rs`), and MCP tools (`get_concurrency_limits`, `update_concurrency_limits` in `src/mcp/server.rs`).
- Added the Dashboard **Server Concurrency Limits** card (`ui/src/pages/DashboardPage.tsx`, `ui/src/App.tsx`) showing live usage bars, source badge, `Over Limit` warning, inline edit form, and validation/error alerts, verified with Vitest (`ui/src/pages/DashboardPage.test.tsx`) and `tests/concurrency_limits_test.rs`.

### 32. Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP) — COMPLETED
- Implemented generic `server_settings` persistence (`SqlStore` SQLite + PostgreSQL) and `src/metrics/ai_provider.rs` supporting runtime-configurable **Local Small LLM** (Ollama / llama.cpp / LM Studio, default `llama3.2:3b`), **External LLM** (OpenAI-compatible), and `disabled` modes, encrypting stored API keys with `Aes256GcmCipher` (`enc:v1:...`), masking keys as `"[REDACTED]"`, falling back to `ATLASURI_AI_*` environment defaults, and validating connections via `/v1/chat/completions` / Ollama.
- Implemented `src/metrics/compare.rs` producing `RunComparisonReport` across `run`, `test_case` (`id[@version]` + explicit `left_version`/`right_version` and `left_run_id`/`right_run_id` overrides with mismatch `400` and zero-run `404`), and `suite` (`suite_run_id` aggregate + per-member `added`/`removed`/`regressed`/`improved`/`unchanged` diffs), computing metric deltas, custom-metric/dimension diffs, business-rule diffs, VU/resource deltas, redacted `config_diffs`, deterministic bottleneck inferences, Markdown export (`render_comparison_markdown`), and redacted LLM narrative generation with graceful offline fallback.
- Exposed authenticated REST endpoints (`POST`/`GET /api/v1/tests/compare`, `GET`/`PUT /api/v1/admin/settings/ai-provider`, `POST /api/v1/admin/settings/ai-provider/test` in `src/admin/api.rs`), MCP tool `compare_results` (`src/mcp/server.rs`), and the Admin UI **Compare** tab (`ui/src/pages/ComparePage.tsx`, `ui/src/components/AppShell.tsx`, `ui/src/App.tsx`) with one-click launchers from `RunsPage.tsx` and `TestCasesPage.tsx`, verified with Vitest (`ui/src/pages/ComparePage.test.tsx`) and `tests/compare_results_test.rs`.

### 33. Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE) — COMPLETED
- Implemented `FeistelPermutation` and `FeistelSchedule` in `src/engine/feistel.rs` using Stafford SplitMix64 round mixing over `2^(2h) >= N` (`4` rounds for `half_bits >= 4`, `6` for `half_bits == 3`, and `10` for `half_bits <= 2`) with cycle-walking onto `[0, N)` for `N` from `1` up to `u64::MAX`, eliminating heap arrays (`sampled_spans`, `bounded_order`, `EpochShuffleCache`, `ShuffleDeck`), removing `rand_chacha` from `[dependencies]`, and using unbiased Lemire 128-bit range draws for unbounded `SamplingMode::Random`.
- Unified both `MappedSchedule` (`src/engine/mapped_data_source.rs`) and `LoadedTabularSource` (`src/engine/data_source.rs`) on `FeistelSchedule` (preserving file order for `sequential` without `sample_size` and deterministic Feistel slot order for `sequential` + `sample_size`), keeping `RowSpanProto` batches in `LeaseDataBatch` so Primary and Secondary Managers resume at `O(1)` cost from persisted `(rng_seed, next_cursor)` with zero array rebuilds.
- Added `proptest` bijection/schedule verification and chi-square uniformity tests in `src/engine/feistel.rs`, Criterion baseline benchmarks (`benches/feistel_schedule_bench.rs`), multi-VU wire HTTP + HA Manager crash-failover tests (`tests/feistel_schedule_test.rs`), and updated `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md` (noting keyed pseudorandom permutation scope and version-scoped `seed` determinism).

### 34. Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar) — COMPLETED
- Implemented pure-Rust broadword Elias-Fano indexing (`src/engine/elias_fano.rs`: `EliasFano`, `select_in_word` 6-step halving, `select_samples` + `select_overflow`, `get_pair`, `SpanEncoding::CsvContiguousStarts` for contiguous CSV and `InterleavedStartEnd` for JSON/NDJSON/gapped CSV) and replaced `Vec<RowSpan>` inside `MappedDataSource` (`src/engine/mapped_data_source.rs`) with `EliasFanoSpanIndex` and a contiguous `iter_spans` fast path for sequential slices.
- Added the portable checksummed `<sha256>.ef.v1` sidecar format (`EVEFIDX\0` header, `has_header`/line flags, dataset SHA-256 & byte size, headers JSON, trailing SHA-256), `FeedBlobStore` / `FeedStore` persistence & remote hydration (`src/engine/feed_store.rs`), self-healing fallback on miss/corrupt/version mismatch (without clobbering headerless `has_header: false` runs or writing to read-only mounts), gRPC `StreamDataSource(sidecar: true)` Worker hydration (`proto/atlasuri_cluster.proto`, `src/cluster/manager_grpc.rs`, `src/cluster/worker_agent.rs`), and SQLite/PostgreSQL `data_sources.{index_format, index_byte_size}` migrations (`src/engine/storage/sql_store.rs`).
- Exposed `atlasuri_data_feed_index_bytes{format}`, `atlasuri_data_feed_index_build_seconds`, and `atlasuri_data_feed_sidecar_total{result}` Prometheus metrics (`src/admin/metrics.rs`), `index_format`/`index_byte_size` in REST/MCP (`src/admin/data_sources_api.rs`, `src/mcp/data_sources.rs`) and Admin UI (`ui/src/pages/DataSourcesPage.tsx`, `ui/src/pages/DataSourcesPage.test.tsx`), Criterion benchmarks (`benches/elias_fano_index_bench.rs`), runtime tests (`tests/elias_fano_sidecar_test.rs`), and updated `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md`.

### 36. Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI — COMPLETED
- Implemented `FailureGroup`, `FailureGroupAggregator` (`MAX_FAILURE_GROUPS = 200` + `"Other errors (<N> distinct)"` overflow, UUID/hex/IPv4/IPv6 port/VU/iter/Tokio-task normalization with status-code and diagnostic preservation, `scrub_secret_substrings` safety), and single-line capped `format_run_failed_headline` (`X/Y VUs failed (A/B steps passed)` + up to 3 prioritized groups + `+M more error group(s)`) in `src/metrics/failure_summary.rs`.
- Wired `RunSummary.failure_groups` across all `trace_mode` settings (`full`, `failures_only`, `off`), `summarize_results_with_meta` (`src/metrics/mod.rs`), `StepTelemetryCollector` (`src/metrics/collector.rs`), `RunManager::execute` & `execute_shard_stateless` (`src/engine/manager.rs`, including non-step VU timeouts/panics, circuit breaker trips, and business rules without double-counting), live & terminal distributed gRPC shards (`proto/atlasuri_cluster.proto`, `src/cluster/proto.rs`, `src/cluster/worker_agent.rs`, `src/cluster/manager_grpc.rs`, `src/metrics/live.rs`), and suite summary aggregation (`src/metrics/compare.rs`).
- Updated Admin UI (`ui/src/api/types.ts`, `ui/src/lib/format.ts`, `ui/src/components/RunInspector.tsx`) with single-line header truncation, a prominent `#run-failure-summary-banner` showing Pass vs Fail VU/step counts + proportional bar, a collapsible deduplicated error signature table (expanded for `<= 3` groups, collapsed for `> 3`) with clickable sample VU chips, and client-side legacy `; `-joined string deduplication.
- Covered in `tests/failure_summary_test.rs` (100-VU mixed pass/fail wire HTTP under `trace_mode: off` & `failures_only`, hard timeouts, business rules, secret scrubbing, and `/api/v1/tests/runs/{id}/summary` REST API), `ui/src/components/RunInspector.test.tsx`, `DSL_SPECIFICATION.md` (§3.5, §10.1), and `ARCHITECTURE.md`.

### 37. Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `atlasuri server` (LDAP / `RunManager`) — COMPLETED
- **Problem:** Running `LDAP Stress - 100 VU` (`bd9dc8c0`) inside `atlasuri server` panicked across VUs with `task ... panicked with message "can call blocking only when running on the multi-threaded runtime"`.
- **Root Cause & Fix:** `simple-ldap`'s `StreamDropWrapper::drop()` calls `tokio::task::block_in_place` when a search stream is dropped before reaching a closed/error state (e.g., on timeout or cancellation), which panics when executed on `actix-web`'s single-threaded (`current_thread`) worker runtime.
  - Added `multi_thread_runtime_handle()` and `RuntimeFlavor::MultiThread` guards in `RunManager::execute` and `execute_shard_stateless` (`src/engine/manager.rs`).
  - Captured and threaded a multi-threaded Tokio `run_runtime: tokio::runtime::Handle` through `AppState` (`src/admin/server.rs`), `TestExecutionContext` (`src/testcases/suite_runner.rs`), `src/admin/api.rs` (`/api/v1/tests/run`, `/api/v1/runs/{id}/replay`), `src/admin/testcases_api.rs`, `src/mcp/server.rs`, `src/mcp/testcases.rs`, and `src/cli/testcases.rs`.
  - Audited and hardened `src/engine/ldap.rs` with `resolve_ldap_pool` (for `search` and `ping`) and `collect_search_entries_pooled` (offloading `simple-ldap` `streaming_search` onto `multi_thread_runtime_handle()` across both `search` and search-then-bind `authenticate` whenever invoked from a `current_thread` runtime).
- Covered in `tests/ldap_actix_runtime_test.rs` (100-VU LDAP stress, mid-stream `StreamDropWrapper` timeouts, replay, and managed TestCase run through real multi-worker `actix_web::HttpServer`, plus direct `current_thread` `LdapExecutor` and `RunManager` tests).

### 38. Poll Timeout and Run Limit Diagnostics — COMPLETED

**Requirement**

Atlasuri must report why a poll timed out and when a client can retry a submission rejected for capacity.

**Acceptance criteria**

1. Include the step name, failed `poll.until` assertion, and last observed value in the run result when a poll times out.
2. Distinguish a missing value from a JSON `null` value or a request that received no response.
3. Include the attempt count, elapsed time, and limit that ended the poll.
4. Show the poll diagnostics in Admin run details and MCP `get_run_results`.
5. Return a structured error with the limit name, current usage, configured limit, and suggested retry delay after a capacity rejection.
6. Return HTTP 429 with a `Retry-After` header from the Admin API.
7. Include the same retry delay in the MCP `run_test` error.
8. Create zero run records for a submission rejected for capacity.

**RDT example**

For `json.workflowExecutionInfo.status == "Completed"`, report `Running` if that was the last observed status.
When usage reaches 10 of 10 concurrent runs, return the run limit and a suggested retry delay.

**Implementation summary**

- **Poll Timeout Diagnostics:** Added `RuleEvalOutcome`, `primary_target_path`, and `evaluate_expr_with_detail` (`src/engine/validate_expr.rs`, `src/engine/context.rs`) plus `PollObservedState` (`value` | `null` | `missing` | `no_response`), `PollTerminationLimit` (`max_attempts` | `within_timeout` | `max_attempts_and_within_timeout` | `run_deadline` | `cancelled`), and `PollTimeoutDiagnostic` (`src/engine/state.rs`, `src/engine/worker.rs`) capturing step name, failed `poll.until` assertion, target path, distinct observed state (`value` vs `null` vs `missing` vs `no_response`), redacted last observed value / transport error / status code, attempts, elapsed ms, and terminating limit.
- Propagated `poll_diagnostics` across `StepResult`, `FailureDetail`, `RunSummary`, `StepTelemetryCollector` (`MAX_POLL_DIAGNOSTICS = 50`, recorded even under `trace_mode: off`), distributed worker shard traces (`src/cluster/manager_grpc.rs`), `GET /api/v1/tests/runs/{run_id}`, MCP `get_run_results` (Embedded & Remote), and Admin UI (`RunInspector.tsx` + `StepTimeline.tsx`).
- **Capacity Rejection Diagnostics:** Enriched `LimitExceeded` (`src/admin/server.rs`) with `limit_name` (`max_concurrent_runs` | `max_active_vus`), `current_usage`, `configured_limit`, `requested`, dynamic `retry_after_secs` (computed from active permit deadlines via `try_acquire_with_hint`, clamped `1..=30s`, defaulting to `ATLASURI_CAPACITY_RETRY_AFTER_SECS` / `5s`), `to_error_json()`, and `from_http_rejection()`.
- Updated `POST /api/v1/tests/run`, replay, test-case/suite launch (`src/admin/api.rs`, `src/admin/testcases_api.rs`, `src/testcases/suite_runner.rs`) to return HTTP `429` with `Retry-After` and zero persisted run records, and updated MCP `run_test` / `run_test_case` (`src/mcp/server.rs`, `src/mcp/testcases.rs`) to emit the same structured JSON error in both Embedded and Remote modes.
- Covered with `tests/poll_and_limit_diagnostics_test.rs` and `ui/src/components/RunInspector.test.tsx`, and documented in `DSL_SPECIFICATION.md` (§5.8 and §12.3).

### 39. Admin UI Page Titles, Tables, Cards & Theme Styling — COMPLETED

**Requirement**

Update the Atlasuri Admin UI page titles, refresh controls, tabs, tables, health cards, concurrency card, charts, typography, and theme styling.

**Acceptance criteria**

1. On Compare, Test Cases, and Data Sources, show the active page in the top bar. Use the breadcrumb form `Atlasuri / Compare`, `Atlasuri / Test Cases`, and `Atlasuri / Data Sources`.
2. Remove the duplicate large page title and subtitle blocks from the bodies of those three pages. Preserve essential page controls and guidance.
3. Keep one Refresh button in the global top bar on Test Cases and Data Sources. Remove each duplicate page-level Refresh button.
4. Render Test Cases and Profiles & Connections tabs as an underline bar with `border-bottom: 1px solid var(--border-subtle)`. Use a 2px active indicator in `var(--accent-primary)`.
5. Set Test Executions table row height between 44px and 48px.
6. Render each REPLAY control as a ghost icon. Set its default opacity to 0.7 and its hover opacity to 1. Remove its orange-tinted square background.
7. Render System health, Server concurrency limits, and System metrics headings in sentence case, at 13px, font weight 600, and `var(--text-secondary)).
8. Use tabular numerals for metric readouts, uptime, limits, and chart axes.
9. Replace filled health status badges with 6px circular status dots and 12px medium-weight text in `var(--text-secondary)`. Use `var(--status-success)` or `var(--status-info)` for the dot color as appropriate.
10. Use `16px 20px` padding for each top health card.
11. Remove the inner gray wrapper and nested bordered metric cards from Server concurrency limits.
12. Place both concurrency metrics in a two-column grid with a 32px gap and one vertical divider after the left column.
13. Show `source: default` as 12px inline muted text next to the card title.
14. Style metric labels at 11px, uppercase, with 0.05em letter spacing and secondary text color.
15. Style the current count at 24px and weight 700. Style the cap at 14px, normal weight, muted color, and align it to the count baseline.
16. Use a 6px progress bar with a subtle surface track and 4px radius. Set the fill to accent below 70%, warning from 70% through 89%, and danger at 90% or above.
17. Display memory in GB. Keep the primary value, subtitle, and Y-axis in consistent units.
18. Show four or five evenly spaced X-axis timestamp labels in 12px muted text.
19. Read chart grid and stroke colors from `--chart-grid`, `--chart-cpu`, and `--chart-memory`. Update them when the theme changes.
20. Use native CSS custom properties with `data-theme="dark"` on the HTML element, or use the existing Tailwind dark mode if configured. Add no UI libraries.
21. Remove card and container box shadows. Use a 1px `var(--border-subtle)` border for structural separation.
22. Use 8px radii for outer cards and containers. Use 4px radii for buttons, badges, and progress bars. Keep radii of 12px or more only for toggle switches and status dots.

**Implementation summary**

- **Theme & UI Primitives (`ui/src/index.css`, `ui/src/App.tsx`, `ui/src/components/ui/*`, `RunStatusBadge.tsx`, `RunInspector.tsx`, `ClusterPage.tsx`):** Added light and `[data-theme="dark"]` / `.dark` CSS custom properties (`--border-subtle`, `--accent-primary`, `--text-secondary`, `--text-muted`, `--surface-track`, `--status-success`, `--status-info`, `--status-warning`, `--status-danger`, `--chart-grid`, `--chart-cpu`, `--chart-memory`), synced `data-theme` on `document.documentElement`, removed card/container box shadows, standardized radii (`8px` outer cards/containers, `4px` buttons/badges/progress bars, `>=12px` restricted to toggle switches/status dots), and added `TabsList variant="underline"`.
- **Breadcrumbs, Headers, Global Refresh & Underline Tabs (`AppShell.tsx`, `ComparePage.tsx`, `TestCasesPage.tsx`, `DataSourcesPage.tsx`, `ProfilesPage.tsx`):** Updated top bar breadcrumbs to `Atlasuri / Compare`, `Atlasuri / Test Cases`, and `Atlasuri / Data Sources`; removed duplicate large titles/subtitles and page-level Refresh buttons while preserving controls/`dataset://<name>` guidance and wiring `refreshSignal` from the single global Refresh button; switched Test Cases and Profiles tabs to underline bars.
- **Tables & Dashboard Cards (`RunsPage.tsx`, `DashboardPage.tsx`):** Set Test Executions table rows to `46px` height and REPLAY buttons to ghost icons (`0.7` default / `1.0` hover opacity); updated Dashboard headings to sentence case (`13px`, weight `600`, `var(--text-secondary)`), top health cards to `16px 20px` padding with `6px` status dots and `tabular-nums`, and Server concurrency limits to an unwrapped two-column `32px`-gap grid with vertical divider, inline `source: ...`, `11px` uppercase metric labels, `24px`/`14px` baseline counts, and threshold-colored `6px` progress bars (`<70%` accent, `70–89%` warning, `>=90%` danger).
- **Charts (`ui/src/lib/format.ts`, `ui/src/components/MetricsCharts.tsx`):** Switched Memory Consumption to consistent GB units across readout/subtitle/Y-axis, rendered 4–5 evenly spaced `12px` muted X-axis timestamps with `tabular-nums`, and resolved chart stroke/grid colors dynamically from `--chart-grid`, `--chart-cpu`, and `--chart-memory` on theme updates.
- **Verification:** Covered in `ui/src/lib/format.test.ts`, `ui/src/pages/DashboardPage.test.tsx`, `ui/src/App.test.tsx` (7 Vitest files / 30 tests passing), `npm --prefix ui run typecheck`, `npm --prefix ui run build`, and `cargo test --test admin_ui_test`.

---

### 39b. Left-Hand Navigation Menu Reorganization
- **Completed:** The sidebar groups Test Runs, Test Cases, and Compare under Test. It groups Data Sources and Profiles under Profile. It groups Cluster and Dashboard under Operations.

### 40. Add TLS Support for Cassandra & Cosmos DB
- **Status:** Completed.
- Cassandra connections support CA certificates, client certificates, TLS name checks, and server name indication.
- The connection pool separates sessions by credentials and TLS settings.
- Live tests passed against Cassandra TLS, Cassandra mutual TLS, and Azure Cosmos DB for Apache Cassandra.
- The Cosmos DB test runs a read through RunManager against the test keyspace and table.
- The Scylla 0.14 driver is vendored to support server name indication.

---

### 41. Bug: Dashboard Unified Storage Card Displays `SQLite` When `storage_backend` is `PostgreSQL`
- **Status:** Completed.
- The Unified Storage card recognizes PostgreSQL and postgres backend values.
- UI tests cover both PostgreSQL spellings and SQLite.

---

### 42. Admin UI Typography, Font Hierarchy & Contrast Improvements on Cluster Stats
- **Status:** Completed.
- Manager telemetry uses separate labeled values for mode, version, CPU, memory, and heartbeat.
- Worker details and capacity values use stronger contrast and tabular numbers.
- UI tests cover manager and worker telemetry.

---

### 44. Support Custom `ca_cert` from `tls_profile` in `ldap.rs`
- **Status:** Completed.
- LDAP uses the custom CA together with system CA certificates for LDAPS and StartTLS.
- Tests cover a trusted CA, an untrusted CA, and a hostname mismatch.

---

### 46. Compile-Time Warning When `mode: observe` Is Used in a Load Test
- **Implemented:** Compilation records structured warnings for skipped observe steps. Validation, run submission, CLI output, and the Admin UI expose them.
- **Observed:** In `src/engine/kafka_observe.rs`, `observe` steps are skipped during load tests (`virtual_users > 1` or duration-based runs) with only a server-side `tracing::warn!`. API, CLI, and Admin UI users receive no compile/validation warning and may assume the `observe` assertions executed.
- **Goal:** Surface a structured compile-time warning in `TestPlan` validation (`POST /api/v1/tests/validate`, `POST /api/v1/tests/run`, CLI `atlasuri validate`/`run`, and Admin UI) whenever `mode: observe` is paired with a load configuration.

---

### 47. Expose Read-Only Built-In VU & Run Metadata (`${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, `${$env}`)
- **Implemented:** Read-only metadata is available in templates and Rhai. VU IDs and iteration numbers start at zero.
- **Problem:** `VuContext` and `VuWorker` track `vu_id`, `iteration`, and `run_id` internally, but do not expose them as built-in template variables. Using `${$context.vu_id}` failed `strict_variables: true` in Azure Phase 2 (`phase2_http_aks.yaml`), forcing extra `script` or `$faker` workarounds.
- **Goal:** Expose read-only built-ins `${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, and `${$env}` natively in `VuContext` and `strict_variables` validation so scripts can emit correlation headers and unique per-VU payloads directly.

---

### 49. Add Explicit Schema Typo Hint for `step_timeout` on Steps + Cookbook Example
- **Implemented:** Step-level `step_timeout` diagnostics suggest `timeout`. The DSL and cookbook explain the default and override.
- **Problem:** `config` uses `step_timeout` for the default per-step timeout, whereas individual steps use `timeout`. Writing `step_timeout` on a step fails with `422 Unknown YAML key` without suggesting `timeout`.
- **Goal:** Add an explicit schema typo hint in `src/dsl/schema_check.rs` (`"Unknown key 'step_timeout'; did you mean 'timeout'?"`) and add a clear `config.step_timeout` vs `step.timeout` override example in the Cookbook and `DSL_SPECIFICATION.md`.

---

### 50. First-Class Step Pacing (`think_time`) Excluded from Wire Metrics
- **Implemented:** Config and step think times pace VUs without adding step results or wire latency. Cancellation and deadlines interrupt pacing.
- **Problem:** Using `protocol: delay` steps for VU pacing doubles `total_steps`, inflates `throughput_steps_per_sec`, and distorts `p50`/`p95`/`p99` latency percentiles with sleep durations.
- **Goal:** Support `think_time` at `config` or step level (e.g., `think_time: 50ms`) so pacing sleeps do not count toward `total_steps`, `steps/s`, or wire latency percentiles.

---

### 51. Treat `delay: 0ms` / `0s` as a Valid No-Op — COMPLETED
- Atlasuri accepts zero for fixed and interpolated delay values. The step succeeds without waiting and records zero latency.
- Positive delays still wait. Range endpoints must remain positive.
- Cookbook recipe 3.6 exercises zero delays and checks that the next HTTP step runs.

---

### 52. Add Unified Protocol-Agnostic `response.ok` Boolean — COMPLETED
- Use `response.ok` in `validate`, `poll.until`, and `track_metric` to check protocol success.
- Use `expect_response: true` when a successful operation must return a response payload.
- Verify success codes, expected protocol errors, optional empty replies, and missing required replies.
- Cookbook recipe 6.3 uses the field with a successful gRPC reply and an expected protocol error.

---

### 53. Compile-Time Error & Hint When `body:` Is Used on `grpc` Steps — COMPLETED
- Reject a gRPC request `body` during compilation with the step name and a hint to use `message`.
- Check unary and server-streaming steps, including nested parallel and loop steps.
- Keep HTTP request bodies and gRPC mock response bodies valid.
- Reject explicit `body: null` on gRPC steps and preserve null body behavior on other protocols.

---

### 54. Standardize Protocol Naming (`postgres` & `https` Alias in `ConnectionProfile`) — COMPLETED
- Accept `source: postgres` as an alias for `database`, including validation, profile resolution, loading, and finite feed handling.
- Accept `protocol: https` in connection profiles and store the canonical `http` protocol.
- Use the URL scheme to select HTTP or HTTPS.
- Verify PostgreSQL URI and named profile loading, and document both aliases in the cookbook.

---

### 55. Sort Online Managers and Workers First in Cluster Topology UI — COMPLETED
- Show the online scheduler leader first, followed by other online managers, stale managers, and offline managers.
- Sort associated and unassigned workers by liveness, with the most recent heartbeat first within each group.
- Sort tied heartbeats by node ID and place invalid heartbeat timestamps last within their group.
- Reapply the ordering after refresh without changing the API response.

---

### 56. Graceful `SIGTERM` Node Deregistration for Sub-Second Rolling Updates — COMPLETED
- Added `status` to `managers` (`ManagerRecord`), `ControlPlaneStore` offline/lease/queued-shard handoff methods (`mark_manager_offline`, `mark_stale_managers_offline`, `mark_worker_offline`, `release_leases_by_holder`, `release_worker_queued_shards`), immediate `Offline` classification in `topology.rs`, non-resurrecting `heartbeat_and_report` + `deregister_worker` queued-shard release in `manager_grpc.rs`, bounded failover `deregister_worker` drain in `WorkerAgent`, and ordered Unix `SIGTERM`/`SIGINT` shutdown in `start_admin_server`.

---

### 57. Default Worker-Shared `reqwest::Client` Pool for HTTP Steps — COMPLETED
- Defaulted HTTP steps (including bare `endpoint:` without `connection:`) to a worker-shared `reqwest::Client` pool keyed by `(tls_profile, proxy_env, pool, timeout, cookie_mode)` using `TaskLocalCookieStore` (`with_vu_cookie_jar`) to preserve strict per-VU cookie isolation across shared TCP/TLS pools; added opt-in `isolated_client: true` at `config` and `step` levels (`DSL_SPECIFICATION.md` §3.5, §3.8, §7.1).

---

### 58. Configurable PostgreSQL Storage Pool Size (`--db-max-connections` / `ATLASURI_DB_MAX_CONNECTIONS`) — COMPLETED
- Added `--db-max-connections` / `ATLASURI_DB_MAX_CONNECTIONS` (`1..=1000`, PG default `20`, SQLite default `8`), fail-loud startup env validation, `PersistedStoragePoolSettings` (`server_settings`), `GET/PUT /api/v1/admin/settings/storage`, Prometheus gauges (`atlasuri_db_pool_max_connections`, `atlasuri_db_pool_connections_total`, `atlasuri_db_pool_connections_idle`), and Admin UI Database connection pool card with restart-required badge.

---

### 60. Unified `ConnectorError` Taxonomy, Cancellable Retry Backoff & Circuit-Breaker Classification (PR 1) — COMPLETED
- Added `ConnectorError` / `ConnectorResult` (`src/engine/error.rs`) with SDK classifiers (`reqwest`, `sqlx`, `rdkafka`, `scylla::transport::errors`, `anyhow`) and migrated `ProtocolExecutor` (`protocol.rs`, `grpc.rs`, `ldap.rs`, `kafka_client.rs`, `kafka_observe.rs`).
- Added `error_kind` to `StepResult` (`state.rs`) and `failure_class` + `error_kind` to `FailureDetail` (`metrics/mod.rs`, `collector.rs`, `manager_grpc.rs`) and Admin UI (`StepTimeline.tsx`, `RunInspector.tsx`).
- Fixed `worker.rs` retry/poll loops to fail fast on non-retryable errors (`config`, `tls`, `business`, non-refreshable `auth`, `cancelled`), made retry sleeps cancellable (`sleep_cancellable`), rejected unknown HTTP verbs loudly (`HEAD`/`OPTIONS` added), and classified `kafka`/`eventhub` `5xx` as `FailureClass::System` in `circuit_breaker.rs`.
- Verified via `tests/connector_error_retry_test.rs`, Cookbook Recipe `9.6`, and live Admin UI inspection.

### 61. `SecretString` Wrapper, `EnforceSecret` Policy & Centralized Redaction Gate (PR 2) — COMPLETED
- Added `src/profiles/secret_value.rs` (`SecretString` zeroized on `Drop`, `EnforceSecret` trait, unified 19-fragment `SENSITIVE_KEY_FRAGMENTS`, idempotent `redact_url_credentials`, `redact_bearer_and_basic`, `redact_text_secrets`).
- Wrapped `CachedToken.access_token` in `SecretString`, fixed UTF-8 byte-slicing panic in `oauth.rs::truncate_body`, zeroized `Aes256GcmCipher` on `Drop`, and replaced plaintext `Debug` derives on `VuContext` and `ConnectionProfile`.
- Wired unconditional `sanitize_trace_and_status`, scrubbed `validations`, `tracing::warn!` logs, VU panic headlines (`manager.rs`), `FailureGroupAggregator::record`, `store_run_yaml` (preserving `{{...}}` replay placeholders), and `scrub_plan_for_storage` (`tasks[*].step_definition`, `config.grpc`/`ldap`, `data_sources`), and gated `context_before`/`context_after`/`context_diff` when `trace_mode: off`.
- Verified via `tests/secret_redaction_test.rs`, Cookbook Recipe `10.7`, and live Admin UI inspection across all tabs and `/api/v1/tests/runs/{id}` endpoints.

### 62. Shared TLS/OAuth Builders, Typed `PoolKey`, and Bounded Pool Lifecycle (PR 3)
- Added typed pool keys, credential isolation, shared gRPC and LDAP TLS, and bounded shutdown.
- Unified OAuth client credentials and moved Entra token acquisition into the OAuth module.
- Enabled gRPC token refresh, asynchronous descriptor loading, and Kafka partition selection.
- Added wire tests for TLS, mTLS, PostgreSQL roles, LDAP pool reuse, and Kafka partition distribution.
- Live AKS validation remains under #43.

### 64. Live Pre-Flight Connectivity & Auth Probe (`atlasuri validate --probe` / `validate_dsl`) (PR 5)
- Added opt-in probes for HTTP, gRPC, PostgreSQL, Cassandra, Kafka, and LDAP.
- Added CLI, REST, and MCP options for live probes and per-target timeouts.
- Added regression tests for connectivity, authentication, TLS, topic metadata, and safe diagnostics.
- Documented the checks in DSL section 3.10 and cookbook recipe 10.8.
- Live Azure validation in `cptest` passed for `evento` (Cassandra API). The #64 probe authenticated and established a certificate-verified TLS session in 1,669 ms.
- Added the authenticated `cosmosdb.nosql` probe. It sends a signed database list request over certificate-verified HTTPS. Live validation against `evento1` returned HTTP 200 with the current key and HTTP 401 with an invalid key.
- See [the cookbook](./COOKBOOK.md#live-cosmos-db-tls-validation) for Cassandra and NoSQL validation plans.

### 65. Admin UI Minor Polish: Recorded Failures Layout & Search Input Accessibility
- **Completed:** Failure VU labels stay on one line. Class and kind badges stay together. The search input has an ID and name.
- **Observed (from PR 1 & PR 2 Live Browser Checks):**
  - In `ui/src/components/RunInspector.tsx` (`Recorded Failures` table), the `VU 0` cell wraps across two lines (`whitespace-nowrap` fixes it) and the `Class / Kind` badges stack vertically centered instead of horizontal/left-aligned.
  - Navigating to Test Executions triggers 1 Chrome DevTools accessibility notice (`A form field element should have an id or name attribute` on the search runs input).
- **Goal:** Add `whitespace-nowrap` to the `VU` cell, align `Class / Kind` badges horizontally (`flex-nowrap` / left-aligned), and add `id` / `name` attributes to the search runs `<Input>`.

### 66. Accurate Circuit Breaker Status and VU Display — COMPLETED
- **Status:** **COMPLETED**
- **Goal:** Ensure VUs stopped by `SystemFailureCircuitBreaker` report `"Skipped (CB)"` / `"Aborted (CB)"`, persist structured trip metadata on `RunSummary`, and render accurately in the Admin UI.
- **Completed Implementation:**
  - Engine (`src/engine/circuit_breaker.rs`, `src/engine/state.rs`, `src/engine/worker.rs`, `src/engine/manager.rs`, `src/metrics/`): added `CircuitBreakerTripInfo` & `CircuitBreakerThresholdConfig` on `RunOperationalStats`/`RunSummary`, `skipped_cb`/`aborted_cb` on `VuProgress`, immediate `wait_until_vu_launch` wakeup on `cb.trip_token()`, `"Skipped (CB)"` / `"Aborted (CB)"` VU states, and secret scrubbing of `circuit_breaker.reason`.
  - Admin UI (`ui/src/api/types.ts`, `ui/src/lib/format.ts`, `ui/src/components/RunStatusBadge.tsx`, `ui/src/components/RunInspector.tsx`): added amber **Circuit Breaker Tripped** banner with timestamp, `reason`, `threshold_config`, `skipped_vu_count`, `aborted_vu_count`, **Executed Pass Rate**, **Run Completion**, `Failed` run status enforcement, `"Skipped (CB)"`/`"Aborted (CB)"` badge variants + tooltips, and `N/A` + neutral progress bar for `"Skipped (CB)"` VUs.
- **Verification:**
  - `cargo test --lib circuit_breaker`: 3/3 passed; `cargo test --test headerless_csv_and_iterations_test test_circuit_breaker`: 1/1 passed; `cargo test --test connector_error_retry_test`: 6/6 passed.
  - `tests/circuit_breaker_vu_display_test.rs`: 2/2 passed (in-process HTTP wire test + live Podman `go-httpbin` container `http://127.0.0.1:18089` validating real `503` trip, `"Skipped (CB)"` ramp-up wakeup, and `RunSummary.circuit_breaker`).
  - Admin UI: `npm --prefix ui run typecheck && npm --prefix ui test && npm --prefix ui run build` passed (14/14 test files, 52/52 tests).
  - Docs synced: `DSL_SPECIFICATION.md` (§3.5).

### 67A. Full Write & Mutation Support for LDAP — COMPLETED
- **Status:** **COMPLETED**
- **Goal:** Enable core LDAP CRUD writes (`add`/`create`, `modify`/`update`, leaf `delete`) alongside `search`, `authenticate`/`bind`, and `ping` with `PoolManager` (`simple-ldap`), `AuthProfile`, `TlsProfile`/StartTLS, automatic `trace_mode` secret/PII redaction, `hotpath-rs` instrumentation, and `atlasuri validate --probe` support.
- **Completed Implementation:**
  - `LdapStepConfig` & `LdapDefaults` (`src/dsl/dsl_parser.rs`, `src/dsl/schema_check.rs`): added `dn`, `entry`, `LdapAttributes` (`List` | `Map`), `modifications` (`LdapModification` with `add`/`replace`/`delete`/`increment`), `max_entries` (`alias: max_rows`), and `max_bytes` (`10 MiB` default, `1..=1 GiB`), plus `DataSource` `base_dn`/`scope`/`filter`/`attributes`.
  - `LdapExecutor` (`src/engine/ldap.rs`): implemented `add`/`create`, `modify`/`update`, leaf `delete`, `noop` write responses, uniform `rows`/`row_count`/`rows_affected` aliases alongside `entries`/`count`, `max_entries`/`max_bytes` guardrails, `stream_ldap_search_to_ndjson`, and `#[hotpath::measure]` instrumentation across hot paths (`PoolManager::get_ldap_pool`, `collect_search_entries`, `execute_ldap_add`, `execute_ldap_modify`, `execute_ldap_delete`, `authenticate_isolated`, `stream_ldap_search_to_ndjson`).
  - `source: ldap` / `ldaps` streaming `data_sources` (`src/engine/data_source.rs`, `compiler.rs`, `probe.rs`, `pool.rs`, `manager.rs`) with `until_eof` support.
  - Secret redaction (`compiler.rs`, `worker.rs`): scrubbed `password`, `bind_password`, `userPassword`, `unicodePwd`, and sensitive keys in stored plans, `StepRequestTrace`, and logs.
- **Verification:**
  - `cargo test --lib ldap`: 6/6 passed; `cargo check --all-targets --features hotpath-alloc` passed.
  - `tests/ldap_write_test.rs`: 3/3 passed (6-layer schema, CRUD, uniform aliases, secret redaction, `68`/`51` circuit-breaker split, `expected_status`, `max_entries`, `source: ldap` `until_eof`, `--probe`).
  - Live Podman OpenLDAP (`scripts/podman-openldap-tls.sh` + `tests/ldap_live_test.rs`): passed in 0.72s with auto-generated CA/server/client TLS certs (`ldaps://` + mTLS, `StartTLS`, full CRUD, password rotation, `68`/`65`/`32`/`66`/`49` negative cases, untrusted CA rejection, `max_entries` cap, multi-VU faker CRUD, and `source: ldap` cleanup).
  - Docs & Cookbook synced: `DSL_SPECIFICATION.md` (§7.7), `COOKBOOK.md`, `docs/cookbook/06_multi_protocol_orchestration.md`, `cookbook/recipes/06_multi_protocol/14_ldap_crud_and_tls.yaml`.

### 67B. Full Write & Mutation Support for PostgreSQL — COMPLETED
- **Status:** **COMPLETED**
- **Goal:** Enable idiomatic write and state-setup workflows for PostgreSQL with connection pooling, `AuthProfile`, `TlsProfile`, automatic `trace_mode` secret/PII redaction, circuit-breaker classification, `hotpath-rs` instrumentation, and `atlasuri validate --probe` support.
- **Completed Implementation:**
  - `PostgresStepConfig` & `PostgresDefaults` (`src/dsl/dsl_parser.rs`, `src/dsl/schema_check.rs`, `src/engine/state.rs`): added `operation` (`query`, `execute`, `transaction`, `ping`, `noop`), `query`, positional `params` (`$1, $2, ...`), `statements` (`PostgresStatement`), `transaction`, `max_rows`, and `max_bytes` (`10 MiB` default, `1..=1 GiB`).
  - `PostgresExecutor` (`src/engine/postgres.rs`): implemented parameterized writes (`INSERT`/`UPDATE`/`DELETE`/`UPSERT`/`RETURNING`), atomic `BEGIN ... COMMIT` transaction blocks with automatic rollback on failure, native PostgreSQL type decoding (`BOOL`, `INT2`/`INT4`/`INT8`, `FLOAT4`/`FLOAT8`, `JSON`/`JSONB`, `UUID`, `TIMESTAMPTZ`/`TIMESTAMP`/`DATE`, `TEXT[]`/`INT4[]`/`INT8[]`), uniform `{ row_count, rows_affected, committed?, rows }` response shape, `postgres://noop`, and `#[hotpath::measure]` instrumentation.
  - Error classification & redaction (`src/engine/error.rs`, `compiler.rs`, `worker.rs`, `probe.rs`): preserved `sqlx::Error` classification through `classify_anyhow_error` (`28*` auth / `23505` / `42*` -> `business`; pool timeout / IO / `08*` / `53*` / `40001` / `40P01` -> `system`), scrubbed `postgres.params` / `postgres.statements` / `postgres.query`, and skipped `postgres://noop` in `--probe`.
- **Verification:**
  - `cargo test --lib postgres`: 3/3 passed; `cargo check --all-targets --features hotpath-alloc` passed.
  - `tests/postgres_write_test.rs`: 2/2 passed (schema, `noop`, secret scrubbing, `sqlx::Error` classification, and live Podman PostgreSQL 15 TLS + mTLS with auto-generated certs: `--probe`, untrusted-CA & wrong-auth negative checks, `INSERT RETURNING`, `UPSERT`, `UPDATE`, `DELETE`, atomic `transaction` commit & rollback, `23505` circuit-breaker isolation, `max_rows` cap, and 3-VU faker batch + cleanup).
  - Docs & Cookbook synced: `DSL_SPECIFICATION.md` (§7.4), `COOKBOOK.md`, `docs/cookbook/06_multi_protocol_orchestration.md`, `cookbook/recipes/06_multi_protocol/15_postgres_writes_and_transactions.yaml`.

### 67C. Full Write & Mutation Support for Cassandra
- **Status:** **COMPLETED**
- **Goal:** Enable idiomatic write and state-setup workflows for Cassandra with connection pooling, `AuthProfile`, `TlsProfile`, automatic `trace_mode` secret/PII redaction, circuit-breaker classification, and `atlasuri validate --probe` support.
- **Completed Implementation:**
  - Dedicated `src/engine/cassandra.rs` module with `CassandraDefaults`, `CassandraStepConfig`, `CassandraStatement`, `cql` protocol alias, and `#[hotpath::measure]` instrumentation across hot paths (`--features hotpath-alloc` verified).
  - Typed CQL `rows` decoding (`cql_value_to_json`) into `body_json` (`{ "row_count": <n>, "rows_affected": <n>, "applied": <bool?>, "rows": [...] }`), preserving leading-zero strings (`"00123"`) and Unicode, plus LWT `[applied]` extraction (`IF NOT EXISTS` / `IF`).
  - Prepared statement positional `?` parameter binding (`json_to_cql_value`) supporting primitives, collections, and JSON blobs (`text`/`blob`), `LOGGED`/`UNLOGGED`/`COUNTER` `BATCH` execution, configurable `consistency` & `serial_consistency`, `max_rows`/`max_bytes` guardrails, and `cassandra://noop` (`operation: noop`).
  - Cosmos NoSQL-aligned error handling (`FailureClass::Business` for auth/syntax/invalid/max_rows vs `FailureClass::System` for timeouts/transport/overloaded), secret scrubbing in `compiler.rs` & `worker.rs`, and `validate --probe` support.
- **Verification:**
  - `tests/cassandra_write_test.rs`: 2/2 passed (offline schema/noop/redaction/error classification + live Podman Cassandra 5 TLS with auto-generated CA/JKS keystore: `--probe`, untrusted-CA/wrong-password negative checks, parameterized `INSERT`/`UPDATE`/`DELETE`, JSON `text` & `blob` columns, LWT `applied`, `LOGGED BATCH`, `max_rows` cap, invalid table, and 3-VU faker writes).
  - Docs & Cookbook synced: `DSL_SPECIFICATION.md` (§7.4), `COOKBOOK.md`, `docs/cookbook/06_multi_protocol_orchestration.md`, `cookbook/recipes/06_multi_protocol/16_cassandra_writes_lwt_and_batch.yaml`.

### 68. Azure Cosmos DB NoSQL Protocol Connector (Read & Write)
- **Status:** **COMPLETED**
- **Goal:** Add pure-Rust Azure Cosmos DB NoSQL API support using `azure_data_cosmos` and existing `azure_identity` / `azure_core` crates, emitting the uniform `rows` / `row_count` response shape.
- **Completed Implementation:**
  - Pure-Rust `azure_data_cosmos = { version = "1.1.2", features = ["key_auth", "unstable_patch", "control_plane"] }` with pooled `CosmosClient` reuse in `PoolManager` keyed by `(endpoint, database, auth_fingerprint, tls_fingerprint, routing_fingerprint)` and bounded shutdown.
  - Shared `AuthProfile::AzureEntra` (`managed_identity`, `workload_identity`, `client_secret`, `client_certificate`, `azure_cli`, `developer_tools`) plus `Bearer` / `ApiKey` master key and `connection_string` (`AccountEndpoint=...;AccountKey=...`) with encryption, masking, and automatic `AccountKey=` / `SharedAccessKey=` redaction.
  - `ConnectionProtocol::Cosmos` (aliases `cosmos_nosql`, `cosmosdb.nosql`) with `endpoint`, `database`, `container`, `region`, `preferred_regions`, and `allow_emulator_tls` (`ServerCertificateValidation::RequiredUnlessEmulator` for local loopback emulators). Custom CA / mTLS PEM files fail loudly on the SDK data plane while preserving custom-CA support on the signed HTTPS `GET /dbs` probe.
  - Step operations (`read_item`, parameterized `query_items`, `create_item`, `upsert_item`, `replace_item`, `patch_item` with filter predicate & strategy, `delete_item`, `transactional_batch` with atomic rollback reporting, `noop`), uniform `rows` / `row_count` / `rows_affected` response shape, `request_charge`, `activity_id`, `etag`, `session_token`, and `10 MiB` default `max_bytes` / optional `max_rows` guardrails.
  - Streaming `data_sources` (`source: cosmos` / `cosmos_nosql`) into temp NDJSON files wrapped in `MappedDataSource` with `config.cosmos` forwarding via `PoolManager::with_cosmos_defaults` and `iterations: until_eof` support.
  - Disabled SDK-internal `429` retries (`max_retry_count = 0`); Atlasuri fails fast when `retry:` is unset (`error_kind: "rate_limited"`, `FailureClass::System`) and honors `x-ms-retry-after-ms` when `retry:` is configured. Classifies `404`/`409`/`412` as `business` and `429`/`408`/`5xx`/transport as `system` for circuit breaking.
  - Admin UI `ProfilesPage.tsx` support for `azure_entra` auth profiles and `cosmos` connection profiles.
- **Verification:**
  - `tests/cosmos_test.rs`: 7/7 passed (parser/schema/profiles, secret encryption/redaction, `noop` + aliases, custom CA loud error, `429` fail-fast vs `Retry-After`, `404`/`409`/`412` business vs `503` system circuit breaker, `max_rows`/`max_bytes`, 4-VU pool reuse, `--probe` custom CA regression).
  - Live Podman Cosmos DB Linux Emulator (`EN20261202`, HTTPS `8081`) `tests/cosmos_live_test.rs`: passed in 2.64s (probe, JSON fixture write/read/assert with `"00123"` & `"café-日本語"`, `source: cosmos` streaming `until_eof`, 3×3 multi-VU faker random inserts, upsert/replace `If-Match`/patch filter/`transactional_batch`/cross-partition/delete, `409`/`412`/`404`/rollback/`max_rows`, temp DB & container cleaned up).
  - Live Azure `evento1` (`cptest`, `Central US`) `tests/cosmos_live_test.rs`: passed in 15.78s (all scenarios above plus invalid-key probe rejected and Entra ID `azure_cli` token acquired & hit wire returning `403/5301` pending RBAC data-plane role; temp DB deleted, `[]` remaining).
  - Admin UI: `npm --prefix ui run typecheck && npm --prefix ui test && npm --prefix ui run build` passed (14/14 test files, 50/50 tests).
  - Docs & Cookbook synced: `cookbook/recipes/06_multi_protocol/10_cosmos_nosql_crud_and_query.yaml`, `11_cosmos_nosql_file_feed_and_faker.yaml`, `tests/fixtures/cosmos_input_data.json`, `COOKBOOK.md`, `docs/cookbook/06_multi_protocol_orchestration.md`, `DSL_SPECIFICATION.md` (§3.10, §4, §7.9), `ARCHITECTURE.md`, `README.md`.

### 69. Apache Solr Protocol Connector (Read & Write)
- **Status:** **COMPLETED**
- **Goal:** Add pure-Rust Apache Solr read and write support over `PoolManager`'s shared `reqwest::Client` pool, emitting the uniform `rows` / `row_count` response shape.
- **Completed Implementation:**
  - `ConnectionProfile` protocol `solr` (aliases `solrcloud`, `apache_solr`) with `base_url` / `endpoint` / multi-node `endpoints`, default `collection`, `headers`, `timeout`, `pool`, `AuthProfile` (Basic, Bearer, OAuth2 client-credentials + single-retry `401` refresh), and `TlsProfile` (TLS/mTLS). Embedded URL passwords are masked, preserved on update, and redacted in `Debug` and traces.
  - Lock-free `SolrNodeRing` in `PoolManager` providing round-robin routing with temporary unhealthy-node cooldown (default `10s`). Reads fail over on any transport error or HTTP `5xx`; writes fail over only on connect refusal (`is_connect()`) or HTTP `503` (never blindly duplicating post-connect write timeouts).
  - Read operations (`/select`): `q`, multiple `fq`, `fl`, `sort`, `rows`, `start`, `cursor_mark` (`cursorMark`), `def_type`, `qf`, classic facets (normalized `facet_fields` maps alongside raw `facet_counts`), `json_facet`, and `extra_params`, exposing `status`, `qtime_ms`, `num_found`, `row_count`, `rows`, and `next_cursor_mark`.
  - Write operations (`/update`): JSON `doc`/`docs`, raw XML (`xml` / `format: xml`), atomic field updates (`set`, `add`, `add_distinct`, `inc`, `remove`, `_version_`), `delete_by_id` (`id`/`ids`), `delete_by_query`, and explicit `commit`, defaulting to `softCommit=true` (overridable via `commit: true`, `commit_within_ms`, or `commit_mode: none`).
  - Streaming `data_sources` (`source: solr` / `solrcloud`) using `cursorMark` deep paging into temp NDJSON files wrapped in `MappedDataSource` (`iterations: until_eof`), bounded streaming `max_bytes` (`10 MiB` default, `1024..=1 GiB`) / optional `max_rows` guardrails, circuit-breaker classification (`4xx` `business`, `5xx`/transport `system`), `noop` mode, and `validate --probe` (`/{collection}/admin/ping` or `/admin/info/system`).
  - Admin UI `ProfilesPage.tsx` support for `solr` connection profiles (`base_url`, `endpoints`, `collection`, default headers).
- **Verification:**
  - `tests/solr_test.rs`: 5/5 passed (all 6 layers: parser/schema/profiles/masking/noop, `/select` + facets + JSON facets + writes/XML/atomic/delete/commit modes, multi-node failover + cooldown + no duplicate write on timeout, Basic/OAuth2 + 401 refresh + custom CA TLS probe + `max_rows`/`max_bytes` + HTML 502 + secret redaction, circuit breaker + `source: solr` `cursorMark` streaming + `--probe`).
  - Live Podman Standalone Solr (`docker.io/library/solr:9-slim`): `solr_live_standalone_end_to_end` passed in 0.73s (`--probe`, JSON fixture load preserving `"00123"` & `"Espresso Machine café-日本語"`, facets + JSON facets, atomic `set`/`inc`, XML `/update` + `delete_by_id`, negative `400`, `source: solr` `cursorMark` streaming `until_eof`, 3×3 multi-VU faker random inserts + cleanup).
  - Live Podman 2-Node SolrCloud + ZooKeeper (`cp-zookeeper:7.6.0` + 2 `solr:9-slim` replicas, `numShards=1&replicationFactor=2`): `solr_live_solrcloud_failover` passed in 3.09s (killed `atlasuri-solr-node1` mid-test; all 6 failover read/write steps succeeded automatically on `atlasuri-solr-node2`; all temp containers/networks cleaned up).
  - Admin UI: `npm --prefix ui run typecheck && npm --prefix ui test && npm --prefix ui run build` passed (14/14 test files, 50/50 tests).
  - Docs & Cookbook synced: `tests/fixtures/solr_input_data.json`, `cookbook/recipes/06_multi_protocol/12_solr_search_and_facets.yaml`, `13_solr_writes_atomic_and_feed.yaml`, `COOKBOOK.md`, `docs/cookbook/06_multi_protocol_orchestration.md`, `DSL_SPECIFICATION.md` (§3.2, §3.10, §7.10), `ARCHITECTURE.md`, `README.md`.

### 70. OLAP Arrow Flight & FlightSQL Connector (Read, Write & Data Source)
- **Status:** **COMPLETED**
- **Goal:** Add a pure-Rust `arrow-flight` / FlightSQL driver (`tonic` + `rustls`) for OLAP step reads/writes and streaming load-test `data_sources`, tested end-to-end against **DuckDB** in **Podman**.
- **Completed Implementation:**
  - Pure-Rust `arrow-flight` 55.2 (`flight-sql`), `arrow-array`, `arrow-schema`, and `arrow-ipc` aligned with `tonic` 0.12 / `prost` 0.13 (zero duplicate gRPC crates, zero C/C++ FFI).
  - `ConnectionProfile` protocol `arrow_flight` (alias `flight_sql`) with pooled gRPC channels and bounded single-flight Basic `Handshake` bearer token caching (`PoolManager`, `1024` max entries, preferring `authorization: Bearer` response header, single-retry refresh on `UNAUTHENTICATED`).
  - Step operations (`query`, `update`, `ingest`, `do_get`, `do_put`, `sql_info`, `noop`) with uniform JSON output (`row_count`, `rows`, `rows_affected`, `rows_read`, `rows_written`, `bytes_transferred`), lossless Arrow-to-JSON conversion (including `Int64`/`UInt64`, exact `Decimal128`/`Decimal256` strings, ISO-8601 temporals, Base64 binary, `Float` `NaN`/`Inf` strings, `List`, `Struct`, `Map`, `Dictionary`, and `Dense`/`Sparse` `Union`), and chunked JSON-to-Arrow writes.
  - Streaming `data_sources` (`source: arrow_flight` / `flight_sql`) writing one `RecordBatch` at a time to a temp NDJSON file wrapped in `MappedDataSource` (unlinked on drop) with `until_eof` support.
  - Configurable `max_bytes` (default `10 MiB`, range `1024 B`–`1 GiB`) and optional `max_rows` (up to `10,000,000`) persisted in `SqlStore` and editable via DSL, `GET`/`PUT /api/v1/admin/settings/flight`, Admin UI Dashboard card, and MCP `get_flight_limits` / `update_flight_limits`.
  - Circuit-breaker classification (`UNAVAILABLE`/`DEADLINE_EXCEEDED`/`RESOURCE_EXHAUSTED`/`INTERNAL`/`UNKNOWN` -> `system`; SQL/schema -> `business`), automatic secret redaction, and `atlasuri validate --probe` (`GetSqlInfo` with `GetFlightInfo` fallback).
- **Verification:**
  - `cargo test --lib arrow_flight`: 3/3 passed.
  - `tests/arrow_flight_test.rs`: in-process wire suite (17 Arrow types, multi-endpoint, `update`, `ingest`, `sql_info`, `noop`, auth handshake caching + refresh, TLS + live `--probe`, secret redaction, `max_rows` loud failure, circuit breaker, 50,000-row streaming across 5 cycles with bounded pool/token cache/RSS, REST + MCP flight limits).
  - Live Podman DuckDB (`docker.io/gizmodata/gizmosql:latest-slim`, DuckDB v1.5.6) `tests/arrow_flight_podman_test.rs` with `--features hotpath-alloc`: live `--probe`, `DROP`/`CREATE`/`INSERT`/`SELECT` (9/9 type assertions), `sql_info` (Union Dense), and 4-VU × 2,000-row `data_sources` load test (2000/2000 steps passed in 0.14s; RSS before `46.95 MiB`, after `52.17 MiB`, delta `5.22 MiB`).
  - Admin UI: `npm --prefix ui run typecheck && npm --prefix ui test && npm --prefix ui run build` passed (14/14 test files, 50/50 tests).
  - Documentation synced in `DSL_SPECIFICATION.md` (§3.10, §7.8, §12.3), `COOKBOOK.md` (recipe 6.9), `docs/cookbook/06_multi_protocol_orchestration.md`, `cookbook/recipes/06_multi_protocol/09_arrow_flight_olap.yaml`, `ARCHITECTURE.md`, and `README.md`.

### 71. Admin UI Tabbed Settings Modal (Theme, Relative Font Scale & Typography)
- Added browser-local General settings for theme, text size, code size, font stacks, number alignment, and table density. Verified live preview, reload, and reset in the browser.
- **Goal:** Add a **Settings** entry at the bottom of the left navigation sidebar (`ui/src/components/AppShell.tsx`) opening a tabbed Settings dialog (`Dialog` + `Tabs`) with live preview, combining **Theme + Typography** controls under **General** without altering routing, state, or functional behavior.
- **Sidebar & Tabbed Dialog (`ui/src/components/AppShell.tsx`):**
  - Place a **Settings** icon/button in the bottom sidebar footer (above the version row, with tooltip in collapsed `w-16` mode) that opens a tabbed Settings modal (`General`, extensible for future tabs such as `Telemetry` / `Shortcuts`).
  - Keep existing routing (`App.tsx` tabs) and active page state intact so users preview font and theme changes live without losing scroll position or filters.
- **Theme + Font Controls (`General` Tab):**
  - **Theme:** Consolidate `Light`, `Dark`, and `System` (`prefers-color-scheme`) alongside optional contrast/palette presets in `ui/src/index.css`.
  - **Relative Font Scale:** Provide bounded presets (`90%`, `100%`, `108%`, `115%` or slider with reset-to-default) rather than unbounded CSS `zoom` (which breaks Recharts hit-testing and fixed popovers).
  - **Code / Trace Payload Font Scale:** Include a separate font-size slider (`--code-font-scale`) for `<pre>` / monospace code and trace payload blocks (`StepTimeline.tsx`, YAML/JSON viewers).
  - **Font Attributes:** Allow selecting `--font-sans` (System UI / Humanist / Geometric local stacks — no external CDN dependency for air-gapped environments), `--font-mono` (code/payload stack), `tabular-nums` toggle (default on), and compact/comfortable table density.
- **Adaptability & Zero-Side-Effect Hardening:**
  - Migrate the ~108 hardcoded `text-[10px]`–`text-[24px]` classes across `RunInspector.tsx` (43), `DashboardPage.tsx` (20), `StepTimeline.tsx` (15), etc. to `rem` or `calc(... * var(--ui-font-scale))` tokens (and update `DashboardPage.test.tsx` class assertions) so dense telemetry text scales uniformly without widening sidebar chrome or clipping `h-5` badges.
  - Pass `--ui-font-scale` into `MetricsCharts.tsx` Recharts tick/legend `fontSize` props so SVG charts scale cleanly with DOM text.
  - Persist settings in browser-local `localStorage` (`atlasuri-ui-settings`) with schema validation, safe fallback to current theme (`dark`) and default font on corrupt JSON or blocked storage, and a `Reset to Defaults` button.

### 72. Retain Last Selected UI Options & Environment State
- The browser restores environment selections, run and case filters, and comparison inputs. A deleted or unavailable environment falls back to default. Verified navigation and reload in the browser.
- **Goal:** Remember the user's last selected options across Admin UI views instead of resetting to `"default"` on every page load or tab switch.
- **Scope:** Persist the last selected `environment` in **Profiles & Connections** (`ProfilesPage.tsx`), plus active filters/selections across **Test Runs**, **Test Cases**, and **Compare**, in browser-local `localStorage` with safe fallback to `"default"` if the stored environment no longer exists.

### 73. Delete / Remove Environment in Profiles & Connections
- Added confirmation and an environment deletion route. The API protects default and returns HTTP 409 for non-empty environments. Verified 409 and 204 against a live local server.
- **Goal:** Allow users to delete an environment from **Profiles & Connections** (`ProfilesPage.tsx` + backend API).
- **Scope:** Add a delete action with confirmation dialog; handle or warn on referential dependencies (profiles/connections/variables scoped to that environment, returning `409 Conflict` or offering cascade/cleanup) and clear the stored selection if the active environment is deleted.

### 74. Test Case Run Parameter Prompt (Path, Query, Header & Remembered Values)
- Added the managed test case input prompt and launch overrides. Verified template substitution, query encoding, and header replacement against a live HTTP target.
- **Goal:** When running a test case that defines input parameters or `{{...}}` placeholders (e.g., `GET https://somehost/caliber/{{gun}}`), open a parameter prompt dialog before execution.
- **Scope:** Parse and display key-value pairs for **path**, **query**, **header**, and template variables with their defaults, allow editing/adding values, and persist the last entered values per test case in `localStorage` for repeated runs.

### 75. Replay Dialog: Pre-Listed Variables, Auto-Fit Sizing & Body Override
- Replay lists variables from the original run and can override a named HTTP request body in JSON or raw text. Verified both body formats against a live HTTP target.
- **Goal:** Improve **Replay with Overrides** (`ReplayDialog.tsx`) in **Test Executions** for fast, scroll-free editing.
- **Scope:** Pre-populate all variables used in the original run as editable rows (with ability to add new variables), auto-fit/expand the dialog height and width to content (within viewport bounds), and add a dedicated **Request Body** override editor (e.g., JSON/raw POST body).

### 76. Replay Dialog: HTTPie-Style Live Request Editor (`Params`, `Headers`, `Auth`, `Body`, `Variables`) & Visible Current Config — COMPLETED
- Implemented per-step `requests` overrides (`params`, `remove_params`, `headers`, `remove_headers`, `auth_profile`, `clear_auth_profile`, `body`, `clear_body`, `endpoint`, `path`) in `src/engine/request_overrides.rs` and `POST /api/v1/tests/runs/{id}/replay` (`src/admin/api.rs`) with conflict validation and secret redaction.
- Redesigned `ui/src/components/ReplayDialog.tsx` with active step selector, HTTPie-style `Params` / `Headers` / `Auth` / `Body` / `Variables` tabs, toggleable key-value rows (`Original` / `Modified` / `Removed` / `Added` + blank add row), visible original execution config values, `Reset Overrides`, and non-clipping sticky footer.
- Verified via `cargo test --test admin_ui_test replay_` (6 live wire tests), `npm --prefix ui test` (14 test files, 49 tests), live browser verification against a local Atlasuri server + HTTP echo target, and updated `DSL_SPECIFICATION.md`.

### 29. MCP Dataset Upload Tool (`upload_data_source`, `update_data_source`, `delete_data_source`) — COMPLETED
- Added `upload_data_source`, `update_data_source`, and `delete_data_source` MCP tools (`src/mcp/data_sources.rs`) supporting both `McpBackend::Embedded` and `McpBackend::Remote`, plus `PUT /api/v1/data-sources/{id_or_name}` (`src/admin/data_sources_api.rs`) and `SqlStore::update_data_source` (`src/engine/storage/sql_store.rs`).
- Enforced `ATLASURI_MCP_UPLOAD_ROOTS` canonical path allow-list (blocking unset env and path traversal), `10 MiB` inline `content` cap, `ATLASURI_MAX_FEED_BYTES` streaming limit, optional `sha256` verification, `0444` immutability, `409 Conflict` duplicate-name guard, and active-run `409 Conflict` delete/replace guard.
- Verified via `cargo test --test mcp_data_sources_test` (5 tests including 5M-row CSV streaming, Unicode CSV, `RunManager` execution on `dataset://`, negative security/validation cases, and live TCP `McpBackend::Remote` wire test), `cargo test --test mcp_transports_test`, `cargo test --test data_feed_ha_test`, and `cargo test --lib dsl::`, and updated `DSL_SPECIFICATION.md` §12.3.

### 48. Add `config.grpc.preserve_proto_field_names` Option for gRPC JSON Responses — COMPLETED
- Added `preserve_proto_field_names: Option<bool>` to `GrpcDefaults` (`src/dsl/dsl_parser.rs`) with automatic `schema_check.rs` allow-listing, typed global variable resolution, and distributed `ExecutionPlan` serialization.
- Wired `prost_reflect::SerializeOptions::new().use_proto_field_name(true)` via `dynamic_message_to_json` across unary responses, server-streaming messages, and decoded `grpc-status-details-bin` (`json.details`) in `src/engine/grpc.rs`, preserving canonical `camelCase` as the default when omitted or `false`.
- Verified via `src/engine/grpc.rs` unit tests, `src/dsl/tests.rs` (`test_68_grpc_preserve_proto_field_names_dsl_and_validation`), live wire TCP `RunManager` integration tests (`real_grpc_preserve_proto_field_names_unary_streaming_and_details` in `tests/v02_integration_test.rs`), and full regression runs; updated `DSL_SPECIFICATION.md` (§3.6, §7.3) and `COOKBOOK.md`.

### 77. Decoupled Distributed Adaptive Control-Loop Timer & Smooth RPS Aggregation — COMPLETED
- Added `uint64 bucket_duration_ms = 15;` to `MetricBucketProto` (`proto/atlasuri_cluster.proto`, `src/cluster/proto.rs`) and `normalized_rps: Option<f64>` to `WindowSample` (`src/engine/adaptive_controller.rs`), preserving backward-compatible wall-clock fallback when `bucket_duration_ms == 0` or `normalized_rps` is `None`/invalid.
- Updated `WorkerAgent` (`src/cluster/worker_agent.rs`) to track per-shard `last_bucket_drain_at`, populate `bucket_duration_ms` on heartbeat and final drains, and sub-sample heartbeat intervals (`min(base, max(1s, eval_interval / 2))`) while running adaptive shards with `eval_interval <= 5s`.
- Refactored `ManagerGrpcService` (`src/cluster/manager_grpc.rs`) to run a dedicated per-run `tokio::time::interval(evaluation_interval)` ticker (`spawn_adaptive_ticker`, cancelled on `try_finalize_run` and manager `shutdown`), keeping `heartbeat_and_report` purely ingestion + command lookup, and deduplicating `bucket_duration_ms` per `(shard_id, bucket_start_ms)` via `ShardWindowAccumulator`.
- Verified via unit tests (`engine::adaptive_controller` 10/10, `cluster::worker_agent` 1/1, `cluster::manager_grpc` 7/7), `distributed_adaptive_load_test` (4/4; staggered heartbeats `cv=0.0082`, `max/min=1.020`), and live Podman distributed test (`1` Manager + `2` staggered Workers + Postgres + `go-httpbin`: `9815/9815` passed, `mean=403.54 RPS`, `cv=0.0028`, `max/min=1.006`). Updated `specs/ADAPTIVE_LOAD_SPEC.md` and `specs/ADAPTIVE_SMOOTH_SAMPLING_SPEC.md`.

### 78. Dynamic Worker Rebalancing & Resilient Shard Failover (Functional + Load) — COMPLETED
- Added `config.resilience` (`ResilienceConfig` / `CompiledResilienceConfig` / `FunctionalRetryPolicy`) with strict schema checks and compile-time range/policy validation (`src/dsl/dsl_parser.rs`, `src/dsl/schema_check.rs`, `src/engine/state.rs`, `src/engine/compiler.rs`).
- Added idempotent SQLite & PostgreSQL migrations for `shard_epoch`, `reassignment_count`, `reassigned_from_worker_id`, `requeue_deadline_at`, and `is_elastic` on `run_shards`, `shard_epoch` on `run_metric_buckets`, and `shard_id`/`shard_epoch` on `step_traces`, plus atomic failover/fencing queries (`src/engine/storage/mod.rs`, `src/engine/storage/sql_store.rs`).
- Added gRPC `shard_epoch`, `drain_requested`, and `draining_shard_ids` (`proto/atlasuri_cluster.proto`, `src/cluster/proto.rs`), Coordinator `handle_lost_shard` / `rebalance_active_runs_once` (`src/cluster/coordinator.rs`), Manager stale-epoch fencing + winning-epoch aggregation + instant `SIGTERM` handoff (`src/cluster/manager_grpc.rs`), Worker epoch echo & graceful drain (`src/cluster/worker_agent.rs`), `AdaptiveController::notify_rebalance()` (`Hold("worker_rebalance")`), `RunSummary.rebalance` (also exposed in MCP `get_run_results`), and Prometheus counters (`atlasuri_shard_failovers_total`, `atlasuri_shard_rebalances_total`, `atlasuri_stale_epoch_rejections_total`).
- Verified via `dsl::` (78/78), `engine::adaptive_controller` (11/11), `dynamic_rebalance_test` (7/7), `cluster_coordination_test` (4/4), `distributed_cluster_test` (7/7), `distributed_adaptive_load_test` (4/4), `cookbook_test` (23/23), and live Podman Chaos A (`SIGTERM` failover `10/10`, `failover_count=1`, `stale_epoch_rejections=1`) & Chaos B (elastic join `9225/9225`, `elastic_scale_events=1`, `worker_rebalance` hold). Updated `DSL_SPECIFICATION.md` §3.11, `COOKBOOK.md` (Recipe `7.12`), `docs/cookbook/07_load_metrics_and_sla.md`, `specs/ADAPTIVE_LOAD_SPEC.md`, and `specs/DYNAMIC_REBALANCE_SPEC.md`.

### 79. Elastic Worker Autoscaling (KEDA/Prometheus, Scale Webhook & Local Podman Provisioner) — COMPLETED
- Added `worker_pool` and `priority` (`RunPriority::High|Normal|Low`) to `config.resilience` (`src/dsl/dsl_parser.rs`, `src/engine/state.rs`, `src/engine/compiler.rs`) with automatic `High` default for single-iteration functional runs and strict validation.
- Added `--tags KEY=VALUE` (`ATLASURI_WORKER_TAGS`) on `atlasuri worker` (`src/cli/parser.rs`, `src/main.rs`, `src/cluster/worker_agent.rs`), `worker_matches_pool` / `plan_run_shards_for_pool` (`src/cluster/placement.rs`), and `(priority DESC, fifo_idx ASC)` lane-isolated dispatching + pool-filtered rebalancing (`src/cluster/coordinator.rs`).
- Added `src/cluster/autoscaler.rs` (pure RFC-2104 HMAC-SHA256 signing/verification, `AutoscalerConfig::from_env`, `compute_desired_workers` clamped to `RunLimiter`, `compute_cluster_demand`, cooldown-guarded `ScaleWebhookClient`), `ManagerGrpcService::compute_adaptive_headroom_vus`, Prometheus gauges/counters (`atlasuri_cluster_adaptive_headroom_vus`, `atlasuri_cluster_desired_workers{pool=...}`, `atlasuri_cluster_vu_demand_ratio`, `atlasuri_scale_webhook_requests_total{outcome=...}`), and authoritative `run_shards` overlay inside `reconcile_autoscaler_once` (preventing premature scale-down before workers send their next heartbeat).
- Added built-in `atlasuri provisioner local|podman` (`src/cluster/provisioner.rs`) with constant-time HMAC verification, `event_id` dedup, `[min_workers, max_workers]` clamping, idle-first scale-down ignoring unmanaged workers, optional `allow_active_eviction`, and clean shutdown, plus `deploy/keda/worker-scaledobject.yaml`.
- Verified via `worker_autoscaler_test` (9/9), `dsl::` (78/78), `cluster::` (14/14), `dynamic_rebalance_test` (7/7), `distributed_adaptive_load_test` (4/4), `cluster_coordination_test` (4/4), `distributed_cluster_test` (7/7), `cookbook_test` (23/23), and live Podman (`postgres:15-alpine` + `go-httpbin` + `atlasuri provisioner local`: unsigned `401`, baseline `1` worker, 4x15-VU burst scaled `1 -> 3`, `4/4` runs Completed, idle scale-down `-> 1`, `webhooks ok=3 error=0 throttled=0`). Updated `DSL_SPECIFICATION.md` §3.11, `README.md`, `COOKBOOK.md` (Recipe `7.13`), `docs/cookbook/07_load_metrics_and_sla.md`, `specs/ADAPTIVE_LOAD_SPEC.md`, and created `specs/AZURE_E2E_VALIDATION_PLAN.md` for validating Items #77, #78, and #79 together in Azure.
