# evento Product Backlog

## Index

### Not Started
- **15.** [Async Observation & Additional Protocols](#15-async-observation--additional-protocols--partially-completed-kafka-observe--grpc-unaryserver-streaming-completed) *(Partially Completed: Cassandra `json.rows`, gRPC client/bidi streaming, and JMS/AMQP remain; Kafka `mode: observe` and gRPC unary/server-streaming are completed)*
- **17.** [Packaging & Developer Experience](#17-packaging--developer-experience)
- **29.** [MCP Dataset Upload Tool (`upload_data_source`)](#29-mcp-dataset-upload-tool-upload_data_source)

- **40.** [Add TLS Support for Cassandra & Cosmos DB](#40-add-tls-support-for-cassandra--cosmos-db) - CassandraExecutor supports auth but not TLS; Cosmos DB (:10350) requires TLS configuration
- **41.** [Bug: Dashboard Unified Storage Card Displays `SQLite` When `storage_backend` is `PostgreSQL`](#41-bug-dashboard-unified-storage-card-displays-sqlite-when-storage_backend-is-postgresql)
- **42.** [Admin UI Typography, Font Hierarchy & Contrast Improvements on Cluster Stats](#42-admin-ui-typography-font-hierarchy--contrast-improvements-on-cluster-stats)
- **43.** [Bug: Event Hubs `azure_entra: workload_identity` (`OAUTHBEARER`) Times Out in `kafka_client.rs`](#43-bug-event-hubs-azure_entra-workload_identity-oauthbearer-times-out-in-kafka_clientrs)
- **44.** [Support Custom `ca_cert` from `tls_profile` in `ldap.rs`](#44-support-custom-ca_cert-from-tls_profile-in-ldaprs)
- **45.** [Declarative Run-Level Error Budget / SLA (`config.sla`)](#45-declarative-run-level-error-budget--sla-configsla)
- **46.** [Compile-Time Warning When `mode: observe` Is Used in a Load Test](#46-compile-time-warning-when-mode-observe-is-used-in-a-load-test)
- **47.** [Expose Read-Only Built-In VU & Run Metadata (`${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, `${$env}`)](#47-expose-read-only-built-in-vu--run-metadata-vuid-vuiteration-runid-env)
- **48.** [Add `config.grpc.preserve_proto_field_names` Option for gRPC JSON Responses](#48-add-configgrpcpreserve_proto_field_names-option-for-grpc-json-responses)
- **49.** [Add Explicit Schema Typo Hint for `step_timeout` on Steps + Cookbook Example](#49-add-explicit-schema-typo-hint-for-step_timeout-on-steps--cookbook-example)
- **50.** [First-Class Step Pacing (`think_time`) Excluded from Wire Metrics](#50-first-class-step-pacing-think_time-excluded-from-wire-metrics)
- **51.** [Treat `delay: 0ms` / `0s` as a Valid No-Op](#51-treat-delay-0ms--0s-as-a-valid-no-op)
- **52.** [Add Unified Protocol-Agnostic `response.ok` Boolean](#52-add-unified-protocol-agnostic-responseok-boolean)
- **53.** [Compile-Time Error & Hint When `body:` Is Used on `grpc` Steps](#53-compile-time-error--hint-when-body-is-used-on-grpc-steps)
- **54.** [Standardize Protocol Naming (`postgres` & `https` Alias in `ConnectionProfile`)](#54-standardize-protocol-naming-postgres--https-alias-in-connectionprofile)
- **55.** [Sort Online Managers and Workers First in Cluster Topology UI](#55-sort-online-managers-and-workers-first-in-cluster-topology-ui)
- **56.** [Graceful `SIGTERM` Node Deregistration for Sub-Second Rolling Updates](#56-graceful-sigterm-node-deregistration-for-sub-second-rolling-updates)
- **57.** [Default Worker-Shared `reqwest::Client` Pool for HTTP Steps](#57-default-worker-shared-reqwestclient-pool-for-http-steps)
- **58.** [Configurable PostgreSQL Storage Pool Size (`--db-max-connections` / `EVENTO_DB_MAX_CONNECTIONS`)](#58-configurable-postgresql-storage-pool-size---db-max-connections--evento_db_max_connections)
- **59.** [Heap Profiling in Release Images (`-profiling` / `jemalloc_pprof`)](#59-heap-profiling-in-release-images--profiling--jemalloc_pprof)
- **39.** [Left-Hand Navigation Menu Reorganization] - Group Test Runs, Test Cases, and Compare under Test Section - Group Data Sources and Profiles under Profile Section - Group Cluster and Dashboard under Operations Section
### Deferred
- **28.** [Time-Series Graphs for Load Tests in Admin UI — DEFERRED](#28-time-series-graphs-for-load-tests-in-admin-ui--deferred)
- **35.** [Geometric / Exponential Skip Reservoir Sampling for Streaming Feeds — DEFERRED](#35-geometric--exponential-skip-reservoir-sampling-for-streaming-feeds--deferred)

### Completed
- **1.** [Run-Level Wall-Clock Duration & Lifecycle Timestamps](#1-run-level-wall-clock-duration--lifecycle-timestamps--completed)
- **2.** [Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage)](#2-per-run-resource-utilization-stats-cpu-memory-network-storage--completed)
- **3.** [Real Per-VU Progress & Operational Breakdown](#3-real-per-vu-progress--operational-breakdown--completed)
- **4.** [Run-Level Throughput & Latency Summary Card in Admin UI](#4-run-level-throughput--latency-summary-card-in-admin-ui--completed)
- **5.** [Duration-Based VU Looping & Ramp-Up Pacing](#5-duration-based-vu-looping--ramp-up-pacing--completed)
- **6.** [Strict YAML Unknown-Key Warnings](#6-strict-yaml-unknown-key-warnings--completed)
- **7.** [Data Sources (`csv`, `json`, `database`) & Initial Variable Seeding](#7-data-sources-csv-json-database--initial-variable-seeding--completed)
- **8.** [End-of-Run Business Rules (`validation.business_rules`) & `track_metric`](#8-end-of-run-business-rules-validationbusiness_rules--track_metric--completed)
- **9.** [Typed Context Values or Rhai Type Helpers](#9-typed-context-values-or-rhai-type-helpers--completed)
- **10.** [Configurable Non-2xx Handling (`extract` & `validate` on 4xx/5xx)](#10-configurable-non-2xx-handling-extract--validate-on-4xx5xx--completed)
- **11.** [Strict Unresolved-Variable Mode](#11-strict-unresolved-variable-mode--completed)
- **12.** [Comprehensive Test Matrix Expansion (`TESTING_GUIDELINES.md`)](#12-comprehensive-test-matrix-expansion-testing_guidelinesmd--completed)
- **13.** [Compound `validate` Expressions (`&&`, `||`, Regex, and `null` Assertions)](#13-compound-validate-expressions---regex-and-null-assertions--completed)
- **14.** [Non-Blocking `delay` & Conditional `poll` (`until`) Steps](#14-non-blocking-delay--conditional-poll-until-steps--completed)
- **16.** [Security, Auth, API Pagination & Sled Retention](#16-security-auth-api-pagination--sled-retention--completed-apimcp-auth-pagination-retention--prometheus-metrics-admin-ui-sso-login-deferred) *(Admin UI SSO login follow-up remains)*
- **18.** [Headerless CSV Data Sources](#18-headerless-csv-data-sources--completed)
- **19.** [Admin UI Run Replay](#19-admin-ui-run-replay--completed)
- **20.** [Table of Contents for eDSL Specification](#20-table-of-contents-for-edsl-specification--completed)
- **21.** [Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation](#21-iteration-controls-data-source-exhaustion--loop-failure-continuation--completed)
- **22.** [Centralized Named Auth, Certificate & Connection Profiles](#22-centralized-named-auth-certificate--connection-profiles--completed)
- **23.** [Managed Test Cases, Suites & Scheduled Execution](#23-managed-test-cases-suites--scheduled-execution--completed)
- **24.** [Namespaced Scoped Global Variables (`ProfileKind::Variables`)](#24-namespaced-scoped-global-variables-profilekindvariables--completed)
- **25.** [In-Process Continuous & On-Demand Profiling (Manager & Worker)](#25-in-process-continuous--on-demand-profiling-manager--worker--completed)
- **26.** [Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability](#26-memory-mapped-data_sources-ha-leasing-pluggable-blob-store-mcp-discovery--grafana-observability--completed)
- **27.** [Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage)](#27-live-in-run-telemetry--test-run-progress-run-duration-throughputlatency-resource-usage--completed)
- **30.** [Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed`](#30-bug-runinspector-does-not-re-fetch-summary-when-a-run-transitions-from-running-to-completed--completed)
- **31.** [Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI](#31-runtime-editable-server-concurrency-limits-max_active_vus-max_concurrent_runs-in-admin-ui--completed)
- **32.** [Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP)](#32-standardized-run-test-case--suite-comparison-with-ai-generated-inferences-admin-ui--rest--mcp--completed)
- **33.** [Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE)](#33-zero-memory-shuffling-with-small-domain-feistel-bijections-cycle-walking-fpe--completed)
- **34.** [Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar)](#34-elias-fano-quasi-succinct-byte-offset-index-for-mappeddatasource--on-disk-sidecar--completed)
- **36.** [Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI](#36-readable-deduplicated-run-failure-summary--passfail-breakdown-in-admin-ui--completed)
- **37.** [Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `evento server` (LDAP / `RunManager`)](#37-bug-can-call-blocking-only-when-running-on-the-multi-threaded-runtime-panic-in-evento-server-ldap--runmanager--completed)
- **38.** [Poll Timeout and Run Limit Diagnostics](#38-poll-timeout-and-run-limit-diagnostics--completed)
- **39.** [Admin UI Page Titles, Tables, Cards & Theme Styling](#39-admin-ui-page-titles-tables-cards--theme-styling--completed)

---

## P0 — Run & VU Operational Telemetry (Admin UI + API + MCP) — COMPLETED

### 1. Run-Level Wall-Clock Duration & Lifecycle Timestamps — COMPLETED
- Recorded `started_at`, `completed_at`, and `elapsed_ms` in `RunOperationalStats` / `SledStore` (`run:<id>:meta`), exposed via `GET /api/v1/tests/runs/{run_id}`, `GET /api/v1/tests/runs/{run_id}/summary`, `evento run`, MCP `get_run_results`, and rendered in the Admin UI Run Duration card.

### 2. Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage) — COMPLETED
- Added background `sysinfo` `ResourceSampler` (`EVENTO_RESOURCE_SAMPLE_MS`, default 1s) tracking `avg_cpu_pct`, `peak_cpu_pct`, `avg_rss_mb`, `peak_rss_mb`, `net_rx_bytes`, `net_tx_bytes`, and `samples`, rendered in the Admin UI Resource Usage card.

### 3. Real Per-VU Progress & Operational Breakdown — COMPLETED
- Tracked per-VU `VuStats` (`vu_id`, `state`, `started_at`, `completed_at`, `elapsed_ms`, `steps_passed`, `steps_failed`, `avg_latency_ms`) and rendered proportional pass/fail progress bars, duration, step counts, and avg latency in the VU Instances table.

### 4. Run-Level Throughput & Latency Summary Card in Admin UI — COMPLETED
- Added `throughput_steps_per_sec` to `RunSummary` (`summarize_results_with_meta`), fetched `/summary` from `loadRunDetailsData`, and rendered Throughput, Total/Passed/Failed/Unrecovered counts, Error Rate, and `min/avg/p50/p95/p99/max` latency in the Admin UI Run Inspector.

---

## P1 — Load Engine & DSL Completeness

### 5. Duration-Based VU Looping & Ramp-Up Pacing — COMPLETED
- Separated `config.duration` (`run_duration_ms`) from `config.timeout` (`timeout_ms`, auto-extended when omitted for duration/ramp-up runs), rejecting invalid/zero values, `virtual_users == 0`, and `timeout < ramp_up + duration`.
- Added steady-state VU iteration looping until `ramp_up + duration` with immediate mid-iteration stop on duration expiry, continue-on-unrecovered-failure load semantics, per-iteration `ResettableCookieJar` / `VuContext` variable reset (keeping TCP/protocol pools warm), and `iter:{}`-scoped Sled result keys.
- Implemented `linear`, `step`, and `normal_distribution` VU startup pacing in `RunManager::execute` with cancellation-aware ramp-up wait and `failures_only` default `trace_mode` when `duration` is set.

### 6. Strict YAML Unknown-Key Warnings — COMPLETED
- Added recursive YAML schema key validation and Levenshtein typo suggestions in `src/dsl/schema_check.rs` (handling YAML anchors/`<<` merges while allowing `x-` extension keys and arbitrary user-data maps such as `headers`, `params`, `body`, `extract`, `metadata`, `with`, `fields`, `dimensions`, `mock.response.*`, and JSON schemas).
- Enforced strict unknown-key rejection across `TestPlan::from_yaml_str`, `ModuleDefinition::from_yaml_str`, CLI `evento validate`/`evento run`, REST `POST /api/v1/tests/run`, and MCP `validate_dsl`/`run_test`, returning structured `unknown_keys` diagnostics with suggestions.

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

## P2 — Enterprise Protocols, Security & Distribution

### 15. Async Observation & Additional Protocols — PARTIALLY COMPLETED (Kafka Observe & gRPC Unary/Server-Streaming Completed)
- **COMPLETED** — Implemented Kafka `mode: observe` (`src/engine/kafka_observe.rs`, `within` temporal assertions, `since:` anchors, `expect:` matching, `max_scan_records`, and `tests/kafka_observe_container_test.rs` covering PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, SSL, mTLS, and OAUTHBEARER).
- Extract full rows (`json.rows`) in `CassandraExecutor`.
- Generic `gRPC` unary & server-streaming (`tonic`, `prost-reflect`, `protox`, Server Reflection, `DescriptorPool` cache, `config.grpc` defaults, TLS/mTLS, `grpc-status-details-bin` decoding) is **COMPLETED**; add client/bidirectional gRPC streaming and `JMS`/`AMQP` protocol executors.

### 16. Security, Auth, API Pagination & Sled Retention — COMPLETED (API/MCP Auth, Pagination, Retention & Prometheus `/metrics`; Admin UI SSO Login Deferred)
- **COMPLETED** — Added opt-in static Bearer tokens (`--auth-token` / `EVENTO_AUTH_TOKEN`, comma-separated rotation with constant-time `subtle::ConstantTimeEq` matching) and OIDC RS256/ES256 JWT validation (`--oidc-issuer` / `--oidc-audience`, `.well-known/openid-configuration` + cached `jwks_uri` auto-refresh on unknown `kid`) in `src/admin/auth.rs`, enforcing `401 Unauthorized` on REST `/api/*` while keeping `/health`, `/metrics`, and UI assets public, plus an Actix-web streaming auth proxy for MCP SSE (`src/mcp/server.rs`) and Bearer token forwarding across CLI `evento profiles`, `evento mcp`, and `evento-client`.
- **COMPLETED** — Added newest-first pagination and filtering (`limit`, `offset`, `namespace`, `state`, `env`) to `GET /api/v1/tests/runs` (keeping unparameterized bare calls backwards-compatible as `Vec<String>`) and MCP `list_runs`, plus Sled retention (`--retention-ttl`, default `30d`, `--retention-max-runs`, `--retention-sweep-interval`, background Tokio sweeper, `POST /api/v1/admin/retention/prune`, active `Submitted`/`Running` run protection, and strict `plan:`/`run:` key isolation preserving `profile:*` keys) in `src/engine/storage/sled_store.rs`.
- **COMPLETED** — Rebuilt the Admin UI in `ui/` using React 19, TypeScript, Vite, Tailwind CSS v4, `shadcn/ui`, Recharts, and `js-yaml` with zero external CDN dependencies, embedded into the `evento` binary via `rust-embed` (`ui/dist/`).
- **COMPLETED** — Exposed `GET /metrics` in Prometheus `0.0.4` text exposition format (`src/admin/metrics.rs`) tracking `evento_active_runs`, `evento_active_vus`, `evento_max_concurrent_runs`, `evento_max_active_vus`, `evento_runs_total{state,namespace,env}`, `evento_steps_total{protocol,status,namespace,env}`, `evento_step_duration_seconds`, `evento_http_requests_total{route,status}`, `evento_sled_runs_stored`, `evento_retention_pruned_runs_total`, and `evento_process_*` resource gauges without high-cardinality `run_id` labels.
- *Open follow-up:* Admin UI SSO / OIDC login flow (`ui/` browser sign-in gate).

### 17. Packaging & Developer Experience
- Add an in-browser YAML editor (`Validate` + `Run Now`) and report export (`JSON` / `JUnit`) to the `shadcn/ui` Admin UI (`ui/`).
- Publish `evento` to `crates.io` (`cargo install evento`).
- Add `x86_64-apple-darwin` cross-compiled binary target on `ubuntu-latest` or `macos-latest` so Intel Macs also get pre-built Homebrew binaries.

### 18. Headerless CSV Data Sources — COMPLETED
- Added `has_header` (boolean, default `true`) and optional `columns` (`Vec<String>`, `{ name: idx }`, or `{ idx: name }`) to `DataSource` in `src/dsl/dsl_parser.rs` for `source: csv`.
- Implemented positional fallback keys (`col_0`, `col_1`, ...) and strict uniform row-width validation across `src/engine/mapped_data_source.rs`, `src/engine/feed_store.rs`, `src/engine/data_source.rs`, and `DataFeedManifest` gRPC distribution (`proto/evento_cluster.proto`, `src/cluster/worker_agent.rs`).
- Validated `has_header` and `columns` in `src/dsl/schema_check.rs` and `src/engine/data_source.rs`, added `RunManager` + distributed cluster runtime tests (`tests/headerless_csv_and_iterations_test.rs`), added Cookbook Recipe 5.10 (`cookbook/recipes/05_data_sources/10_headerless_csv_columns_and_positional_keys.yaml`), and updated `DSL_SPECIFICATION.md`.

### 19. Admin UI Run Replay — COMPLETED
- Added `run:<id>:yaml` persistence (`SledStore::store_run_yaml` / `get_run_yaml`) across `POST /api/v1/tests/run`, replay, MCP `run_test`, and `evento run`, plus `replayed_from_run_id` lineage across `PlanMetadata`, `RunOperationalStats`, `RunSummary`, and `GET /api/v1/tests/runs/{run_id}` (`replayable` + `replayed_from_run_id`).
- Added single and batch replay endpoints (`POST /api/v1/tests/runs/{run_id}/replay`, `POST /api/runs/{run_id}/replay`, `POST /api/v1/tests/runs/replay`, `POST /api/runs/replay`) with optional `config` and `variables` overrides, `redact_map` secret protection on persisted plans, and explicit failure status codes (`404`, `422`, `400`, `429`, and `207 Multi-Status` for partial batch failures).
- Added single-run `Replay`, multi-select batch `Replay Selected`, `ReplayDialog` overrides, clickable status banner, and parent/child lineage links in `ui/` (`RunsPage.tsx`, `RunInspector.tsx`, `ReplayDialog.tsx`), covered by Vitest and end-to-end `tests/admin_ui_test.rs` runtime tests.

### 20. Table of Contents for eDSL Specification — COMPLETED
- Added a maintained `## Table of Contents` with clickable GitHub-style anchor links and RFC/implementation status markers (`Implemented`, `Partial`, `Planned`) at the top of `DSL_SPECIFICATION.md`, and reordered Section `3.4` (`Mock Resolution Strategy`) into proper sequence after `3.3`.
- Added `test_67_dsl_specification_toc_consistency` in `src/dsl/tests.rs` to verify that every non-fenced heading in `DSL_SPECIFICATION.md` appears in the Table of Contents and all anchor links resolve without drift.

### 21. Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation — COMPLETED
- Added `config.iterations` (`integer >= 1` or `"until_eof"`) and `data_sources[].repeat` (`"forever"` default | `"once"`) in `src/dsl/dsl_parser.rs`, `src/engine/data_source.rs`, `src/engine/worker.rs`, and `src/cluster/manager_grpc.rs` / `worker_agent.rs` so single-VU, multi-VU, and distributed cluster runs consume every row once and stop cleanly at EOF (or earlier `duration` deadline) without wrapping.
- Added System vs Business Failure Moving-Window Circuit Breaker (`config.circuit_breaker` via `src/engine/circuit_breaker.rs`, default-enabled on multi-iteration runs, plus `evento_circuit_breaker_trips_total` in `src/admin/metrics.rs`) distinguishing transport/`5xx`/gRPC outage failures from expected `4xx`/validation/script/recovered failures.
- Added `loop.continue_on_failure` (default `false`) and inner `do:` sibling `on_failure`/`on_success` transitions in `src/engine/compiler.rs` and `src/engine/worker.rs`, verified with `RunManager` runtime tests (`tests/headerless_csv_and_iterations_test.rs`, `tests/cookbook_test.rs`), Cookbook Recipes 3.11, 5.11, and 7.9, and `DSL_SPECIFICATION.md`.

### 22. Centralized Named Auth, Certificate & Connection Profiles — COMPLETED
- Implemented `src/profiles/` (`models.rs`, `secrets.rs`, `tls_validate.rs`, `store.rs`, `oauth.rs`) with environment-namespaced `auth_profiles`, `tls_profiles`, and `connections` (`(env, name) -> ("default", name)` fallback), AES-256-GCM at-rest encryption (`enc:v1:...` via `EVENTO_MASTER_KEY` or `0600` `<data_dir>/master.key`), pluggable `SecretResolver` (`env://` / `${VAR}`), cryptographic `rustls` + `x509-parser` TLS/mTLS validation, single-flight `OAuthTokenCache` (`oauth2_client_credentials` + generic `token_endpoint` with 401 refresh), and `409 Conflict` referential delete protection.
- Added worker-shared `PoolManager` (`src/engine/pool.rs`) wired through `RunManager`, `VuWorker`, `VuContext`, `DataSourceRegistry`, and all protocol executors (`http`/`https`, `grpc`, `postgres`, `ldap`, `kafka`, `cassandra`), plus eDSL `config.env`, `connection`, `path`, `auth_profile`, `tls_profile`, strict pre-run validation, CLI (`--profiles`, `--env`, `evento profiles ...`), REST API (`/api/v1/environments/...`, `/api/v1/profiles/validate-tls`), MCP tools (`list_profiles`, `create_profile`, `update_profile`, `delete_profile`, `validate_tls_profile`), Admin UI `Profiles` page + `ReplayDialog`/`RunInspector` env support, `DSL_SPECIFICATION.md`, and `COOKBOOK.md` Chapter 10.

### 23. Managed Test Cases, Suites & Scheduled Execution — COMPLETED
- Added `src/testcases/` (`models.rs`, `store.rs`, `suite_runner.rs`, `scheduler.rs`) with Sled-isolated `tc:*`, `suite:*`, `suiterun:*`, and `sched:*` storage, immutable `TestCaseVersion` snapshots (`v1`, `v2`, ...), `draft` (profile-tolerant) vs `active`/`archived` validation, `409 Conflict` delete protection (`?force=true`), `verify_story_tests`, first-class `Suite` execution (`concurrency` semaphore + `fail_fast` skip gate), and background `TestScheduler` (5/6-field cron + IANA `chrono-tz`, one-time `run_at`, overlap skip `skipped_overlap`, startup misfire skip `missed_on_restart`, 429 retry/`throttled`), plus `PlanMetadata`/`RunListItem` lineage (`test_case_id`, `test_case_version`, `suite_run_id`, `schedule_id`).
- Added REST endpoints (`/api/v1/testcases/...`, `/api/v1/suites/...`, `/api/v1/suite-runs/...`, `/api/v1/schedules/...`) in `src/admin/testcases_api.rs`, dual-mode CLI (`evento testcases / suites / schedules` with folder `import`/`export`), 11 MCP tools (`create_test_case`, `update_test_case`, `get_test_case`, `list_test_cases`, `delete_test_case`, `run_test_case`, `create_suite`, `list_suites`, `run_suite`, `schedule_test_case`, `verify_story_tests`), bounded Prometheus gauges/counters (`evento_test_cases_total`, `evento_suites_total`, `evento_schedules_enabled`, `evento_scheduled_runs_total`, `evento_suite_runs_total`), Admin UI `TestCasesPage.tsx` + `RunInspector.tsx` lineage links + Vitest/integration coverage, and docs (`DSL_SPECIFICATION.md`, `README.md`, `wiki/Admin-UI-and-Run-Replay.md`).

### 24. Namespaced Scoped Global Variables (`ProfileKind::Variables`) — COMPLETED
- Extended `src/profiles/` (`models.rs`, `secrets.rs`, `variables.rs`, `store.rs`) with `ProfileKind::Variables`, strongly-typed `VariableValue` (`string`, `integer`, `float`, `bool`), dotted namespace scopes (`*` or `[A-Za-z0-9._-]+`), two-dimensional `(env, test_namespace)` precedence resolution (`payments.checkout.smoke -> payments.checkout -> payments -> * -> default`), AES-256-GCM at-rest encryption + `[REDACTED]` masking/preserve-on-`PUT` for `secret: true`, variable-to-variable `{{other_var}}` graph resolution with DFS cycle detection + depth cap `8`, `SecretResolver` URI expansion, `profiles.yaml` `variables:` loader (shorthand scalar, typed/untagged object, multi-scope list), and in-memory cross-profile interpolation (`connections` + `auth_profiles`).
- Added `src/dsl/globals.rs` (`resolve_yaml_globals`) for injection-safe `serde_yaml::Value` AST parameterization over `config` and `data_sources` (guarding against `config.env` self-references and type mismatches), `config.variables` local seeding, `VuContext`/`VuWorker`/`RunManager` precedence & secret scrubbing across traces/status, non-secret `resolved_global_variables` + `secret_variable_names` audit snapshots in `RunOperationalStats`/`RunSummary`, REST CRUD (`/api/v1/environments/{env}/variables` + `POST /api/v1/tests/validate`), CLI `--kind variables` flags, dedicated MCP variable tools (`list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`) plus documented `create_profile`/`update_profile` variable schemas, Admin UI `ProfilesPage` Variables tab + `RunInspector` card, `DSL_SPECIFICATION.md` §3.9, and Cookbook Chapter 11 (`docs/cookbook/11_global_variables.md`).

### 25. In-Process Continuous & On-Demand Profiling (Manager & Worker) — COMPLETED
- Added opt-in `tokio-console` instrumentation (`console-subscriber` behind `--features tokio-console` + `--cfg tokio_unstable`, enabled via `--tokio-console` / `EVENTO_TOKIO_CONSOLE` / `TOKIO_CONSOLE_BIND` in `src/telemetry.rs` with clear warning when compiled without feature/cfg).
- Implemented on-demand `pprof` CPU profiling (`GET /debug/pprof/profile?seconds=1..300&frequency=1..1000&format=proto|flamegraph` with single-flight `Semaphore(1)` returning `409 Conflict`) and heap/stats profiling (`GET /debug/pprof/heap`, opt-in `--features profiling-heap` using `tikv-jemallocator` + `jemalloc_pprof` or `501 Not Implemented` with build/runtime instructions, plus `?format=stats` JSON in all builds) in `src/admin/pprof.rs`, protected by `ServerAuthConfig` in `src/admin/auth.rs` & `src/admin/server.rs`.
- Added opt-in Worker debug listener (`evento worker --debug-port <PORT> --debug-host 127.0.0.1` in `src/cluster/worker_debug.rs`) exposing open `/health` + bounded `/metrics` (`evento_worker_*`, zero `run_id` labels) and `EVENTO_WORKER_TOKEN`-protected `/debug/pprof/*` while preserving the zero-trust Worker invariant (no `DATABASE_URL` or `EVENTO_MASTER_KEY`).
- Covered in `tests/profiling_and_live_telemetry_test.rs` and documented in `ARCHITECTURE.md` and `DSL_SPECIFICATION.md`.

### 26. Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability — COMPLETED
- Implemented zero-copy `MappedDataSource` (`memmap2` + `csv::ByteRecord` + streaming JSON array/NDJSON byte-span indexer) and deterministic `ChaCha8Rng` `MappedSchedule` supporting `sample_size`, `max_uses` (including permutation-backed `random` + `max_uses`), `lease_batch_size`, `on_exhausted` (`stop_vu` | `fail`), `seed`, and `path: "dataset://<id_or_name>"`.
- Added pluggable content-addressed `FeedStore` (`file://` local/RWX PVC, `s3://` AWS S3, `az://`/`abfs://` Azure Blob Storage via `object_store`) with streaming upload limit `EVENTO_MAX_FEED_BYTES` (default `2 GiB`), `413 Payload Too Large` enforcement, `0444` atomic rename immutability, Secondary Manager cache-miss hydration, `data_sources` + `data_feed_leases` SQLite/PostgreSQL tables, and atomic `claim_data_feed_batch`.
- Extended `ClusterService` gRPC with `StreamDataSource` (`64 KiB` chunks + SHA-256 verification), `LeaseDataBatch`, `DataFeedManifest`, and `WorkerFeedMetricsDelta`, plus `FailoverClusterClient` and `WorkerFeedCache` refcounted cleanup.
- Added `/api/v1/data-sources` streaming REST CRUD endpoints (`409 Conflict` active-run delete guard), Admin UI `DataSourcesPage.tsx`, 3 MCP tools (`list_data_sources`, `inspect_data_source` hard-capped at 20 rows, `suggest_data_feed_config`), 4 Prometheus `evento_data_feed_*` metrics, `deploy/grafana/evento-dashboard.json` + `evento-alerts.yaml`, Cookbook Recipe 5.9, and `tests/data_feed_ha_test.rs` + `tests/mcp_data_sources_test.rs`.

### 27. Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage) — COMPLETED
- Added `LiveStatsInterval` (`1m`, `5m`, `10m`) configurable server-wide via `EVENTO_LIVE_STATS_INTERVAL` / `--live-stats-interval` (rejecting invalid values loudly at startup) and per-view in `RunInspector` (`src/engine/config.rs`, `src/cli/parser.rs`).
- Implemented `LiveRunRegistry`, `LiveVuTracker`, `compute_run_progress`, and `build_live_summary_from_store` (`src/metrics/live.rs`, `src/engine/manager.rs`, `src/engine/worker.rs`, `src/engine/data_source.rs`) streaming live `RunSummary` (`is_live`, `snapshot_at`, `live_interval`, `rolling_throughput_steps_per_sec`, cumulative metrics, latency percentiles, custom metrics, live host resources, VU states including `"Stopped"` on `stop_vu`, and `RunProgress` with phase, data-feed rows/remaining/%, and earlier-of-feed-or-duration ETA).
- Added `run_live_snapshots` persistence (`SqlStore` SQLite + PostgreSQL `ON DELETE CASCADE` under global retention `--retention-ttl`/`--retention-max-runs`/`--retention-sweep-interval`), distributed worker `ShardLiveStateProto` heartbeat deltas (`proto/evento_cluster.proto`, `src/cluster/manager_grpc.rs`), `GET /api/v1/tests/runs/{run_id}/summary?live=true&interval=...`, SSE `GET /api/v1/tests/runs/{run_id}/stream`, bounded Prometheus gauges `evento_run_progress_ratio` and `evento_data_feed_rows_remaining` + Grafana dashboard panels (`deploy/grafana/evento-dashboard.json`), and live MCP `get_run_results` & `list_runs` output (`src/mcp/server.rs`).
- Updated Admin UI (`RunInspector.tsx`, `RunsPage.tsx`, `App.tsx`) with SSE live card updates, `LIVE`/`STALE` badges, snapshot age ticker, interval selector, polling fallback on disconnect, `#run-progress-card`, and inline progress/ETA in `RunsPage`, verified with Vitest and `tests/profiling_and_live_telemetry_test.rs`.

### 28. Time-Series Graphs for Load Tests in Admin UI — DEFERRED
- Deferred: Grafana dashboards already cover graphs (`deploy/grafana/evento-dashboard.json`). Do not build Admin UI charts for now.
- Item 27 adds the progress gauges to Prometheus, so Grafana can show them.

### 29. MCP Dataset Upload Tool (`upload_data_source`)
- **Problem:** MCP has `list_data_sources`, `inspect_data_source`, and `suggest_data_feed_config`, but no upload tool. Agents must call `POST /api/v1/data-sources` (REST) to register a dataset.
- Add MCP tool `upload_data_source` with arguments `name`, `path` (file on the server host) or `content` (inline, small files only), `format` (`csv` | `json`, inferred from extension), `namespace`, `tags`, and optional `sha256`.
- Reuse the same streaming path as the REST endpoint: `EVENTO_MAX_FEED_BYTES` limit, SHA-256 content addressing, `FeedStore` backends (`file://`, `s3://`, `az://`), and `0444` immutability.
- Restrict `path` to an allow-listed directory (`EVENTO_MCP_UPLOAD_ROOTS`) to block path traversal and reading arbitrary host files. Cap inline `content` size (for example, 10 MiB).
- Return `id`, `name`, `row_count`, `byte_size`, `headers`, and `sha256`. Fail loudly on duplicate names (`409`), empty files, malformed CSV/JSON, and oversize payloads.
- Add `update`/`delete_data_source` tools with the active-run delete guard (`409 Conflict`).
- Cover with `tests/mcp_data_sources_test.rs` runtime tests (5M-row CSV, Unicode, empty file, oversize, traversal attempt, duplicate name) and document in `DSL_SPECIFICATION.md` §MCP.

### 30. Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed` — COMPLETED
- Fixed `ui/src/components/RunInspector.tsx` `useEffect` dependencies (`[run.run_id, stateInfo.isActive, run.completed_at]`) so terminal transitions re-fetch `/summary`, `/results`, and `/shards` in place without losing state or requiring a reload, surfaced `#run-summary-error-alert` instead of swallowing errors silently, added active-run polling in `App.tsx`, and verified with Vitest (`ui/src/components/RunInspector.test.tsx`).

### 31. Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI — COMPLETED
- Replaced plain `max_concurrent_runs` and `max_active_vus` fields on `RunLimiter` (`src/admin/server.rs`) with `AtomicUsize` / `AtomicU32` (`Acquire`/`Release` under `guard`), added `1..=10_000` / `1..=100_000` validation in `src/engine/config.rs` (including loud startup validation in `src/main.rs`), and allowed lowering below active counts without interrupting in-flight runs.
- Added `server_settings` persistence (`SqlStore` SQLite + PostgreSQL in `src/engine/storage/sql_store.rs`), startup CLI/env override precedence (`init_limiter_from_store`), `5s` background multi-Manager sync (`sync_concurrency_limits_from_store`), fail-closed `PUT /api/v1/admin/settings/concurrency` (`503` on DB error, `400` on invalid input) and `GET /api/v1/admin/settings/concurrency` (`src/admin/api.rs`), immediate Prometheus gauge reflection (`src/admin/metrics.rs`), and MCP tools (`get_concurrency_limits`, `update_concurrency_limits` in `src/mcp/server.rs`).
- Added the Dashboard **Server Concurrency Limits** card (`ui/src/pages/DashboardPage.tsx`, `ui/src/App.tsx`) showing live usage bars, source badge, `Over Limit` warning, inline edit form, and validation/error alerts, verified with Vitest (`ui/src/pages/DashboardPage.test.tsx`) and `tests/concurrency_limits_test.rs`.

### 32. Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP) — COMPLETED
- Implemented generic `server_settings` persistence (`SqlStore` SQLite + PostgreSQL) and `src/metrics/ai_provider.rs` supporting runtime-configurable **Local Small LLM** (Ollama / llama.cpp / LM Studio, default `llama3.2:3b`), **External LLM** (OpenAI-compatible), and `disabled` modes, encrypting stored API keys with `Aes256GcmCipher` (`enc:v1:...`), masking keys as `"[REDACTED]"`, falling back to `EVENTO_AI_*` environment defaults, and validating connections via `/v1/chat/completions` / Ollama.
- Implemented `src/metrics/compare.rs` producing `RunComparisonReport` across `run`, `test_case` (`id[@version]` + explicit `left_version`/`right_version` and `left_run_id`/`right_run_id` overrides with mismatch `400` and zero-run `404`), and `suite` (`suite_run_id` aggregate + per-member `added`/`removed`/`regressed`/`improved`/`unchanged` diffs), computing metric deltas, custom-metric/dimension diffs, business-rule diffs, VU/resource deltas, redacted `config_diffs`, deterministic bottleneck inferences, Markdown export (`render_comparison_markdown`), and redacted LLM narrative generation with graceful offline fallback.
- Exposed authenticated REST endpoints (`POST`/`GET /api/v1/tests/compare`, `GET`/`PUT /api/v1/admin/settings/ai-provider`, `POST /api/v1/admin/settings/ai-provider/test` in `src/admin/api.rs`), MCP tool `compare_results` (`src/mcp/server.rs`), and the Admin UI **Compare** tab (`ui/src/pages/ComparePage.tsx`, `ui/src/components/AppShell.tsx`, `ui/src/App.tsx`) with one-click launchers from `RunsPage.tsx` and `TestCasesPage.tsx`, verified with Vitest (`ui/src/pages/ComparePage.test.tsx`) and `tests/compare_results_test.rs`.

### 33. Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE) — COMPLETED
- Implemented `FeistelPermutation` and `FeistelSchedule` in `src/engine/feistel.rs` using Stafford SplitMix64 round mixing over `2^(2h) >= N` (`4` rounds for `half_bits >= 4`, `6` for `half_bits == 3`, and `10` for `half_bits <= 2`) with cycle-walking onto `[0, N)` for `N` from `1` up to `u64::MAX`, eliminating heap arrays (`sampled_spans`, `bounded_order`, `EpochShuffleCache`, `ShuffleDeck`), removing `rand_chacha` from `[dependencies]`, and using unbiased Lemire 128-bit range draws for unbounded `SamplingMode::Random`.
- Unified both `MappedSchedule` (`src/engine/mapped_data_source.rs`) and `LoadedTabularSource` (`src/engine/data_source.rs`) on `FeistelSchedule` (preserving file order for `sequential` without `sample_size` and deterministic Feistel slot order for `sequential` + `sample_size`), keeping `RowSpanProto` batches in `LeaseDataBatch` so Primary and Secondary Managers resume at `O(1)` cost from persisted `(rng_seed, next_cursor)` with zero array rebuilds.
- Added `proptest` bijection/schedule verification and chi-square uniformity tests in `src/engine/feistel.rs`, Criterion baseline benchmarks (`benches/feistel_schedule_bench.rs`), multi-VU wire HTTP + HA Manager crash-failover tests (`tests/feistel_schedule_test.rs`), and updated `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md` (noting keyed pseudorandom permutation scope and version-scoped `seed` determinism).

### 34. Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar) — COMPLETED
- Implemented pure-Rust broadword Elias-Fano indexing (`src/engine/elias_fano.rs`: `EliasFano`, `select_in_word` 6-step halving, `select_samples` + `select_overflow`, `get_pair`, `SpanEncoding::CsvContiguousStarts` for contiguous CSV and `InterleavedStartEnd` for JSON/NDJSON/gapped CSV) and replaced `Vec<RowSpan>` inside `MappedDataSource` (`src/engine/mapped_data_source.rs`) with `EliasFanoSpanIndex` and a contiguous `iter_spans` fast path for sequential slices.
- Added the portable checksummed `<sha256>.ef.v1` sidecar format (`EVEFIDX\0` header, `has_header`/line flags, dataset SHA-256 & byte size, headers JSON, trailing SHA-256), `FeedBlobStore` / `FeedStore` persistence & remote hydration (`src/engine/feed_store.rs`), self-healing fallback on miss/corrupt/version mismatch (without clobbering headerless `has_header: false` runs or writing to read-only mounts), gRPC `StreamDataSource(sidecar: true)` Worker hydration (`proto/evento_cluster.proto`, `src/cluster/manager_grpc.rs`, `src/cluster/worker_agent.rs`), and SQLite/PostgreSQL `data_sources.{index_format, index_byte_size}` migrations (`src/engine/storage/sql_store.rs`).
- Exposed `evento_data_feed_index_bytes{format}`, `evento_data_feed_index_build_seconds`, and `evento_data_feed_sidecar_total{result}` Prometheus metrics (`src/admin/metrics.rs`), `index_format`/`index_byte_size` in REST/MCP (`src/admin/data_sources_api.rs`, `src/mcp/data_sources.rs`) and Admin UI (`ui/src/pages/DataSourcesPage.tsx`, `ui/src/pages/DataSourcesPage.test.tsx`), Criterion benchmarks (`benches/elias_fano_index_bench.rs`), runtime tests (`tests/elias_fano_sidecar_test.rs`), and updated `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md`.

### 35. Geometric / Exponential Skip Reservoir Sampling for Streaming Feeds — DEFERRED
- **Status:** DEFERRED. Do not implement now. Do items 33 and 34 first.
- **Academic basis:** Vitter, *Random Sampling with a Reservoir* (Algorithm Z), and Jayaram et al., *Weighted Reservoir Sampling from Distributed Streams* (PODS / arXiv:1904.04126).
- **Technique:** To sample `k` items from a very large or unknown-size stream of `N` items, draw skip lengths from a geometric/exponential distribution. This skips many records at a time in `O(k · log(N/k))` random draws, not one random draw per row (`O(N)`).
- **Future application in `evento`:**
  - Streaming mode for files with 100M+ rows (for example, 50 GB) and for feeds read directly from S3/HTTP object storage without a full local download. Extract the `sample_size` rows in a single pass, without a full-file index.
  - Weighted workload sampling (for example, 80% "read" rows and 20% "checkout" rows) without building the full dataset.
- **Conditions to start this item:** datasets larger than `EVENTO_MAX_FEED_BYTES` (default `2 GiB`), a requirement to stream from object storage with no local disk or PVC, or a requirement for weighted row selection.
- **Notes for the future design:**
  - Deterministic HA: the same `seed` over the same immutable object (same SHA-256) must give the same sample. Persist the sampled offsets (an Elias-Fano index of `k` offsets, item 34) after the first pass, so failover does not repeat the stream read.
  - A single pass still reads the stream bytes. The skips save random draws and parsing work, not network transfer, unless the source supports HTTP range reads.

### 36. Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI — COMPLETED
- Implemented `FailureGroup`, `FailureGroupAggregator` (`MAX_FAILURE_GROUPS = 200` + `"Other errors (<N> distinct)"` overflow, UUID/hex/IPv4/IPv6 port/VU/iter/Tokio-task normalization with status-code and diagnostic preservation, `scrub_secret_substrings` safety), and single-line capped `format_run_failed_headline` (`X/Y VUs failed (A/B steps passed)` + up to 3 prioritized groups + `+M more error group(s)`) in `src/metrics/failure_summary.rs`.
- Wired `RunSummary.failure_groups` across all `trace_mode` settings (`full`, `failures_only`, `off`), `summarize_results_with_meta` (`src/metrics/mod.rs`), `StepTelemetryCollector` (`src/metrics/collector.rs`), `RunManager::execute` & `execute_shard_stateless` (`src/engine/manager.rs`, including non-step VU timeouts/panics, circuit breaker trips, and business rules without double-counting), live & terminal distributed gRPC shards (`proto/evento_cluster.proto`, `src/cluster/proto.rs`, `src/cluster/worker_agent.rs`, `src/cluster/manager_grpc.rs`, `src/metrics/live.rs`), and suite summary aggregation (`src/metrics/compare.rs`).
- Updated Admin UI (`ui/src/api/types.ts`, `ui/src/lib/format.ts`, `ui/src/components/RunInspector.tsx`) with single-line header truncation, a prominent `#run-failure-summary-banner` showing Pass vs Fail VU/step counts + proportional bar, a collapsible deduplicated error signature table (expanded for `<= 3` groups, collapsed for `> 3`) with clickable sample VU chips, and client-side legacy `; `-joined string deduplication.
- Covered in `tests/failure_summary_test.rs` (100-VU mixed pass/fail wire HTTP under `trace_mode: off` & `failures_only`, hard timeouts, business rules, secret scrubbing, and `/api/v1/tests/runs/{id}/summary` REST API), `ui/src/components/RunInspector.test.tsx`, `DSL_SPECIFICATION.md` (§3.5, §10.1), and `ARCHITECTURE.md`.

### 37. Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `evento server` (LDAP / `RunManager`) — COMPLETED
- **Problem:** Running `LDAP Stress - 100 VU` (`bd9dc8c0`) inside `evento server` panicked across VUs with `task ... panicked with message "can call blocking only when running on the multi-threaded runtime"`.
- **Root Cause & Fix:** `simple-ldap`'s `StreamDropWrapper::drop()` calls `tokio::task::block_in_place` when a search stream is dropped before reaching a closed/error state (e.g., on timeout or cancellation), which panics when executed on `actix-web`'s single-threaded (`current_thread`) worker runtime.
  - Added `multi_thread_runtime_handle()` and `RuntimeFlavor::MultiThread` guards in `RunManager::execute` and `execute_shard_stateless` (`src/engine/manager.rs`).
  - Captured and threaded a multi-threaded Tokio `run_runtime: tokio::runtime::Handle` through `AppState` (`src/admin/server.rs`), `TestExecutionContext` (`src/testcases/suite_runner.rs`), `src/admin/api.rs` (`/api/v1/tests/run`, `/api/v1/runs/{id}/replay`), `src/admin/testcases_api.rs`, `src/mcp/server.rs`, `src/mcp/testcases.rs`, and `src/cli/testcases.rs`.
  - Audited and hardened `src/engine/ldap.rs` with `resolve_ldap_pool` (for `search` and `ping`) and `collect_search_entries_pooled` (offloading `simple-ldap` `streaming_search` onto `multi_thread_runtime_handle()` across both `search` and search-then-bind `authenticate` whenever invoked from a `current_thread` runtime).
- Covered in `tests/ldap_actix_runtime_test.rs` (100-VU LDAP stress, mid-stream `StreamDropWrapper` timeouts, replay, and managed TestCase run through real multi-worker `actix_web::HttpServer`, plus direct `current_thread` `LdapExecutor` and `RunManager` tests).

### 38. Poll Timeout and Run Limit Diagnostics — COMPLETED

**Requirement**

Evento must report why a poll timed out and when a client can retry a submission rejected for capacity.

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
- **Capacity Rejection Diagnostics:** Enriched `LimitExceeded` (`src/admin/server.rs`) with `limit_name` (`max_concurrent_runs` | `max_active_vus`), `current_usage`, `configured_limit`, `requested`, dynamic `retry_after_secs` (computed from active permit deadlines via `try_acquire_with_hint`, clamped `1..=30s`, defaulting to `EVENTO_CAPACITY_RETRY_AFTER_SECS` / `5s`), `to_error_json()`, and `from_http_rejection()`.
- Updated `POST /api/v1/tests/run`, replay, test-case/suite launch (`src/admin/api.rs`, `src/admin/testcases_api.rs`, `src/testcases/suite_runner.rs`) to return HTTP `429` with `Retry-After` and zero persisted run records, and updated MCP `run_test` / `run_test_case` (`src/mcp/server.rs`, `src/mcp/testcases.rs`) to emit the same structured JSON error in both Embedded and Remote modes.
- Covered with `tests/poll_and_limit_diagnostics_test.rs` and `ui/src/components/RunInspector.test.tsx`, and documented in `DSL_SPECIFICATION.md` (§5.8 and §12.3).

### 39. Admin UI Page Titles, Tables, Cards & Theme Styling — COMPLETED

**Requirement**

Update the Evento Admin UI page titles, refresh controls, tabs, tables, health cards, concurrency card, charts, typography, and theme styling.

**Acceptance criteria**

1. On Compare, Test Cases, and Data Sources, show the active page in the top bar. Use the breadcrumb form `Evento / Compare`, `Evento / Test Cases`, and `Evento / Data Sources`.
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
- **Breadcrumbs, Headers, Global Refresh & Underline Tabs (`AppShell.tsx`, `ComparePage.tsx`, `TestCasesPage.tsx`, `DataSourcesPage.tsx`, `ProfilesPage.tsx`):** Updated top bar breadcrumbs to `Evento / Compare`, `Evento / Test Cases`, and `Evento / Data Sources`; removed duplicate large titles/subtitles and page-level Refresh buttons while preserving controls/`dataset://<name>` guidance and wiring `refreshSignal` from the single global Refresh button; switched Test Cases and Profiles tabs to underline bars.
- **Tables & Dashboard Cards (`RunsPage.tsx`, `DashboardPage.tsx`):** Set Test Executions table rows to `46px` height and REPLAY buttons to ghost icons (`0.7` default / `1.0` hover opacity); updated Dashboard headings to sentence case (`13px`, weight `600`, `var(--text-secondary)`), top health cards to `16px 20px` padding with `6px` status dots and `tabular-nums`, and Server concurrency limits to an unwrapped two-column `32px`-gap grid with vertical divider, inline `source: ...`, `11px` uppercase metric labels, `24px`/`14px` baseline counts, and threshold-colored `6px` progress bars (`<70%` accent, `70–89%` warning, `>=90%` danger).
- **Charts (`ui/src/lib/format.ts`, `ui/src/components/MetricsCharts.tsx`):** Switched Memory Consumption to consistent GB units across readout/subtitle/Y-axis, rendered 4–5 evenly spaced `12px` muted X-axis timestamps with `tabular-nums`, and resolved chart stroke/grid colors dynamically from `--chart-grid`, `--chart-cpu`, and `--chart-memory` on theme updates.
- **Verification:** Covered in `ui/src/lib/format.test.ts`, `ui/src/pages/DashboardPage.test.tsx`, `ui/src/App.test.tsx` (7 Vitest files / 30 tests passing), `npm --prefix ui run typecheck`, `npm --prefix ui run build`, and `cargo test --test admin_ui_test`.

---

### 41. Bug: Dashboard Unified Storage Card Displays `SQLite` When `storage_backend` is `PostgreSQL`
- **Root cause:** `/api/status` returns `"storage_backend": "PostgreSQL"` (`StorageBackendKind::Postgres.as_str()` in `src/engine/storage/sql_store.rs`), while `ui/src/pages/DashboardPage.tsx` checks `storageBackendRaw.toLowerCase() === 'postgres'`. Because `"postgresql" !== "postgres"`, the Unified Storage card falls back to `"SQLite"` / `"Embedded SQLite (WAL mode)"` even when connected to PostgreSQL.
- **Fix:** Match `storageBackendRaw.toLowerCase().includes('postgres')` in `ui/src/pages/DashboardPage.tsx` and add a Vitest unit test covering `"PostgreSQL"`.

---

### 42. Admin UI Typography, Font Hierarchy & Contrast Improvements on Cluster Stats
- **Problem:** On `ui/src/pages/ClusterPage.tsx`, Manager and Worker telemetry readouts (`mode`, `version`, CPU %, memory MB, heartbeat age, and VU capacity) render in low-contrast muted monospace text without visual hierarchy, making key resource metrics easy to miss.
- **Goal:** Upgrade Admin UI font family, weight hierarchy, and foreground contrast (higher-contrast primary values with `tabular-nums`, distinct secondary labels, and clearer visual separation for CPU, memory, and VU utilization readouts).

---

### 43. Bug: Event Hubs `azure_entra: workload_identity` (`OAUTHBEARER`) Times Out in `kafka_client.rs`
- **Observed:** On AKS with Workload Identity env vars (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE`) injected into Worker pods, `protocol: eventhub` with `azure_entra: { credential: "workload_identity" }` timed out at 10s/30s on `FutureProducer::send`, whereas `connection_string` (`SASL_SSL` / `PLAIN`) succeeded in 259ms.
- **Next:** Inspect `WorkloadIdentityCredential` options (`tenant_id`/`token_file_path` fallback) and `librdkafka` `OAUTHBEARER` handshake logging in `src/engine/kafka_client.rs`.

---

### 44. Support Custom `ca_cert` from `tls_profile` in `ldap.rs`
- **Observed:** `src/engine/ldap.rs` reads `insecure_skip_verify` and `starttls` from `tls_profile`, but does not pass `ca_cert` into `simple-ldap`, causing self-signed LDAPS endpoints to fail TLS verification unless `insecure_skip_verify: true` is set.
- **Goal:** Parse `tls_profile.ca_cert` (PEM) into a custom `rustls::RootCertStore` (or `native-tls` connector) and pass it into `simple-ldap` so private-CA LDAPS works with strict TLS verification.

---

### 40. Add TLS Support for Cassandra & Cosmos DB
- **Observed:** `CassandraExecutor` (`src/engine/pool.rs`, `scylla 0.14`) supports username/password auth but not TLS, blocking Azure Cosmos DB Cassandra API (`:10350`).
- **Goal:** Wire `tls_profile` (`ca_cert`, client cert/key, `insecure_skip_verify`) into `scylla::SessionBuilder::ssl_context`.

---

### 45. Declarative Run-Level Error Budget / SLA (`config.sla`)
- **Problem:** Evento currently marks any run as `Failed` if even a single unrecovered step fails. During the Azure Phase 13 3-minute soak (`6cb363c8`), `2,753,582 / 2,753,584` steps passed (`99.99993%`) and only `2` steps hit a 10s timeout (`0.00007%` error rate), yet the run was marked `Failed`.
- **Goal:** Add an optional `config.sla` block (for example `max_error_rate: 0.001`, `max_p99_ms: 250`, `min_throughput_rps`) and allow `validation.business_rules` to govern terminal `Completed` vs `Failed` status when transient step errors stay within SLA, while still recording individual `failure_groups` for triage.

---

### 46. Compile-Time Warning When `mode: observe` Is Used in a Load Test
- **Observed:** In `src/engine/kafka_observe.rs`, `observe` steps are skipped during load tests (`virtual_users > 1` or duration-based runs) with only a server-side `tracing::warn!`. API, CLI, and Admin UI users receive no compile/validation warning and may assume the `observe` assertions executed.
- **Goal:** Surface a structured compile-time warning in `TestPlan` validation (`POST /api/v1/tests/validate`, `POST /api/v1/tests/run`, CLI `evento validate`/`run`, and Admin UI) whenever `mode: observe` is paired with a load configuration.

---

### 47. Expose Read-Only Built-In VU & Run Metadata (`${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, `${$env}`)
- **Problem:** `VuContext` and `VuWorker` track `vu_id`, `iteration`, and `run_id` internally, but do not expose them as built-in template variables. Using `${$context.vu_id}` failed `strict_variables: true` in Azure Phase 2 (`phase2_http_aks.yaml`), forcing extra `script` or `$faker` workarounds.
- **Goal:** Expose read-only built-ins `${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, and `${$env}` natively in `VuContext` and `strict_variables` validation so scripts can emit correlation headers and unique per-VU payloads directly.

---

### 48. Add `config.grpc.preserve_proto_field_names` Option for gRPC JSON Responses
- **Problem:** `prost-reflect` accepts `snake_case` (`.proto` field names like `f_string`) on `message:` inputs, but serializes responses as `camelCase` (`json.fString`) by default, causing unexpected validation failures.
- **Goal:** Keep `camelCase` as the backwards-compatible default, and add `config.grpc.preserve_proto_field_names: true` (via `prost_reflect::SerializeOptions::new().use_proto_field_name(true)`) so users can opt into exact `.proto` field names in `json.*` assertions.

---

### 49. Add Explicit Schema Typo Hint for `step_timeout` on Steps + Cookbook Example
- **Problem:** `config` uses `step_timeout` for the default per-step timeout, whereas individual steps use `timeout`. Writing `step_timeout` on a step fails with `422 Unknown YAML key` without suggesting `timeout`.
- **Goal:** Add an explicit schema typo hint in `src/dsl/schema_check.rs` (`"Unknown key 'step_timeout'; did you mean 'timeout'?"`) and add a clear `config.step_timeout` vs `step.timeout` override example in the Cookbook and `DSL_SPECIFICATION.md`.

---

### 50. First-Class Step Pacing (`think_time`) Excluded from Wire Metrics
- **Problem:** Using `protocol: delay` steps for VU pacing doubles `total_steps`, inflates `throughput_steps_per_sec`, and distorts `p50`/`p95`/`p99` latency percentiles with sleep durations.
- **Goal:** Support `think_time` at `config` or step level (e.g., `think_time: 50ms`) so pacing sleeps do not count toward `total_steps`, `steps/s`, or wire latency percentiles.

---

### 51. Treat `delay: 0ms` / `0s` as a Valid No-Op
- **Problem:** Passing `delay: 0ms` returns `400 delay '0ms' must be > 0`, forcing parameterized load-test templates to conditionally strip the `delay` step at `0ms`.
- **Goal:** Accept `delay: 0ms` (and `0s`) as a valid compile-time no-op.

---

### 52. Add Unified Protocol-Agnostic `response.ok` Boolean
- **Problem:** Multi-protocol scenarios must assert `response.status == 200` for HTTP/Postgres/Cassandra/Event Hubs and `response.status == 0` for LDAP and gRPC.
- **Goal:** Expose a unified boolean `response.ok` (`true` on HTTP 2xx, Postgres/Cassandra/Event Hubs success, LDAP `0`, and gRPC `0`) alongside raw `response.status` in `validate` and `track_metric`.

---

### 53. Compile-Time Error & Hint When `body:` Is Used on `grpc` Steps
- **Problem:** HTTP and Event Hubs use `body:`, whereas gRPC requires `message:`. Passing `body:` to a `grpc` step silently sends an empty protobuf message instead of failing validation.
- **Goal:** Reject `body:` on `protocol: grpc` steps at compile/validation time with the hint `"Did you mean 'message'?"`.

---

### 54. Standardize Protocol Naming (`postgres` & `https` Alias in `ConnectionProfile`)
- **Problem:** `data_sources[].source` uses `database` while steps use `protocol: postgres`, and `ConnectionProfile` rejects `protocol: https` (`422`) even though steps accept `https`.
- **Goal:** Support `postgres` consistently across `data_sources`, steps, and `ConnectionProfile`, and accept `https` as a valid alias for `http` in `ConnectionProfile`.

---

### 55. Sort Online Managers and Workers First in Cluster Topology UI
- **Problem:** Offline or terminated Managers and Workers appear mixed with (or ahead of) active nodes in `ui/src/pages/ClusterPage.tsx`, making it harder to spot the live Leader and current Workers after rolling restarts or scaling.
- **Goal:** Sort Cluster Topology lists so active `Online` nodes (with the `Leader` Manager first) appear at the top, and `Offline` / historical nodes appear at the bottom ordered by most recent `last_heartbeat_at`.

---

### 56. Graceful `SIGTERM` Node Deregistration for Sub-Second Rolling Updates
- **Problem:** Killed or rolled Manager and Worker pods remain `Online` for `~20s` (`NODE_OFFLINE_AFTER_SECS`), causing transient `managers_online` overcounts (`P10`) and `"Shard ... lost"` errors when runs start right after a pod replacement (`P11`).
- **Goal:** Send an explicit `DeregisterNode` gRPC call (or flip DB node status to `Offline`) on `SIGTERM` before process exit so Kubernetes rolling updates drain cleanly in `<1s`.

---

### 57. Default Worker-Shared `reqwest::Client` Pool for HTTP Steps
- **Problem:** Omitting `connection:` and using a bare `endpoint:` creates per-VU `reqwest::Client` instances, causing severe CPU throttling and timeouts at `200` VUs on `500m` CPU (`P11`).
- **Goal:** Default HTTP steps to a worker-shared `reqwest::Client` pool keyed by TLS/proxy profile even when `connection:` is omitted, reserving isolated per-VU clients for opt-in `isolated_client: true`.

---

### 58. Configurable PostgreSQL Storage Pool Size (`--db-max-connections` / `EVENTO_DB_MAX_CONNECTIONS`)
- **Problem:** `SqlStore` hardcodes `max_connections(20)` (`src/engine/storage/sql_store.rs`), capping `Standard_B1ms` (`max_connections=50`) at 2 Managers.
- **Goal:** Add `--db-max-connections` / `EVENTO_DB_MAX_CONNECTIONS` (default `20`, configurable down to `5–10` for multi-Manager small PG tiers), and optionally persist/display the setting in the Admin UI (`server_settings` with a restart-required indicator, since `sqlx::Pool` sets `max_connections` at pool initialization).

---

### 59. Heap Profiling in Release Images (`-profiling` / `jemalloc_pprof`)
- **Observed:** In `v0.4.7` container images, `/debug/pprof/heap?format=stats` returned `heap_profiler_compiled: false`.
- **Goal:** Publish an optional `-profiling` container image tag (or compile with `--features profiling-heap` + `MALLOC_CONF=prof:true` runtime toggle) so production memory leaks can be triaged with live heap flamegraphs without rebuilding from source.
- **39.** [Left-Hand Navigation Menu Reorganization] - Group Test Runs, Test Cases, and Compare under Test Section - Group Data Sources and Profiles under Profile Section - Group Cluster and Dashboard under Operations Section
### Deferred
- **28.** [Time-Series Graphs for Load Tests in Admin UI — DEFERRED](#28-time-series-graphs-for-load-tests-in-admin-ui--deferred)
- **35.** [Geometric / Exponential Skip Reservoir Sampling for Streaming Feeds — DEFERRED](#35-geometric--exponential-skip-reservoir-sampling-for-streaming-feeds--deferred)

### Completed
- **1.** [Run-Level Wall-Clock Duration & Lifecycle Timestamps](#1-run-level-wall-clock-duration--lifecycle-timestamps--completed)
- **2.** [Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage)](#2-per-run-resource-utilization-stats-cpu-memory-network-storage--completed)
- **3.** [Real Per-VU Progress & Operational Breakdown](#3-real-per-vu-progress--operational-breakdown--completed)
- **4.** [Run-Level Throughput & Latency Summary Card in Admin UI](#4-run-level-throughput--latency-summary-card-in-admin-ui--completed)
- **5.** [Duration-Based VU Looping & Ramp-Up Pacing](#5-duration-based-vu-looping--ramp-up-pacing--completed)
- **6.** [Strict YAML Unknown-Key Warnings](#6-strict-yaml-unknown-key-warnings--completed)
- **7.** [Data Sources (`csv`, `json`, `database`) & Initial Variable Seeding](#7-data-sources-csv-json-database--initial-variable-seeding--completed)
- **8.** [End-of-Run Business Rules (`validation.business_rules`) & `track_metric`](#8-end-of-run-business-rules-validationbusiness_rules--track_metric--completed)
- **9.** [Typed Context Values or Rhai Type Helpers](#9-typed-context-values-or-rhai-type-helpers--completed)
- **10.** [Configurable Non-2xx Handling (`extract` & `validate` on 4xx/5xx)](#10-configurable-non-2xx-handling-extract--validate-on-4xx5xx--completed)
- **11.** [Strict Unresolved-Variable Mode](#11-strict-unresolved-variable-mode--completed)
- **12.** [Comprehensive Test Matrix Expansion (`TESTING_GUIDELINES.md`)](#12-comprehensive-test-matrix-expansion-testing_guidelinesmd--completed)
- **13.** [Compound `validate` Expressions (`&&`, `||`, Regex, and `null` Assertions)](#13-compound-validate-expressions---regex-and-null-assertions--completed)
- **14.** [Non-Blocking `delay` & Conditional `poll` (`until`) Steps](#14-non-blocking-delay--conditional-poll-until-steps--completed)
- **16.** [Security, Auth, API Pagination & Sled Retention](#16-security-auth-api-pagination--sled-retention--completed-apimcp-auth-pagination-retention--prometheus-metrics-admin-ui-sso-login-deferred) *(Admin UI SSO login follow-up remains)*
- **18.** [Headerless CSV Data Sources](#18-headerless-csv-data-sources--completed)
- **19.** [Admin UI Run Replay](#19-admin-ui-run-replay--completed)
- **20.** [Table of Contents for eDSL Specification](#20-table-of-contents-for-edsl-specification--completed)
- **21.** [Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation](#21-iteration-controls-data-source-exhaustion--loop-failure-continuation--completed)
- **22.** [Centralized Named Auth, Certificate & Connection Profiles](#22-centralized-named-auth-certificate--connection-profiles--completed)
- **23.** [Managed Test Cases, Suites & Scheduled Execution](#23-managed-test-cases-suites--scheduled-execution--completed)
- **24.** [Namespaced Scoped Global Variables (`ProfileKind::Variables`)](#24-namespaced-scoped-global-variables-profilekindvariables--completed)
- **25.** [In-Process Continuous & On-Demand Profiling (Manager & Worker)](#25-in-process-continuous--on-demand-profiling-manager--worker--completed)
- **26.** [Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability](#26-memory-mapped-data_sources-ha-leasing-pluggable-blob-store-mcp-discovery--grafana-observability--completed)
- **27.** [Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage)](#27-live-in-run-telemetry--test-run-progress-run-duration-throughputlatency-resource-usage--completed)
- **30.** [Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed`](#30-bug-runinspector-does-not-re-fetch-summary-when-a-run-transitions-from-running-to-completed--completed)
- **31.** [Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI](#31-runtime-editable-server-concurrency-limits-max_active_vus-max_concurrent_runs-in-admin-ui--completed)
- **32.** [Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP)](#32-standardized-run-test-case--suite-comparison-with-ai-generated-inferences-admin-ui--rest--mcp--completed)
- **33.** [Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE)](#33-zero-memory-shuffling-with-small-domain-feistel-bijections-cycle-walking-fpe--completed)
- **34.** [Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar)](#34-elias-fano-quasi-succinct-byte-offset-index-for-mappeddatasource--on-disk-sidecar--completed)
- **36.** [Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI](#36-readable-deduplicated-run-failure-summary--passfail-breakdown-in-admin-ui--completed)
- **37.** [Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `evento server` (LDAP / `RunManager`)](#37-bug-can-call-blocking-only-when-running-on-the-multi-threaded-runtime-panic-in-evento-server-ldap--runmanager--completed)
- **38.** [Poll Timeout and Run Limit Diagnostics](#38-poll-timeout-and-run-limit-diagnostics--completed)
- **39.** [Admin UI Page Titles, Tables, Cards & Theme Styling](#39-admin-ui-page-titles-tables-cards--theme-styling--completed)

---

## P0 — Run & VU Operational Telemetry (Admin UI + API + MCP) — COMPLETED

### 1. Run-Level Wall-Clock Duration & Lifecycle Timestamps — COMPLETED
- Recorded `started_at`, `completed_at`, and `elapsed_ms` in `RunOperationalStats` / `SledStore` (`run:<id>:meta`), exposed via `GET /api/v1/tests/runs/{run_id}`, `GET /api/v1/tests/runs/{run_id}/summary`, `evento run`, MCP `get_run_results`, and rendered in the Admin UI Run Duration card.

### 2. Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage) — COMPLETED
- Added background `sysinfo` `ResourceSampler` (`EVENTO_RESOURCE_SAMPLE_MS`, default 1s) tracking `avg_cpu_pct`, `peak_cpu_pct`, `avg_rss_mb`, `peak_rss_mb`, `net_rx_bytes`, `net_tx_bytes`, and `samples`, rendered in the Admin UI Resource Usage card.

### 3. Real Per-VU Progress & Operational Breakdown — COMPLETED
- Tracked per-VU `VuStats` (`vu_id`, `state`, `started_at`, `completed_at`, `elapsed_ms`, `steps_passed`, `steps_failed`, `avg_latency_ms`) and rendered proportional pass/fail progress bars, duration, step counts, and avg latency in the VU Instances table.

### 4. Run-Level Throughput & Latency Summary Card in Admin UI — COMPLETED
- Added `throughput_steps_per_sec` to `RunSummary` (`summarize_results_with_meta`), fetched `/summary` from `loadRunDetailsData`, and rendered Throughput, Total/Passed/Failed/Unrecovered counts, Error Rate, and `min/avg/p50/p95/p99/max` latency in the Admin UI Run Inspector.

---

## P1 — Load Engine & DSL Completeness

### 5. Duration-Based VU Looping & Ramp-Up Pacing — COMPLETED
- Separated `config.duration` (`run_duration_ms`) from `config.timeout` (`timeout_ms`, auto-extended when omitted for duration/ramp-up runs), rejecting invalid/zero values, `virtual_users == 0`, and `timeout < ramp_up + duration`.
- Added steady-state VU iteration looping until `ramp_up + duration` with immediate mid-iteration stop on duration expiry, continue-on-unrecovered-failure load semantics, per-iteration `ResettableCookieJar` / `VuContext` variable reset (keeping TCP/protocol pools warm), and `iter:{}`-scoped Sled result keys.
- Implemented `linear`, `step`, and `normal_distribution` VU startup pacing in `RunManager::execute` with cancellation-aware ramp-up wait and `failures_only` default `trace_mode` when `duration` is set.

### 6. Strict YAML Unknown-Key Warnings — COMPLETED
- Added recursive YAML schema key validation and Levenshtein typo suggestions in `src/dsl/schema_check.rs` (handling YAML anchors/`<<` merges while allowing `x-` extension keys and arbitrary user-data maps such as `headers`, `params`, `body`, `extract`, `metadata`, `with`, `fields`, `dimensions`, `mock.response.*`, and JSON schemas).
- Enforced strict unknown-key rejection across `TestPlan::from_yaml_str`, `ModuleDefinition::from_yaml_str`, CLI `evento validate`/`evento run`, REST `POST /api/v1/tests/run`, and MCP `validate_dsl`/`run_test`, returning structured `unknown_keys` diagnostics with suggestions.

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

## P2 — Enterprise Protocols, Security & Distribution

### 15. Async Observation & Additional Protocols — PARTIALLY COMPLETED (Kafka Observe & gRPC Unary/Server-Streaming Completed)
- **COMPLETED** — Implemented Kafka `mode: observe` (`src/engine/kafka_observe.rs`, `within` temporal assertions, `since:` anchors, `expect:` matching, `max_scan_records`, and `tests/kafka_observe_container_test.rs` covering PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, SSL, mTLS, and OAUTHBEARER).
- Extract full rows (`json.rows`) in `CassandraExecutor`.
- Generic `gRPC` unary & server-streaming (`tonic`, `prost-reflect`, `protox`, Server Reflection, `DescriptorPool` cache, `config.grpc` defaults, TLS/mTLS, `grpc-status-details-bin` decoding) is **COMPLETED**; add client/bidirectional gRPC streaming and `JMS`/`AMQP` protocol executors.

### 16. Security, Auth, API Pagination & Sled Retention — COMPLETED (API/MCP Auth, Pagination, Retention & Prometheus `/metrics`; Admin UI SSO Login Deferred)
- **COMPLETED** — Added opt-in static Bearer tokens (`--auth-token` / `EVENTO_AUTH_TOKEN`, comma-separated rotation with constant-time `subtle::ConstantTimeEq` matching) and OIDC RS256/ES256 JWT validation (`--oidc-issuer` / `--oidc-audience`, `.well-known/openid-configuration` + cached `jwks_uri` auto-refresh on unknown `kid`) in `src/admin/auth.rs`, enforcing `401 Unauthorized` on REST `/api/*` while keeping `/health`, `/metrics`, and UI assets public, plus an Actix-web streaming auth proxy for MCP SSE (`src/mcp/server.rs`) and Bearer token forwarding across CLI `evento profiles`, `evento mcp`, and `evento-client`.
- **COMPLETED** — Added newest-first pagination and filtering (`limit`, `offset`, `namespace`, `state`, `env`) to `GET /api/v1/tests/runs` (keeping unparameterized bare calls backwards-compatible as `Vec<String>`) and MCP `list_runs`, plus Sled retention (`--retention-ttl`, default `30d`, `--retention-max-runs`, `--retention-sweep-interval`, background Tokio sweeper, `POST /api/v1/admin/retention/prune`, active `Submitted`/`Running` run protection, and strict `plan:`/`run:` key isolation preserving `profile:*` keys) in `src/engine/storage/sled_store.rs`.
- **COMPLETED** — Rebuilt the Admin UI in `ui/` using React 19, TypeScript, Vite, Tailwind CSS v4, `shadcn/ui`, Recharts, and `js-yaml` with zero external CDN dependencies, embedded into the `evento` binary via `rust-embed` (`ui/dist/`).
- **COMPLETED** — Exposed `GET /metrics` in Prometheus `0.0.4` text exposition format (`src/admin/metrics.rs`) tracking `evento_active_runs`, `evento_active_vus`, `evento_max_concurrent_runs`, `evento_max_active_vus`, `evento_runs_total{state,namespace,env}`, `evento_steps_total{protocol,status,namespace,env}`, `evento_step_duration_seconds`, `evento_http_requests_total{route,status}`, `evento_sled_runs_stored`, `evento_retention_pruned_runs_total`, and `evento_process_*` resource gauges without high-cardinality `run_id` labels.
- *Open follow-up:* Admin UI SSO / OIDC login flow (`ui/` browser sign-in gate).

### 17. Packaging & Developer Experience
- Add an in-browser YAML editor (`Validate` + `Run Now`) and report export (`JSON` / `JUnit`) to the `shadcn/ui` Admin UI (`ui/`).
- Publish `evento` to `crates.io` (`cargo install evento`).
- Add `x86_64-apple-darwin` cross-compiled binary target on `ubuntu-latest` or `macos-latest` so Intel Macs also get pre-built Homebrew binaries.

### 18. Headerless CSV Data Sources — COMPLETED
- Added `has_header` (boolean, default `true`) and optional `columns` (`Vec<String>`, `{ name: idx }`, or `{ idx: name }`) to `DataSource` in `src/dsl/dsl_parser.rs` for `source: csv`.
- Implemented positional fallback keys (`col_0`, `col_1`, ...) and strict uniform row-width validation across `src/engine/mapped_data_source.rs`, `src/engine/feed_store.rs`, `src/engine/data_source.rs`, and `DataFeedManifest` gRPC distribution (`proto/evento_cluster.proto`, `src/cluster/worker_agent.rs`).
- Validated `has_header` and `columns` in `src/dsl/schema_check.rs` and `src/engine/data_source.rs`, added `RunManager` + distributed cluster runtime tests (`tests/headerless_csv_and_iterations_test.rs`), added Cookbook Recipe 5.10 (`cookbook/recipes/05_data_sources/10_headerless_csv_columns_and_positional_keys.yaml`), and updated `DSL_SPECIFICATION.md`.

### 19. Admin UI Run Replay — COMPLETED
- Added `run:<id>:yaml` persistence (`SledStore::store_run_yaml` / `get_run_yaml`) across `POST /api/v1/tests/run`, replay, MCP `run_test`, and `evento run`, plus `replayed_from_run_id` lineage across `PlanMetadata`, `RunOperationalStats`, `RunSummary`, and `GET /api/v1/tests/runs/{run_id}` (`replayable` + `replayed_from_run_id`).
- Added single and batch replay endpoints (`POST /api/v1/tests/runs/{run_id}/replay`, `POST /api/runs/{run_id}/replay`, `POST /api/v1/tests/runs/replay`, `POST /api/runs/replay`) with optional `config` and `variables` overrides, `redact_map` secret protection on persisted plans, and explicit failure status codes (`404`, `422`, `400`, `429`, and `207 Multi-Status` for partial batch failures).
- Added single-run `Replay`, multi-select batch `Replay Selected`, `ReplayDialog` overrides, clickable status banner, and parent/child lineage links in `ui/` (`RunsPage.tsx`, `RunInspector.tsx`, `ReplayDialog.tsx`), covered by Vitest and end-to-end `tests/admin_ui_test.rs` runtime tests.

### 20. Table of Contents for eDSL Specification — COMPLETED
- Added a maintained `## Table of Contents` with clickable GitHub-style anchor links and RFC/implementation status markers (`Implemented`, `Partial`, `Planned`) at the top of `DSL_SPECIFICATION.md`, and reordered Section `3.4` (`Mock Resolution Strategy`) into proper sequence after `3.3`.
- Added `test_67_dsl_specification_toc_consistency` in `src/dsl/tests.rs` to verify that every non-fenced heading in `DSL_SPECIFICATION.md` appears in the Table of Contents and all anchor links resolve without drift.

### 21. Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation — COMPLETED
- Added `config.iterations` (`integer >= 1` or `"until_eof"`) and `data_sources[].repeat` (`"forever"` default | `"once"`) in `src/dsl/dsl_parser.rs`, `src/engine/data_source.rs`, `src/engine/worker.rs`, and `src/cluster/manager_grpc.rs` / `worker_agent.rs` so single-VU, multi-VU, and distributed cluster runs consume every row once and stop cleanly at EOF (or earlier `duration` deadline) without wrapping.
- Added System vs Business Failure Moving-Window Circuit Breaker (`config.circuit_breaker` via `src/engine/circuit_breaker.rs`, default-enabled on multi-iteration runs, plus `evento_circuit_breaker_trips_total` in `src/admin/metrics.rs`) distinguishing transport/`5xx`/gRPC outage failures from expected `4xx`/validation/script/recovered failures.
- Added `loop.continue_on_failure` (default `false`) and inner `do:` sibling `on_failure`/`on_success` transitions in `src/engine/compiler.rs` and `src/engine/worker.rs`, verified with `RunManager` runtime tests (`tests/headerless_csv_and_iterations_test.rs`, `tests/cookbook_test.rs`), Cookbook Recipes 3.11, 5.11, and 7.9, and `DSL_SPECIFICATION.md`.

### 22. Centralized Named Auth, Certificate & Connection Profiles — COMPLETED
- Implemented `src/profiles/` (`models.rs`, `secrets.rs`, `tls_validate.rs`, `store.rs`, `oauth.rs`) with environment-namespaced `auth_profiles`, `tls_profiles`, and `connections` (`(env, name) -> ("default", name)` fallback), AES-256-GCM at-rest encryption (`enc:v1:...` via `EVENTO_MASTER_KEY` or `0600` `<data_dir>/master.key`), pluggable `SecretResolver` (`env://` / `${VAR}`), cryptographic `rustls` + `x509-parser` TLS/mTLS validation, single-flight `OAuthTokenCache` (`oauth2_client_credentials` + generic `token_endpoint` with 401 refresh), and `409 Conflict` referential delete protection.
- Added worker-shared `PoolManager` (`src/engine/pool.rs`) wired through `RunManager`, `VuWorker`, `VuContext`, `DataSourceRegistry`, and all protocol executors (`http`/`https`, `grpc`, `postgres`, `ldap`, `kafka`, `cassandra`), plus eDSL `config.env`, `connection`, `path`, `auth_profile`, `tls_profile`, strict pre-run validation, CLI (`--profiles`, `--env`, `evento profiles ...`), REST API (`/api/v1/environments/...`, `/api/v1/profiles/validate-tls`), MCP tools (`list_profiles`, `create_profile`, `update_profile`, `delete_profile`, `validate_tls_profile`), Admin UI `Profiles` page + `ReplayDialog`/`RunInspector` env support, `DSL_SPECIFICATION.md`, and `COOKBOOK.md` Chapter 10.

### 23. Managed Test Cases, Suites & Scheduled Execution — COMPLETED
- Added `src/testcases/` (`models.rs`, `store.rs`, `suite_runner.rs`, `scheduler.rs`) with Sled-isolated `tc:*`, `suite:*`, `suiterun:*`, and `sched:*` storage, immutable `TestCaseVersion` snapshots (`v1`, `v2`, ...), `draft` (profile-tolerant) vs `active`/`archived` validation, `409 Conflict` delete protection (`?force=true`), `verify_story_tests`, first-class `Suite` execution (`concurrency` semaphore + `fail_fast` skip gate), and background `TestScheduler` (5/6-field cron + IANA `chrono-tz`, one-time `run_at`, overlap skip `skipped_overlap`, startup misfire skip `missed_on_restart`, 429 retry/`throttled`), plus `PlanMetadata`/`RunListItem` lineage (`test_case_id`, `test_case_version`, `suite_run_id`, `schedule_id`).
- Added REST endpoints (`/api/v1/testcases/...`, `/api/v1/suites/...`, `/api/v1/suite-runs/...`, `/api/v1/schedules/...`) in `src/admin/testcases_api.rs`, dual-mode CLI (`evento testcases / suites / schedules` with folder `import`/`export`), 11 MCP tools (`create_test_case`, `update_test_case`, `get_test_case`, `list_test_cases`, `delete_test_case`, `run_test_case`, `create_suite`, `list_suites`, `run_suite`, `schedule_test_case`, `verify_story_tests`), bounded Prometheus gauges/counters (`evento_test_cases_total`, `evento_suites_total`, `evento_schedules_enabled`, `evento_scheduled_runs_total`, `evento_suite_runs_total`), Admin UI `TestCasesPage.tsx` + `RunInspector.tsx` lineage links + Vitest/integration coverage, and docs (`DSL_SPECIFICATION.md`, `README.md`, `wiki/Admin-UI-and-Run-Replay.md`).

### 24. Namespaced Scoped Global Variables (`ProfileKind::Variables`) — COMPLETED
- Extended `src/profiles/` (`models.rs`, `secrets.rs`, `variables.rs`, `store.rs`) with `ProfileKind::Variables`, strongly-typed `VariableValue` (`string`, `integer`, `float`, `bool`), dotted namespace scopes (`*` or `[A-Za-z0-9._-]+`), two-dimensional `(env, test_namespace)` precedence resolution (`payments.checkout.smoke -> payments.checkout -> payments -> * -> default`), AES-256-GCM at-rest encryption + `[REDACTED]` masking/preserve-on-`PUT` for `secret: true`, variable-to-variable `{{other_var}}` graph resolution with DFS cycle detection + depth cap `8`, `SecretResolver` URI expansion, `profiles.yaml` `variables:` loader (shorthand scalar, typed/untagged object, multi-scope list), and in-memory cross-profile interpolation (`connections` + `auth_profiles`).
- Added `src/dsl/globals.rs` (`resolve_yaml_globals`) for injection-safe `serde_yaml::Value` AST parameterization over `config` and `data_sources` (guarding against `config.env` self-references and type mismatches), `config.variables` local seeding, `VuContext`/`VuWorker`/`RunManager` precedence & secret scrubbing across traces/status, non-secret `resolved_global_variables` + `secret_variable_names` audit snapshots in `RunOperationalStats`/`RunSummary`, REST CRUD (`/api/v1/environments/{env}/variables` + `POST /api/v1/tests/validate`), CLI `--kind variables` flags, dedicated MCP variable tools (`list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`) plus documented `create_profile`/`update_profile` variable schemas, Admin UI `ProfilesPage` Variables tab + `RunInspector` card, `DSL_SPECIFICATION.md` §3.9, and Cookbook Chapter 11 (`docs/cookbook/11_global_variables.md`).

### 25. In-Process Continuous & On-Demand Profiling (Manager & Worker) — COMPLETED
- Added opt-in `tokio-console` instrumentation (`console-subscriber` behind `--features tokio-console` + `--cfg tokio_unstable`, enabled via `--tokio-console` / `EVENTO_TOKIO_CONSOLE` / `TOKIO_CONSOLE_BIND` in `src/telemetry.rs` with clear warning when compiled without feature/cfg).
- Implemented on-demand `pprof` CPU profiling (`GET /debug/pprof/profile?seconds=1..300&frequency=1..1000&format=proto|flamegraph` with single-flight `Semaphore(1)` returning `409 Conflict`) and heap/stats profiling (`GET /debug/pprof/heap`, opt-in `--features profiling-heap` using `tikv-jemallocator` + `jemalloc_pprof` or `501 Not Implemented` with build/runtime instructions, plus `?format=stats` JSON in all builds) in `src/admin/pprof.rs`, protected by `ServerAuthConfig` in `src/admin/auth.rs` & `src/admin/server.rs`.
- Added opt-in Worker debug listener (`evento worker --debug-port <PORT> --debug-host 127.0.0.1` in `src/cluster/worker_debug.rs`) exposing open `/health` + bounded `/metrics` (`evento_worker_*`, zero `run_id` labels) and `EVENTO_WORKER_TOKEN`-protected `/debug/pprof/*` while preserving the zero-trust Worker invariant (no `DATABASE_URL` or `EVENTO_MASTER_KEY`).
- Covered in `tests/profiling_and_live_telemetry_test.rs` and documented in `ARCHITECTURE.md` and `DSL_SPECIFICATION.md`.

### 26. Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability — COMPLETED
- Implemented zero-copy `MappedDataSource` (`memmap2` + `csv::ByteRecord` + streaming JSON array/NDJSON byte-span indexer) and deterministic `ChaCha8Rng` `MappedSchedule` supporting `sample_size`, `max_uses` (including permutation-backed `random` + `max_uses`), `lease_batch_size`, `on_exhausted` (`stop_vu` | `fail`), `seed`, and `path: "dataset://<id_or_name>"`.
- Added pluggable content-addressed `FeedStore` (`file://` local/RWX PVC, `s3://` AWS S3, `az://`/`abfs://` Azure Blob Storage via `object_store`) with streaming upload limit `EVENTO_MAX_FEED_BYTES` (default `2 GiB`), `413 Payload Too Large` enforcement, `0444` atomic rename immutability, Secondary Manager cache-miss hydration, `data_sources` + `data_feed_leases` SQLite/PostgreSQL tables, and atomic `claim_data_feed_batch`.
- Extended `ClusterService` gRPC with `StreamDataSource` (`64 KiB` chunks + SHA-256 verification), `LeaseDataBatch`, `DataFeedManifest`, and `WorkerFeedMetricsDelta`, plus `FailoverClusterClient` and `WorkerFeedCache` refcounted cleanup.
- Added `/api/v1/data-sources` streaming REST CRUD endpoints (`409 Conflict` active-run delete guard), Admin UI `DataSourcesPage.tsx`, 3 MCP tools (`list_data_sources`, `inspect_data_source` hard-capped at 20 rows, `suggest_data_feed_config`), 4 Prometheus `evento_data_feed_*` metrics, `deploy/grafana/evento-dashboard.json` + `evento-alerts.yaml`, Cookbook Recipe 5.9, and `tests/data_feed_ha_test.rs` + `tests/mcp_data_sources_test.rs`.

### 27. Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage) — COMPLETED
- Added `LiveStatsInterval` (`1m`, `5m`, `10m`) configurable server-wide via `EVENTO_LIVE_STATS_INTERVAL` / `--live-stats-interval` (rejecting invalid values loudly at startup) and per-view in `RunInspector` (`src/engine/config.rs`, `src/cli/parser.rs`).
- Implemented `LiveRunRegistry`, `LiveVuTracker`, `compute_run_progress`, and `build_live_summary_from_store` (`src/metrics/live.rs`, `src/engine/manager.rs`, `src/engine/worker.rs`, `src/engine/data_source.rs`) streaming live `RunSummary` (`is_live`, `snapshot_at`, `live_interval`, `rolling_throughput_steps_per_sec`, cumulative metrics, latency percentiles, custom metrics, live host resources, VU states including `"Stopped"` on `stop_vu`, and `RunProgress` with phase, data-feed rows/remaining/%, and earlier-of-feed-or-duration ETA).
- Added `run_live_snapshots` persistence (`SqlStore` SQLite + PostgreSQL `ON DELETE CASCADE` under global retention `--retention-ttl`/`--retention-max-runs`/`--retention-sweep-interval`), distributed worker `ShardLiveStateProto` heartbeat deltas (`proto/evento_cluster.proto`, `src/cluster/manager_grpc.rs`), `GET /api/v1/tests/runs/{run_id}/summary?live=true&interval=...`, SSE `GET /api/v1/tests/runs/{run_id}/stream`, bounded Prometheus gauges `evento_run_progress_ratio` and `evento_data_feed_rows_remaining` + Grafana dashboard panels (`deploy/grafana/evento-dashboard.json`), and live MCP `get_run_results` & `list_runs` output (`src/mcp/server.rs`).
- Updated Admin UI (`RunInspector.tsx`, `RunsPage.tsx`, `App.tsx`) with SSE live card updates, `LIVE`/`STALE` badges, snapshot age ticker, interval selector, polling fallback on disconnect, `#run-progress-card`, and inline progress/ETA in `RunsPage`, verified with Vitest and `tests/profiling_and_live_telemetry_test.rs`.

### 28. Time-Series Graphs for Load Tests in Admin UI — DEFERRED
- Deferred: Grafana dashboards already cover graphs (`deploy/grafana/evento-dashboard.json`). Do not build Admin UI charts for now.
- Item 27 adds the progress gauges to Prometheus, so Grafana can show them.

### 29. MCP Dataset Upload Tool (`upload_data_source`)
- **Problem:** MCP has `list_data_sources`, `inspect_data_source`, and `suggest_data_feed_config`, but no upload tool. Agents must call `POST /api/v1/data-sources` (REST) to register a dataset.
- Add MCP tool `upload_data_source` with arguments `name`, `path` (file on the server host) or `content` (inline, small files only), `format` (`csv` | `json`, inferred from extension), `namespace`, `tags`, and optional `sha256`.
- Reuse the same streaming path as the REST endpoint: `EVENTO_MAX_FEED_BYTES` limit, SHA-256 content addressing, `FeedStore` backends (`file://`, `s3://`, `az://`), and `0444` immutability.
- Restrict `path` to an allow-listed directory (`EVENTO_MCP_UPLOAD_ROOTS`) to block path traversal and reading arbitrary host files. Cap inline `content` size (for example, 10 MiB).
- Return `id`, `name`, `row_count`, `byte_size`, `headers`, and `sha256`. Fail loudly on duplicate names (`409`), empty files, malformed CSV/JSON, and oversize payloads.
- Add `update`/`delete_data_source` tools with the active-run delete guard (`409 Conflict`).
- Cover with `tests/mcp_data_sources_test.rs` runtime tests (5M-row CSV, Unicode, empty file, oversize, traversal attempt, duplicate name) and document in `DSL_SPECIFICATION.md` §MCP.

### 30. Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed` — COMPLETED
- Fixed `ui/src/components/RunInspector.tsx` `useEffect` dependencies (`[run.run_id, stateInfo.isActive, run.completed_at]`) so terminal transitions re-fetch `/summary`, `/results`, and `/shards` in place without losing state or requiring a reload, surfaced `#run-summary-error-alert` instead of swallowing errors silently, added active-run polling in `App.tsx`, and verified with Vitest (`ui/src/components/RunInspector.test.tsx`).

### 31. Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI — COMPLETED
- Replaced plain `max_concurrent_runs` and `max_active_vus` fields on `RunLimiter` (`src/admin/server.rs`) with `AtomicUsize` / `AtomicU32` (`Acquire`/`Release` under `guard`), added `1..=10_000` / `1..=100_000` validation in `src/engine/config.rs` (including loud startup validation in `src/main.rs`), and allowed lowering below active counts without interrupting in-flight runs.
- Added `server_settings` persistence (`SqlStore` SQLite + PostgreSQL in `src/engine/storage/sql_store.rs`), startup CLI/env override precedence (`init_limiter_from_store`), `5s` background multi-Manager sync (`sync_concurrency_limits_from_store`), fail-closed `PUT /api/v1/admin/settings/concurrency` (`503` on DB error, `400` on invalid input) and `GET /api/v1/admin/settings/concurrency` (`src/admin/api.rs`), immediate Prometheus gauge reflection (`src/admin/metrics.rs`), and MCP tools (`get_concurrency_limits`, `update_concurrency_limits` in `src/mcp/server.rs`).
- Added the Dashboard **Server Concurrency Limits** card (`ui/src/pages/DashboardPage.tsx`, `ui/src/App.tsx`) showing live usage bars, source badge, `Over Limit` warning, inline edit form, and validation/error alerts, verified with Vitest (`ui/src/pages/DashboardPage.test.tsx`) and `tests/concurrency_limits_test.rs`.

### 32. Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP) — COMPLETED
- Implemented generic `server_settings` persistence (`SqlStore` SQLite + PostgreSQL) and `src/metrics/ai_provider.rs` supporting runtime-configurable **Local Small LLM** (Ollama / llama.cpp / LM Studio, default `llama3.2:3b`), **External LLM** (OpenAI-compatible), and `disabled` modes, encrypting stored API keys with `Aes256GcmCipher` (`enc:v1:...`), masking keys as `"[REDACTED]"`, falling back to `EVENTO_AI_*` environment defaults, and validating connections via `/v1/chat/completions` / Ollama.
- Implemented `src/metrics/compare.rs` producing `RunComparisonReport` across `run`, `test_case` (`id[@version]` + explicit `left_version`/`right_version` and `left_run_id`/`right_run_id` overrides with mismatch `400` and zero-run `404`), and `suite` (`suite_run_id` aggregate + per-member `added`/`removed`/`regressed`/`improved`/`unchanged` diffs), computing metric deltas, custom-metric/dimension diffs, business-rule diffs, VU/resource deltas, redacted `config_diffs`, deterministic bottleneck inferences, Markdown export (`render_comparison_markdown`), and redacted LLM narrative generation with graceful offline fallback.
- Exposed authenticated REST endpoints (`POST`/`GET /api/v1/tests/compare`, `GET`/`PUT /api/v1/admin/settings/ai-provider`, `POST /api/v1/admin/settings/ai-provider/test` in `src/admin/api.rs`), MCP tool `compare_results` (`src/mcp/server.rs`), and the Admin UI **Compare** tab (`ui/src/pages/ComparePage.tsx`, `ui/src/components/AppShell.tsx`, `ui/src/App.tsx`) with one-click launchers from `RunsPage.tsx` and `TestCasesPage.tsx`, verified with Vitest (`ui/src/pages/ComparePage.test.tsx`) and `tests/compare_results_test.rs`.

### 33. Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE) — COMPLETED
- Implemented `FeistelPermutation` and `FeistelSchedule` in `src/engine/feistel.rs` using Stafford SplitMix64 round mixing over `2^(2h) >= N` (`4` rounds for `half_bits >= 4`, `6` for `half_bits == 3`, and `10` for `half_bits <= 2`) with cycle-walking onto `[0, N)` for `N` from `1` up to `u64::MAX`, eliminating heap arrays (`sampled_spans`, `bounded_order`, `EpochShuffleCache`, `ShuffleDeck`), removing `rand_chacha` from `[dependencies]`, and using unbiased Lemire 128-bit range draws for unbounded `SamplingMode::Random`.
- Unified both `MappedSchedule` (`src/engine/mapped_data_source.rs`) and `LoadedTabularSource` (`src/engine/data_source.rs`) on `FeistelSchedule` (preserving file order for `sequential` without `sample_size` and deterministic Feistel slot order for `sequential` + `sample_size`), keeping `RowSpanProto` batches in `LeaseDataBatch` so Primary and Secondary Managers resume at `O(1)` cost from persisted `(rng_seed, next_cursor)` with zero array rebuilds.
- Added `proptest` bijection/schedule verification and chi-square uniformity tests in `src/engine/feistel.rs`, Criterion baseline benchmarks (`benches/feistel_schedule_bench.rs`), multi-VU wire HTTP + HA Manager crash-failover tests (`tests/feistel_schedule_test.rs`), and updated `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md` (noting keyed pseudorandom permutation scope and version-scoped `seed` determinism).

### 34. Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar) — COMPLETED
- Implemented pure-Rust broadword Elias-Fano indexing (`src/engine/elias_fano.rs`: `EliasFano`, `select_in_word` 6-step halving, `select_samples` + `select_overflow`, `get_pair`, `SpanEncoding::CsvContiguousStarts` for contiguous CSV and `InterleavedStartEnd` for JSON/NDJSON/gapped CSV) and replaced `Vec<RowSpan>` inside `MappedDataSource` (`src/engine/mapped_data_source.rs`) with `EliasFanoSpanIndex` and a contiguous `iter_spans` fast path for sequential slices.
- Added the portable checksummed `<sha256>.ef.v1` sidecar format (`EVEFIDX\0` header, `has_header`/line flags, dataset SHA-256 & byte size, headers JSON, trailing SHA-256), `FeedBlobStore` / `FeedStore` persistence & remote hydration (`src/engine/feed_store.rs`), self-healing fallback on miss/corrupt/version mismatch (without clobbering headerless `has_header: false` runs or writing to read-only mounts), gRPC `StreamDataSource(sidecar: true)` Worker hydration (`proto/evento_cluster.proto`, `src/cluster/manager_grpc.rs`, `src/cluster/worker_agent.rs`), and SQLite/PostgreSQL `data_sources.{index_format, index_byte_size}` migrations (`src/engine/storage/sql_store.rs`).
- Exposed `evento_data_feed_index_bytes{format}`, `evento_data_feed_index_build_seconds`, and `evento_data_feed_sidecar_total{result}` Prometheus metrics (`src/admin/metrics.rs`), `index_format`/`index_byte_size` in REST/MCP (`src/admin/data_sources_api.rs`, `src/mcp/data_sources.rs`) and Admin UI (`ui/src/pages/DataSourcesPage.tsx`, `ui/src/pages/DataSourcesPage.test.tsx`), Criterion benchmarks (`benches/elias_fano_index_bench.rs`), runtime tests (`tests/elias_fano_sidecar_test.rs`), and updated `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md`.

### 35. Geometric / Exponential Skip Reservoir Sampling for Streaming Feeds — DEFERRED
- **Status:** DEFERRED. Do not implement now. Do items 33 and 34 first.
- **Academic basis:** Vitter, *Random Sampling with a Reservoir* (Algorithm Z), and Jayaram et al., *Weighted Reservoir Sampling from Distributed Streams* (PODS / arXiv:1904.04126).
- **Technique:** To sample `k` items from a very large or unknown-size stream of `N` items, draw skip lengths from a geometric/exponential distribution. This skips many records at a time in `O(k · log(N/k))` random draws, not one random draw per row (`O(N)`).
- **Future application in `evento`:**
  - Streaming mode for files with 100M+ rows (for example, 50 GB) and for feeds read directly from S3/HTTP object storage without a full local download. Extract the `sample_size` rows in a single pass, without a full-file index.
  - Weighted workload sampling (for example, 80% "read" rows and 20% "checkout" rows) without building the full dataset.
- **Conditions to start this item:** datasets larger than `EVENTO_MAX_FEED_BYTES` (default `2 GiB`), a requirement to stream from object storage with no local disk or PVC, or a requirement for weighted row selection.
- **Notes for the future design:**
  - Deterministic HA: the same `seed` over the same immutable object (same SHA-256) must give the same sample. Persist the sampled offsets (an Elias-Fano index of `k` offsets, item 34) after the first pass, so failover does not repeat the stream read.
  - A single pass still reads the stream bytes. The skips save random draws and parsing work, not network transfer, unless the source supports HTTP range reads.

### 36. Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI — COMPLETED
- Implemented `FailureGroup`, `FailureGroupAggregator` (`MAX_FAILURE_GROUPS = 200` + `"Other errors (<N> distinct)"` overflow, UUID/hex/IPv4/IPv6 port/VU/iter/Tokio-task normalization with status-code and diagnostic preservation, `scrub_secret_substrings` safety), and single-line capped `format_run_failed_headline` (`X/Y VUs failed (A/B steps passed)` + up to 3 prioritized groups + `+M more error group(s)`) in `src/metrics/failure_summary.rs`.
- Wired `RunSummary.failure_groups` across all `trace_mode` settings (`full`, `failures_only`, `off`), `summarize_results_with_meta` (`src/metrics/mod.rs`), `StepTelemetryCollector` (`src/metrics/collector.rs`), `RunManager::execute` & `execute_shard_stateless` (`src/engine/manager.rs`, including non-step VU timeouts/panics, circuit breaker trips, and business rules without double-counting), live & terminal distributed gRPC shards (`proto/evento_cluster.proto`, `src/cluster/proto.rs`, `src/cluster/worker_agent.rs`, `src/cluster/manager_grpc.rs`, `src/metrics/live.rs`), and suite summary aggregation (`src/metrics/compare.rs`).
- Updated Admin UI (`ui/src/api/types.ts`, `ui/src/lib/format.ts`, `ui/src/components/RunInspector.tsx`) with single-line header truncation, a prominent `#run-failure-summary-banner` showing Pass vs Fail VU/step counts + proportional bar, a collapsible deduplicated error signature table (expanded for `<= 3` groups, collapsed for `> 3`) with clickable sample VU chips, and client-side legacy `; `-joined string deduplication.
- Covered in `tests/failure_summary_test.rs` (100-VU mixed pass/fail wire HTTP under `trace_mode: off` & `failures_only`, hard timeouts, business rules, secret scrubbing, and `/api/v1/tests/runs/{id}/summary` REST API), `ui/src/components/RunInspector.test.tsx`, `DSL_SPECIFICATION.md` (§3.5, §10.1), and `ARCHITECTURE.md`.

### 37. Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `evento server` (LDAP / `RunManager`) — COMPLETED
- **Problem:** Running `LDAP Stress - 100 VU` (`bd9dc8c0`) inside `evento server` panicked across VUs with `task ... panicked with message "can call blocking only when running on the multi-threaded runtime"`.
- **Root Cause & Fix:** `simple-ldap`'s `StreamDropWrapper::drop()` calls `tokio::task::block_in_place` when a search stream is dropped before reaching a closed/error state (e.g., on timeout or cancellation), which panics when executed on `actix-web`'s single-threaded (`current_thread`) worker runtime.
  - Added `multi_thread_runtime_handle()` and `RuntimeFlavor::MultiThread` guards in `RunManager::execute` and `execute_shard_stateless` (`src/engine/manager.rs`).
  - Captured and threaded a multi-threaded Tokio `run_runtime: tokio::runtime::Handle` through `AppState` (`src/admin/server.rs`), `TestExecutionContext` (`src/testcases/suite_runner.rs`), `src/admin/api.rs` (`/api/v1/tests/run`, `/api/v1/runs/{id}/replay`), `src/admin/testcases_api.rs`, `src/mcp/server.rs`, `src/mcp/testcases.rs`, and `src/cli/testcases.rs`.
  - Audited and hardened `src/engine/ldap.rs` with `resolve_ldap_pool` (for `search` and `ping`) and `collect_search_entries_pooled` (offloading `simple-ldap` `streaming_search` onto `multi_thread_runtime_handle()` across both `search` and search-then-bind `authenticate` whenever invoked from a `current_thread` runtime).
- Covered in `tests/ldap_actix_runtime_test.rs` (100-VU LDAP stress, mid-stream `StreamDropWrapper` timeouts, replay, and managed TestCase run through real multi-worker `actix_web::HttpServer`, plus direct `current_thread` `LdapExecutor` and `RunManager` tests).

### 38. Poll Timeout and Run Limit Diagnostics — COMPLETED

**Requirement**

Evento must report why a poll timed out and when a client can retry a submission rejected for capacity.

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
- **Capacity Rejection Diagnostics:** Enriched `LimitExceeded` (`src/admin/server.rs`) with `limit_name` (`max_concurrent_runs` | `max_active_vus`), `current_usage`, `configured_limit`, `requested`, dynamic `retry_after_secs` (computed from active permit deadlines via `try_acquire_with_hint`, clamped `1..=30s`, defaulting to `EVENTO_CAPACITY_RETRY_AFTER_SECS` / `5s`), `to_error_json()`, and `from_http_rejection()`.
- Updated `POST /api/v1/tests/run`, replay, test-case/suite launch (`src/admin/api.rs`, `src/admin/testcases_api.rs`, `src/testcases/suite_runner.rs`) to return HTTP `429` with `Retry-After` and zero persisted run records, and updated MCP `run_test` / `run_test_case` (`src/mcp/server.rs`, `src/mcp/testcases.rs`) to emit the same structured JSON error in both Embedded and Remote modes.
- Covered with `tests/poll_and_limit_diagnostics_test.rs` and `ui/src/components/RunInspector.test.tsx`, and documented in `DSL_SPECIFICATION.md` (§5.8 and §12.3).

### 39. Admin UI Page Titles, Tables, Cards & Theme Styling — COMPLETED

**Requirement**

Update the Evento Admin UI page titles, refresh controls, tabs, tables, health cards, concurrency card, charts, typography, and theme styling.

**Acceptance criteria**

1. On Compare, Test Cases, and Data Sources, show the active page in the top bar. Use the breadcrumb form `Evento / Compare`, `Evento / Test Cases`, and `Evento / Data Sources`.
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
- **Breadcrumbs, Headers, Global Refresh & Underline Tabs (`AppShell.tsx`, `ComparePage.tsx`, `TestCasesPage.tsx`, `DataSourcesPage.tsx`, `ProfilesPage.tsx`):** Updated top bar breadcrumbs to `Evento / Compare`, `Evento / Test Cases`, and `Evento / Data Sources`; removed duplicate large titles/subtitles and page-level Refresh buttons while preserving controls/`dataset://<name>` guidance and wiring `refreshSignal` from the single global Refresh button; switched Test Cases and Profiles tabs to underline bars.
- **Tables & Dashboard Cards (`RunsPage.tsx`, `DashboardPage.tsx`):** Set Test Executions table rows to `46px` height and REPLAY buttons to ghost icons (`0.7` default / `1.0` hover opacity); updated Dashboard headings to sentence case (`13px`, weight `600`, `var(--text-secondary)`), top health cards to `16px 20px` padding with `6px` status dots and `tabular-nums`, and Server concurrency limits to an unwrapped two-column `32px`-gap grid with vertical divider, inline `source: ...`, `11px` uppercase metric labels, `24px`/`14px` baseline counts, and threshold-colored `6px` progress bars (`<70%` accent, `70–89%` warning, `>=90%` danger).
- **Charts (`ui/src/lib/format.ts`, `ui/src/components/MetricsCharts.tsx`):** Switched Memory Consumption to consistent GB units across readout/subtitle/Y-axis, rendered 4–5 evenly spaced `12px` muted X-axis timestamps with `tabular-nums`, and resolved chart stroke/grid colors dynamically from `--chart-grid`, `--chart-cpu`, and `--chart-memory` on theme updates.
- **Verification:** Covered in `ui/src/lib/format.test.ts`, `ui/src/pages/DashboardPage.test.tsx`, `ui/src/App.test.tsx` (7 Vitest files / 30 tests passing), `npm --prefix ui run typecheck`, `npm --prefix ui run build`, and `cargo test --test admin_ui_test`.

---

### 41. Bug: Dashboard Unified Storage Card Displays `SQLite` When `storage_backend` is `PostgreSQL`
- **Root cause:** `/api/status` returns `"storage_backend": "PostgreSQL"` (`StorageBackendKind::Postgres.as_str()` in `src/engine/storage/sql_store.rs`), while `ui/src/pages/DashboardPage.tsx` checks `storageBackendRaw.toLowerCase() === 'postgres'`. Because `"postgresql" !== "postgres"`, the Unified Storage card falls back to `"SQLite"` / `"Embedded SQLite (WAL mode)"` even when connected to PostgreSQL.
- **Fix:** Match `storageBackendRaw.toLowerCase().includes('postgres')` in `ui/src/pages/DashboardPage.tsx` and add a Vitest unit test covering `"PostgreSQL"`.

---

### 42. Admin UI Typography, Font Hierarchy & Contrast Improvements on Cluster Stats
- **Problem:** On `ui/src/pages/ClusterPage.tsx`, Manager and Worker telemetry readouts (`mode`, `version`, CPU %, memory MB, heartbeat age, and VU capacity) render in low-contrast muted monospace text without visual hierarchy, making key resource metrics easy to miss.
- **Goal:** Upgrade Admin UI font family, weight hierarchy, and foreground contrast (higher-contrast primary values with `tabular-nums`, distinct secondary labels, and clearer visual separation for CPU, memory, and VU utilization readouts).

---

### 43. Bug: Event Hubs `azure_entra: workload_identity` (`OAUTHBEARER`) Times Out in `kafka_client.rs`
- **Observed:** On AKS with Workload Identity env vars (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE`) injected into Worker pods, `protocol: eventhub` with `azure_entra: { credential: "workload_identity" }` timed out at 10s/30s on `FutureProducer::send`, whereas `connection_string` (`SASL_SSL` / `PLAIN`) succeeded in 259ms.
- **Next:** Inspect `WorkloadIdentityCredential` options (`tenant_id`/`token_file_path` fallback) and `librdkafka` `OAUTHBEARER` handshake logging in `src/engine/kafka_client.rs`.

---

### 44. Support Custom `ca_cert` from `tls_profile` in `ldap.rs`
- **Observed:** `src/engine/ldap.rs` reads `insecure_skip_verify` and `starttls` from `tls_profile`, but does not pass `ca_cert` into `simple-ldap`, causing self-signed LDAPS endpoints to fail TLS verification unless `insecure_skip_verify: true` is set.
- **Goal:** Parse `tls_profile.ca_cert` (PEM) into a custom `rustls::RootCertStore` (or `native-tls` connector) and pass it into `simple-ldap` so private-CA LDAPS works with strict TLS verification.

---

### 40. Add TLS Support for Cassandra & Cosmos DB
- **Observed:** `CassandraExecutor` (`src/engine/pool.rs`, `scylla 0.14`) supports username/password auth but not TLS, blocking Azure Cosmos DB Cassandra API (`:10350`).
- **Goal:** Wire `tls_profile` (`ca_cert`, client cert/key, `insecure_skip_verify`) into `scylla::SessionBuilder::ssl_context`.

---

### 45. Declarative Run-Level Error Budget / SLA (`config.sla`)
- **Problem:** Evento currently marks any run as `Failed` if even a single unrecovered step fails. During the Azure Phase 13 3-minute soak (`6cb363c8`), `2,753,582 / 2,753,584` steps passed (`99.99993%`) and only `2` steps hit a 10s timeout (`0.00007%` error rate), yet the run was marked `Failed`.
- **Goal:** Add an optional `config.sla` block (for example `max_error_rate: 0.001`, `max_p99_ms: 250`, `min_throughput_rps`) and allow `validation.business_rules` to govern terminal `Completed` vs `Failed` status when transient step errors stay within SLA, while still recording individual `failure_groups` for triage.

---

### 46. Compile-Time Warning When `mode: observe` Is Used in a Load Test
- **Observed:** In `src/engine/kafka_observe.rs`, `observe` steps are skipped during load tests (`virtual_users > 1` or duration-based runs) with only a server-side `tracing::warn!`. API, CLI, and Admin UI users receive no compile/validation warning and may assume the `observe` assertions executed.
- **Goal:** Surface a structured compile-time warning in `TestPlan` validation (`POST /api/v1/tests/validate`, `POST /api/v1/tests/run`, CLI `evento validate`/`run`, and Admin UI) whenever `mode: observe` is paired with a load configuration.

---

### 47. Expose Read-Only Built-In VU & Run Metadata (`${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, `${$env}`)
- **Problem:** `VuContext` and `VuWorker` track `vu_id`, `iteration`, and `run_id` internally, but do not expose them as built-in template variables. Using `${$context.vu_id}` failed `strict_variables: true` in Azure Phase 2 (`phase2_http_aks.yaml`), forcing extra `script` or `$faker` workarounds.
- **Goal:** Expose read-only built-ins `${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, and `${$env}` natively in `VuContext` and `strict_variables` validation so scripts can emit correlation headers and unique per-VU payloads directly.

---

### 48. Add `config.grpc.preserve_proto_field_names` Option for gRPC JSON Responses
- **Problem:** `prost-reflect` accepts `snake_case` (`.proto` field names like `f_string`) on `message:` inputs, but serializes responses as `camelCase` (`json.fString`) by default, causing unexpected validation failures.
- **Goal:** Keep `camelCase` as the backwards-compatible default, and add `config.grpc.preserve_proto_field_names: true` (via `prost_reflect::SerializeOptions::new().use_proto_field_name(true)`) so users can opt into exact `.proto` field names in `json.*` assertions.

---

### 49. Add Explicit Schema Typo Hint for `step_timeout` on Steps + Cookbook Example
- **Problem:** `config` uses `step_timeout` for the default per-step timeout, whereas individual steps use `timeout`. Writing `step_timeout` on a step fails with `422 Unknown YAML key` without suggesting `timeout`.
- **Goal:** Add an explicit schema typo hint in `src/dsl/schema_check.rs` (`"Unknown key 'step_timeout'; did you mean 'timeout'?"`) and add a clear `config.step_timeout` vs `step.timeout` override example in the Cookbook and `DSL_SPECIFICATION.md`.

---

### 50. First-Class Step Pacing (`think_time`) Excluded from Wire Metrics
- **Problem:** Using `protocol: delay` steps for VU pacing doubles `total_steps`, inflates `throughput_steps_per_sec`, and distorts `p50`/`p95`/`p99` latency percentiles with sleep durations.
- **Goal:** Support `think_time` at `config` or step level (e.g., `think_time: 50ms`) so pacing sleeps do not count toward `total_steps`, `steps/s`, or wire latency percentiles.

---

### 51. Treat `delay: 0ms` / `0s` as a Valid No-Op
- **Problem:** Passing `delay: 0ms` returns `400 delay '0ms' must be > 0`, forcing parameterized load-test templates to conditionally strip the `delay` step at `0ms`.
- **Goal:** Accept `delay: 0ms` (and `0s`) as a valid compile-time no-op.

---

### 52. Add Unified Protocol-Agnostic `response.ok` Boolean
- **Problem:** Multi-protocol scenarios must assert `response.status == 200` for HTTP/Postgres/Cassandra/Event Hubs and `response.status == 0` for LDAP and gRPC.
- **Goal:** Expose a unified boolean `response.ok` (`true` on HTTP 2xx, Postgres/Cassandra/Event Hubs success, LDAP `0`, and gRPC `0`) alongside raw `response.status` in `validate` and `track_metric`.

---

### 53. Compile-Time Error & Hint When `body:` Is Used on `grpc` Steps
- **Problem:** HTTP and Event Hubs use `body:`, whereas gRPC requires `message:`. Passing `body:` to a `grpc` step silently sends an empty protobuf message instead of failing validation.
- **Goal:** Reject `body:` on `protocol: grpc` steps at compile/validation time with the hint `"Did you mean 'message'?"`.

---

### 54. Standardize Protocol Naming (`postgres` & `https` Alias in `ConnectionProfile`)
- **Problem:** `data_sources[].source` uses `database` while steps use `protocol: postgres`, and `ConnectionProfile` rejects `protocol: https` (`422`) even though steps accept `https`.
- **Goal:** Support `postgres` consistently across `data_sources`, steps, and `ConnectionProfile`, and accept `https` as a valid alias for `http` in `ConnectionProfile`.

---

### 55. Sort Online Managers and Workers First in Cluster Topology UI
- **Problem:** Offline or terminated Managers and Workers appear mixed with (or ahead of) active nodes in `ui/src/pages/ClusterPage.tsx`, making it harder to spot the live Leader and current Workers after rolling restarts or scaling.
- **Goal:** Sort Cluster Topology lists so active `Online` nodes (with the `Leader` Manager first) appear at the top, and `Offline` / historical nodes appear at the bottom ordered by most recent `last_heartbeat_at`.

---

### 56. Graceful `SIGTERM` Node Deregistration for Sub-Second Rolling Updates
- **Problem:** Killed or rolled Manager and Worker pods remain `Online` for `~20s` (`NODE_OFFLINE_AFTER_SECS`), causing transient `managers_online` overcounts (`P10`) and `"Shard ... lost"` errors when runs start right after a pod replacement (`P11`).
- **Goal:** Send an explicit `DeregisterNode` gRPC call (or flip DB node status to `Offline`) on `SIGTERM` before process exit so Kubernetes rolling updates drain cleanly in `<1s`.

---

### 57. Default Worker-Shared `reqwest::Client` Pool for HTTP Steps
- **Problem:** Omitting `connection:` and using a bare `endpoint:` creates per-VU `reqwest::Client` instances, causing severe CPU throttling and timeouts at `200` VUs on `500m` CPU (`P11`).
- **Goal:** Default HTTP steps to a worker-shared `reqwest::Client` pool keyed by TLS/proxy profile even when `connection:` is omitted, reserving isolated per-VU clients for opt-in `isolated_client: true`.

---

### 58. Configurable PostgreSQL Storage Pool Size (`--db-max-connections` / `EVENTO_DB_MAX_CONNECTIONS`)
- **Problem:** `SqlStore` hardcodes `max_connections(20)` (`src/engine/storage/sql_store.rs`), capping `Standard_B1ms` (`max_connections=50`) at 2 Managers.
- **Goal:** Add `--db-max-connections` / `EVENTO_DB_MAX_CONNECTIONS` (default `20`, configurable down to `5–10` for multi-Manager small PG tiers), and optionally persist/display the setting in the Admin UI (`server_settings` with a restart-required indicator, since `sqlx::Pool` sets `max_connections` at pool initialization).

---

### 59. Heap Profiling in Release Images (`-profiling` / `jemalloc_pprof`)
- **Observed:** In `v0.4.7` container images, `/debug/pprof/heap?format=stats` returned `heap_profiler_compiled: false`.
- **Goal:** Publish an optional `-profiling` container image tag (or compile with `--features profiling-heap` + `MALLOC_CONF=prof:true` runtime toggle) so production memory leaks can be triaged with live heap flamegraphs without rebuilding from source.
