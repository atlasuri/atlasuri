# evento Product Backlog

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

### 15. Async Observation & Additional Protocols
- Implement Kafka `mode: observe` (consumer/CDC matching with `within` temporal assertions).
- Extract full rows (`json.rows`) in `CassandraExecutor`.
- Generic `gRPC` unary & server-streaming (`tonic`, `prost-reflect`, `protox`, Server Reflection, `DescriptorPool` cache, `config.grpc` defaults, TLS/mTLS, `grpc-status-details-bin` decoding) is COMPLETED; add client/bidirectional gRPC streaming and `JMS`/`AMQP` protocol executors.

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

### 18. Headerless CSV Data Sources
- Add `has_header` (boolean, default `true`) and optional `columns` list (`Vec<String>`) to `DataSource` in `src/dsl/dsl_parser.rs` for `source: csv`.
- Support positional fallback keys (`col_0`, `col_1`, ...) in `src/engine/data_source.rs` when `has_header: false` and `columns` is omitted.
- Validate `has_header` and `columns` in `src/dsl/schema_check.rs` (including empty column names, duplicate column names, and `columns` mismatch with row width), add `RunManager` runtime tests, and document the fields in `DSL_SPECIFICATION.md`.

### 19. Admin UI Run Replay — COMPLETED
- Added `run:<id>:yaml` persistence (`SledStore::store_run_yaml` / `get_run_yaml`) across `POST /api/v1/tests/run`, replay, MCP `run_test`, and `evento run`, plus `replayed_from_run_id` lineage across `PlanMetadata`, `RunOperationalStats`, `RunSummary`, and `GET /api/v1/tests/runs/{run_id}` (`replayable` + `replayed_from_run_id`).
- Added single and batch replay endpoints (`POST /api/v1/tests/runs/{run_id}/replay`, `POST /api/runs/{run_id}/replay`, `POST /api/v1/tests/runs/replay`, `POST /api/runs/replay`) with optional `config` and `variables` overrides, `redact_map` secret protection on persisted plans, and explicit failure status codes (`404`, `422`, `400`, `429`, and `207 Multi-Status` for partial batch failures).
- Added single-run `Replay`, multi-select batch `Replay Selected`, `ReplayDialog` overrides, clickable status banner, and parent/child lineage links in `ui/` (`RunsPage.tsx`, `RunInspector.tsx`, `ReplayDialog.tsx`), covered by Vitest and end-to-end `tests/admin_ui_test.rs` runtime tests.

### 20. Table of Contents for eDSL Specification — COMPLETED
- Added a maintained `## Table of Contents` with clickable GitHub-style anchor links and RFC/implementation status markers (`Implemented`, `Partial`, `Planned`) at the top of `DSL_SPECIFICATION.md`, and reordered Section `3.4` (`Mock Resolution Strategy`) into proper sequence after `3.3`.
- Added `test_67_dsl_specification_toc_consistency` in `src/dsl/tests.rs` to verify that every non-fenced heading in `DSL_SPECIFICATION.md` appears in the Table of Contents and all anchor links resolve without drift.

### 21. Iteration Controls, Data-Source Exhaustion & Loop Failure Continuation
- Add `config.iterations` and a `data_sources` exhaustion mode (e.g., `until_eof` / `repeat: once`) in `src/dsl/dsl_parser.rs`, `src/engine/data_source.rs`, and `src/engine/worker.rs` so 1 or more VUs can consume every row once and stop cleanly at EOF without wrapping.
- Add `continue_on_failure` (default `false`) and `on_failure` handling inside `loop` / `do` blocks in `src/engine/worker.rs` so failed loop iterations are recorded while remaining iterations continue.
- Validate the new fields in `src/dsl/schema_check.rs`, add `RunManager` runtime tests (single-VU and multi-VU EOF, partial failures, and `strict_variables`), and document them in `DSL_SPECIFICATION.md`.

### 22. Centralized Named Auth, Certificate & Connection Profiles — COMPLETED
- Implemented `src/profiles/` (`models.rs`, `secrets.rs`, `tls_validate.rs`, `store.rs`, `oauth.rs`) with environment-namespaced `auth_profiles`, `tls_profiles`, and `connections` (`(env, name) -> ("default", name)` fallback), AES-256-GCM at-rest encryption (`enc:v1:...` via `EVENTO_MASTER_KEY` or `0600` `<data_dir>/master.key`), pluggable `SecretResolver` (`env://` / `${VAR}`), cryptographic `rustls` + `x509-parser` TLS/mTLS validation, single-flight `OAuthTokenCache` (`oauth2_client_credentials` + generic `token_endpoint` with 401 refresh), and `409 Conflict` referential delete protection.
- Added worker-shared `PoolManager` (`src/engine/pool.rs`) wired through `RunManager`, `VuWorker`, `VuContext`, `DataSourceRegistry`, and all protocol executors (`http`/`https`, `grpc`, `postgres`, `ldap`, `kafka`, `cassandra`), plus eDSL `config.env`, `connection`, `path`, `auth_profile`, `tls_profile`, strict pre-run validation, CLI (`--profiles`, `--env`, `evento profiles ...`), REST API (`/api/v1/environments/...`, `/api/v1/profiles/validate-tls`), MCP tools (`list_profiles`, `create_profile`, `update_profile`, `delete_profile`, `validate_tls_profile`), Admin UI `Profiles` page + `ReplayDialog`/`RunInspector` env support, `DSL_SPECIFICATION.md`, and `COOKBOOK.md` Chapter 10.

### 23. Managed Test Cases, Suites & Scheduled Execution — COMPLETED
- Added `src/testcases/` (`models.rs`, `store.rs`, `suite_runner.rs`, `scheduler.rs`) with Sled-isolated `tc:*`, `suite:*`, `suiterun:*`, and `sched:*` storage, immutable `TestCaseVersion` snapshots (`v1`, `v2`, ...), `draft` (profile-tolerant) vs `active`/`archived` validation, `409 Conflict` delete protection (`?force=true`), `verify_story_tests`, first-class `Suite` execution (`concurrency` semaphore + `fail_fast` skip gate), and background `TestScheduler` (5/6-field cron + IANA `chrono-tz`, one-time `run_at`, overlap skip `skipped_overlap`, startup misfire skip `missed_on_restart`, 429 retry/`throttled`), plus `PlanMetadata`/`RunListItem` lineage (`test_case_id`, `test_case_version`, `suite_run_id`, `schedule_id`).
- Added REST endpoints (`/api/v1/testcases/...`, `/api/v1/suites/...`, `/api/v1/suite-runs/...`, `/api/v1/schedules/...`) in `src/admin/testcases_api.rs`, dual-mode CLI (`evento testcases / suites / schedules` with folder `import`/`export`), 11 MCP tools (`create_test_case`, `update_test_case`, `get_test_case`, `list_test_cases`, `delete_test_case`, `run_test_case`, `create_suite`, `list_suites`, `run_suite`, `schedule_test_case`, `verify_story_tests`), bounded Prometheus gauges/counters (`evento_test_cases_total`, `evento_suites_total`, `evento_schedules_enabled`, `evento_scheduled_runs_total`, `evento_suite_runs_total`), Admin UI `TestCasesPage.tsx` + `RunInspector.tsx` lineage links + Vitest/integration coverage, and docs (`DSL_SPECIFICATION.md`, `README.md`, `wiki/Admin-UI-and-Run-Replay.md`).

### 24. Namespaced Scoped Global Variables (`ProfileKind::Variables`) — COMPLETED
- Extended `src/profiles/` (`models.rs`, `secrets.rs`, `variables.rs`, `store.rs`) with `ProfileKind::Variables`, strongly-typed `VariableValue` (`string`, `integer`, `float`, `bool`), dotted namespace scopes (`*` or `[A-Za-z0-9._-]+`), two-dimensional `(env, test_namespace)` precedence resolution (`payments.checkout.smoke -> payments.checkout -> payments -> * -> default`), AES-256-GCM at-rest encryption + `[REDACTED]` masking/preserve-on-`PUT` for `secret: true`, variable-to-variable `{{other_var}}` graph resolution with DFS cycle detection + depth cap `8`, `SecretResolver` URI expansion, `profiles.yaml` `variables:` loader (shorthand scalar, typed/untagged object, multi-scope list), and in-memory cross-profile interpolation (`connections` + `auth_profiles`).
- Added `src/dsl/globals.rs` (`resolve_yaml_globals`) for injection-safe `serde_yaml::Value` AST parameterization over `config` and `data_sources` (guarding against `config.env` self-references and type mismatches), `config.variables` local seeding, `VuContext`/`VuWorker`/`RunManager` precedence & secret scrubbing across traces/status, non-secret `resolved_global_variables` + `secret_variable_names` audit snapshots in `RunOperationalStats`/`RunSummary`, REST CRUD (`/api/v1/environments/{env}/variables` + `POST /api/v1/tests/validate`), CLI `--kind variables` flags, dedicated MCP variable tools (`list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`) plus documented `create_profile`/`update_profile` variable schemas, Admin UI `ProfilesPage` Variables tab + `RunInspector` card, `DSL_SPECIFICATION.md` §3.9, and Cookbook Chapter 11 (`docs/cookbook/11_global_variables.md`).

### 25. In-Process Continuous & On-Demand Profiling (Manager & Worker)
- Add opt-in `tokio-console` instrumentation (`console-subscriber` behind a Cargo feature flag + `--cfg tokio_unstable`) for both Manager and Worker binaries to inspect async task scheduling, waker stalls, and lock contention.
- Expose an authenticated `pprof` CPU and heap profiling endpoint on the Manager admin HTTP server (`GET /debug/pprof/profile`, `GET /debug/pprof/heap`).
- Add an opt-in `--debug-port` HTTP listener on the Worker binary (`evento worker --debug-port <PORT>`) exposing per-worker `/metrics` and `pprof` CPU/heap endpoints without breaking the zero-trust Worker invariant (no `DATABASE_URL` or `EVENTO_MASTER_KEY`).
- Cover with `tests/` runtime integration tests and document the flags/endpoints in `ARCHITECTURE.md` and `DSL_SPECIFICATION.md`.
