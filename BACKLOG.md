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

### 26. Memory-Mapped `data_sources` (HA Leasing), Pluggable Blob Store, MCP Discovery & Grafana Observability — COMPLETED
- Implemented zero-copy `MappedDataSource` (`memmap2` + `csv::ByteRecord` + streaming JSON array/NDJSON byte-span indexer) and deterministic `ChaCha8Rng` `MappedSchedule` supporting `sample_size`, `max_uses` (including permutation-backed `random` + `max_uses`), `lease_batch_size`, `on_exhausted` (`stop_vu` | `fail`), `seed`, and `path: "dataset://<id_or_name>"`.
- Added pluggable content-addressed `FeedStore` (`file://` local/RWX PVC, `s3://` AWS S3, `az://`/`abfs://` Azure Blob Storage via `object_store`) with streaming upload limit `EVENTO_MAX_FEED_BYTES` (default `2 GiB`), `413 Payload Too Large` enforcement, `0444` atomic rename immutability, Secondary Manager cache-miss hydration, `data_sources` + `data_feed_leases` SQLite/PostgreSQL tables, and atomic `claim_data_feed_batch`.
- Extended `ClusterService` gRPC with `StreamDataSource` (`64 KiB` chunks + SHA-256 verification), `LeaseDataBatch`, `DataFeedManifest`, and `WorkerFeedMetricsDelta`, plus `FailoverClusterClient` and `WorkerFeedCache` refcounted cleanup.
- Added `/api/v1/data-sources` streaming REST CRUD endpoints (`409 Conflict` active-run delete guard), Admin UI `DataSourcesPage.tsx`, 3 MCP tools (`list_data_sources`, `inspect_data_source` hard-capped at 20 rows, `suggest_data_feed_config`), 4 Prometheus `evento_data_feed_*` metrics, `deploy/grafana/evento-dashboard.json` + `evento-alerts.yaml`, Cookbook Recipe 5.9, and `tests/data_feed_ha_test.rs` + `tests/mcp_data_sources_test.rs`.

### 27. Live In-Run Telemetry & Test Run Progress (Run Duration, Throughput/Latency, Resource Usage)
- **Problem:** During an active load run, the Admin UI Run Inspector cards (Run Duration, Throughput & Latency, Resource Usage) do not show live values. The values appear only when the run completes. The operator cannot see the progress of the test run. Long runs (for example, 1,000,000 dataset rows at 10 VUs, about 8 h) give no live feedback.
- **Configurable refresh interval:** The operator selects `1m`, `5m`, or `10m` (default `1m`).
  - Set the server default with `EVENTO_LIVE_STATS_INTERVAL` (allowed values: `1m`, `5m`, `10m`). Reject other values loudly at startup.
  - Let the operator change the interval per view in the Admin UI Run Inspector (selector: 1 min / 5 min / 10 min).
- Snapshot partial `RunSummary` values from the streaming `HDRHistogram` collector and `ResourceSampler` at the selected interval.
- Expose snapshots through `GET /api/v1/tests/runs/{run_id}/summary?live=true` and a push channel (SSE `GET /api/v1/tests/runs/{run_id}/stream`).
- Return live `elapsed_ms`, `throughput_steps_per_sec` (cumulative and rolling window), `min/avg/p50/p95/p99/max` latency, error rate, `custom_metrics`, and current CPU/RSS/network values.
- **Test run progress (new metric):**
  - Data-feed progress: rows used, rows remaining, and percent complete per `data_sources` entry (for example, `412,000 / 1,000,000 keys, 41.2%`), based on `sample_size` × `max_uses`.
  - Duration progress: elapsed vs `ramp_up + duration`, and the current phase (`ramp_up`, `steady_state`, `draining`).
  - VU progress: active, completed, failed, and stopped (`stop_vu` on exhaustion) VU counts.
  - Estimated time to completion (ETA) from the rolling throughput. Use the earlier of data-feed exhaustion and duration end.
  - Show a progress bar and ETA in the Run Inspector and the runs list.
  - Export as Prometheus gauges without a high-cardinality `run_id` label (for example, `evento_run_progress_ratio{namespace,env}`, `evento_data_feed_rows_remaining{namespace,source}`) so the existing Grafana dashboard (`deploy/grafana/evento-dashboard.json`) can show them.
- Merge Worker shard deltas in distributed runs, so live values and progress cover the whole cluster.
- Update the Admin UI cards in place without a page reload. Show a "LIVE" badge and the snapshot age.
- **Storage:** Live snapshots follow the global retention settings (`--retention-ttl`, `--retention-max-runs`, `--retention-sweep-interval`, item 16). Do not add a separate retention setting.
- Graceful degradation: if the stream disconnects, the UI falls back to polling and shows a "stale" warning. A stats failure must never stop or slow the run.
- Expose the same live snapshot and progress through MCP `get_run_results` and `list_runs` for runs in the `Running` state.
- Cover with `tests/` runtime tests (multi-VU duration run, data-feed exhaustion progress, each interval value, invalid interval rejection, distributed merge, disconnect/reconnect, retention sweep) and document in `DSL_SPECIFICATION.md` and `ARCHITECTURE.md`.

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

### 30. Bug: `RunInspector` Does Not Re-Fetch `/summary` When a Run Transitions from `Running` to `Completed`
- **Problem:** In `ui/src/components/RunInspector.tsx`, the `useEffect` that calls `fetchRunSummary`, `fetchRunResults`, and `fetchRunShards` depends only on `[run.run_id]`.
- When an operator opens a run while `run.state` is `Running` (before `/summary` is populated or if `/summary` initially fails) and the run later finishes (`Completed`/`Failed`/`Cancelled`), `RunInspector` does not re-fetch `/summary`.
- As a result, Run Duration shows `0 ms`, Throughput & Latency shows `0.00 steps/s` (`Total: 0`), Resource Usage shows `Resource samples not recorded`, and the VU Instances table stays stuck on the stale `Running`/`Pending` snapshot until the page is reloaded or the panel is reopened.
- **Fix:** Include `run.state` (and/or `run.completed_at`) in the `useEffect` dependency array (or trigger a refresh when `run.state` transitions out of `Submitted`/`Running`), surface `/summary` fetch errors instead of swallowing them silently, and verify with a UI/integration test covering the `Running` → `Completed` transition.

### 31. Runtime-Editable Server Concurrency Limits (`max_active_vus`, `max_concurrent_runs`) in Admin UI
- **Problem:** `RunLimiter` stores `max_active_vus` (default `500`) and `max_concurrent_runs` (default `10`) as fixed startup values in `src/admin/server.rs`. Operators must restart `evento server` to raise or lower these limits, which interrupts active runs or monitoring.
- Replace the plain `usize`/`u32` fields on `RunLimiter` with `AtomicUsize`/`AtomicU32` (preserving `Acquire`/`Release` ordering under `guard`) so limits can be updated safely at runtime without restarting.
- Add `GET /api/v1/admin/settings/concurrency` and `PUT /api/v1/admin/settings/concurrency` (rejecting `0` or invalid values loudly with `400 Bad Request`, and never killing already-running runs if a limit is lowered below current active counts).
- Expose a Server Settings panel in the Admin UI (and an optional MCP tool) showing current vs max `active_vus` and `active_runs` with inline edit controls, and update `evento_max_active_vus` / `evento_max_concurrent_runs` Prometheus gauges immediately.
- Persist updated limits in the server store (with startup CLI flags / `EVENTO_MAX_ACTIVE_VUS` / `EVENTO_MAX_CONCURRENT_RUNS` taking explicit precedence when set) and cover with `tests/` runtime tests.

### 32. Standardized Run, Test Case & Suite Comparison with AI-Generated Inferences (Admin UI + REST + MCP)
- **Problem:** Comparing two runs (for example, 400 VU vs 800 VU, or before/after Azure replica scaling), two versions of a test case, or two test suite runs currently requires manual inspection of separate JSON payloads or Admin UI screens.
- **Standardized Comparison Model (`RunComparisonReport`):**
  - Support comparing any two targets of the same kind: `(run_id_a, run_id_b)`, `(test_case_id_a[@version], test_case_id_b[@version])` (using latest or specified runs), or `(suite_run_id_a, suite_run_id_b)`.
  - Compute structured deltas and percent changes across throughput (`throughput_steps_per_sec`), latency percentiles (`min`/`avg`/`p50`/`p95`/`p99`/`max`), error rate, `unrecovered_failures`, `custom_metrics` (including `by_dimension` breakdowns), `validation.business_rules`, VU states/latency distributions, and host `resources` (`avg_cpu_pct`, `peak_cpu_pct`, `avg_rss_mb`, `peak_rss_mb`, `net_rx_bytes`, `net_tx_bytes`).
  - Highlight config/plan diffs (`virtual_users`, `ramp_up`, `duration`, `step_timeout`, `data_sources`, `mock_strategy`, endpoint/headers) and classify regressions vs improvements against configurable thresholds (for example, p95 regression > 20%, error rate delta > 1%).
- **AI-Generated Inferences:**
  - Generate structured, evidence-backed inferences (for example: backend saturation when throughput plateaus while VUs double and p95/p99 spikes; client-side CPU/RSS bottleneck; connect-timeout spike during ramp-up; status-code shift).
  - Support deterministic rule-based bottleneck diagnostics by default (zero external dependency) plus an optional configurable LLM narrative summary when an AI provider is configured, with graceful fallback if the AI provider is unavailable or times out.
- **REST API & MCP:**
  - Add `POST /api/v1/tests/compare` (or `GET /api/v1/tests/compare?kind=run|test_case|suite&a=...&b=...`).
  - Add MCP tool `compare_results` (`kind`: `run` | `test_case` | `suite`, `left_id`, `right_id`, optional `left_version`/`right_version`, optional `include_ai_summary`) returning the structured delta report and inferences.
- **Admin UI:**
  - Add a side-by-side **Compare** view accessible from the Runs list, Test Cases page, and Suites & Runs page, showing metric delta cards (green/red badges), config diff, custom-metric/business-rule comparison, and the AI Inferences panel, with JSON/Markdown export.
- Cover with `tests/` runtime tests (run-vs-run, test-case-vs-test-case, suite-vs-suite, missing ID `404`, mismatched kinds `400`, AI provider fallback) and document in `DSL_SPECIFICATION.md` and `ARCHITECTURE.md`.

### 33. Zero-Memory Shuffling with Small-Domain Feistel Bijections (Cycle-Walking FPE)
- **Academic basis:** Format-Preserving Encryption and cycle-walking Feistel networks (Black & Rogaway, *Ciphers with Arbitrary Finite Domains*; Bellare et al., *Format-Preserving Encryption*), and bijective shuffling (*Bandwidth-Optimal Random Shuffling*).
- **Problem (current code, `src/engine/mapped_data_source.rs`):** `MappedSchedule` allocates heap arrays to shuffle rows:
  - `sample_size` uses `rand::seq::index::sample` and copies the chosen spans into `sampled_spans: Vec<RowSpan>` (16 bytes per row: 16 MB for 1M rows).
  - When `sample_size` is not set, `source.spans().to_vec()` copies the full span table (80 MB for 5M rows).
  - `max_uses` with `shuffle`/`random` builds `bounded_order: Vec<u32>` of `sample_size × max_uses` entries and runs Fisher-Yates.
  - `shuffle` without `max_uses` rebuilds `EpochShuffleCache.order: Vec<u32>` (one entry per row) at every epoch boundary.
  - On HA failover, the Secondary Manager must rebuild and reshuffle these arrays before it can continue from `next_cursor`.
- **Technique:** Treat a shuffle of `N` items as a keyed bijection `f_K: {0..N-1} → {0..N-1}`.
  - Use a 4-round balanced Feistel network over the smallest even-bit domain `2^(2h) ≥ N`, so the domain is less than `4N`.
  - Apply cycle-walking: re-encrypt until the output is `< N`. The walk always ends, because the permutation cycle that holds the input returns to `[0, N)`. The expected number of encryptions is at most 4.
  - Derive round keys from `(rng_seed, schedule_version, epoch)`. Use a fast keyed round function (for example, SipHash-1-3 or a splitmix64/wyhash mixer over ChaCha8-derived keys).
  - Each lookup takes `O(1)` expected time and `O(1)` memory, with zero heap allocation.
- **Application in `evento`:**
  - `sample_size` without replacement: row for sample slot `i` = `f_K(i)` for `i < sample_size`. Every output is unique because `f_K` is a bijection. Remove the `sampled_spans` copy.
  - `shuffle` per epoch: dispatch cursor `c` → row = `f_K(g_{K,epoch}(c mod k))`, where `g` is a second Feistel permutation over `[0, k)`. Remove `EpochShuffleCache`.
  - `max_uses` with `shuffle`/`random`: permute `[0, k × max_uses)` and map `p → p mod k`. Each sampled row is then used exactly `max_uses` times. Remove `bounded_order`.
  - `random` without `max_uses`: keep the current per-cursor derived-seed draw. It is already `O(1)`.
  - Instant HA failover: the Secondary Manager builds the Feistel key from `rng_seed` and evaluates `f_K(next_cursor)` at once. It does not rebuild or reshuffle arrays.
  - Optional: `LeaseDataBatch` sends cursor ranges only, and Workers compute the row indices locally. This makes the gRPC lease messages smaller.
- **Memory saved (5M rows, `sample_size: 1000000`, `max_uses: 1`):** about 16 MB `sampled_spans` + 4 MB `bounded_order` + the temporary `index::sample` buffer (up to about 20 MB) → 0 bytes. With no `sample_size`, the 80 MB span copy and the 20 MB epoch array → 0 bytes.
- **Edge cases and requirements:**
  - **No backward compatibility (decision 2026-12-13):** Evento has made no public stability promise yet. Replace the ChaCha8 + Fisher-Yates schedule completely, and remove the old code paths. The same `seed` selects different rows after the upgrade. Do not keep a `schedule_algorithm` version field or a mixed-version failover path. All Managers in a cluster must run the same version. State in the release notes that `seed` values from earlier versions give different rows.
  - **`sequential` + `sample_size` (decision 2026-12-13):** Unordered output is acceptable. Do not sort the sample, and do not keep a sorted `Vec<u32>`. `sequential` with `sample_size` dispatches the sampled rows in Feistel slot order (`f_K(0), f_K(1), …`), which is deterministic for a given `seed` but not in file order. `sequential` without `sample_size` keeps file order (identity mapping, no Feistel). Document this in `DSL_SPECIFICATION.md` §4.2.
  - **Randomness quality:** `f_K` is a pseudorandom permutation from a keyed family. It is not drawn uniformly from all `N!` permutations. This is enough for load-test data feeds. Do not use it for statistical or security purposes. Document this.
  - Handle `N = 1`, `N = 2`, `N` an exact power of 4, `N` just above a power of 4 (worst-case cycle-walk), `N` near `u32::MAX` and above it (use `u64` domains), and `sample_size > N` (clamp, as now).
- **Validation:** Add property tests (`proptest`) that check the bijection (no duplicates, full coverage) for many `N` values. Add a chi-square uniformity check for the position of each index. Add `criterion` benchmarks against the current Fisher-Yates path. Add `tests/` runtime tests: multi-VU `RunManager` runs with zero duplicate rows, and HA failover mid-run with no duplicates or drift in `max_uses`. Remove or rewrite existing tests that assert the old ChaCha8 + Fisher-Yates row order.
- Update `DSL_SPECIFICATION.md` §4.2 (sampling semantics, unordered `sequential` + `sample_size`, and the note that `seed` gives the same rows only within the same Evento version) and `ARCHITECTURE.md`.

### 34. Elias-Fano Quasi-Succinct Byte-Offset Index for `MappedDataSource` (+ On-Disk Sidecar)
- **Academic basis:** Sebastiano Vigna, *Quasi-Succinct Indices*, and Elias-Fano compression of monotone sequences.
- **Problem (current code):** `MappedDataSource.spans: Vec<RowSpan>` stores `RowSpan { start: u64, len: u32 }`. With alignment, this is 16 bytes per row: 80 MB for 5M rows. Every Manager restart, Secondary Manager cache hydration, and Worker cache load also repeats a full single-pass scan of the CSV/JSON file to rebuild the index.
- **Technique:** Row start offsets increase strictly (`0 ≤ x_0 < x_1 < … < x_{n-1} ≤ U`). Elias-Fano encoding splits each offset into packed lower bits and a unary upper-bit vector with broadword `select` support. It uses about `2 + ⌈log2(U/n)⌉` bits per row, near the information-theoretic lower bound, and keeps `O(1)` random access (`select(i)`).
- **Expected sizes:**
  - 5M rows, about 1 GB file (about 200 bytes per row): 80 MB → about 6 MB (`2 + 8 = 10` bits per row).
  - Current `loadtest_keys_5m` dataset (5M rows, 126 MB, about 25 bytes per row): 80 MB → about 4.4 MB (`2 + 5 = 7` bits per row).
- **Design:**
  - **CSV:** Encode the start offsets only. Get the end of row `i` from `start(i+1)`, minus the line terminator. Handle `\n` and `\r\n` line endings, quoted fields with embedded newlines (take offsets from the `csv` parser, not from a newline scan), a last row without a trailing newline, trailing blank lines, and a header row.
  - **JSON array / NDJSON:** The ends cannot be derived (commas, whitespace). Encode the interleaved sequence `[s_0, e_0, s_1, e_1, …]` as one non-decreasing Elias-Fano sequence (`2n` elements).
  - Use the Elias-Fano iterator for contiguous lease batches, and `select(i)` for random/Feistel access (item 33).
  - **Crate choice:** Evaluate `sux` (Vigna's Rust implementation) and `sucds` (`EliasFano`). Compare `select` latency, build time, serialization support, and maintenance status. License rule (decision 2026-12-13): any OSI-approved open-source license is allowed. No specific license is required.
- **On-disk sidecar index:**
  - At upload time (`POST /api/v1/data-sources`), build `<sha256>.ef.v1` and store it in the same `FeedStore` backend as the dataset (`file://`, `s3://`, `az://`), with the same `0444` immutability.
  - Sidecar header: magic bytes, format version, dataset SHA-256, row count, header row offset, line-ending flags, and a checksum of the sidecar.
  - Record `index_format` and the sidecar size in the `data_sources` table.
  - Manager restarts, Secondary Manager hydration, and Workers load the sidecar and skip the CSV scan. `StreamDataSource` also streams the sidecar to Workers.
- **Graceful degradation:** If the sidecar is missing, corrupt, has a wrong SHA-256, or has an unknown format version, rebuild the index with a single-pass scan, log a warning, and increment a metric. Never fail the run because of the sidecar alone. Rewrite the sidecar only through the atomic rename path.
- **Observability:** Add `evento_data_feed_index_bytes{format}` (`raw` | `elias_fano`), `evento_data_feed_index_build_seconds`, and `evento_data_feed_sidecar_total{result}` (`hit`, `miss`, `corrupt`, `version_mismatch`). Show the index format and index size in `inspect_data_source` and in the Admin UI `DataSourcesPage.tsx`.
- **Validation:** `criterion` benchmarks for `select` latency compared with `Vec<RowSpan>` (it must not lower the dispatch rate at the target RPS). Exact round-trip equality tests between the raw spans and the Elias-Fano spans for CSV (LF, CRLF, quoted multiline fields, Unicode, no trailing newline), JSON arrays, and NDJSON. Sidecar corruption, truncation, and version-mismatch tests. `tests/` runtime tests that run `RunManager` from a sidecar-loaded dataset, including HA failover and Worker cache hydration.
- Update `DSL_SPECIFICATION.md` §4.2 and `ARCHITECTURE.md`.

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

### 36. Readable, Deduplicated Run Failure Summary & Pass/Fail Breakdown in Admin UI
- **Problem:** When multiple VUs fail or panic during a load test, `RunManager` joins every VU error string with `; ` into `RunState::Failed(String)`. `RunInspector.tsx` renders this raw string in both the header and the `Run Failed` alert box, producing a wall of repeated text that is hard to read and hides how many VUs and steps succeeded versus failed.
- **Structured & Deduplicated Failure Summary:**
  - Group identical or normalized error signatures (for example, stripping per-VU/task IDs and iteration numbers) into `(signature, count, affected_vu_count, sample_vu_ids, first_seen, last_seen)`.
  - Cap the top-level `RunState::Failed` message (for example, top 3 unique error groups with counts and a concise summary such as `82/100 VUs failed (94,120/95,000 steps passed)`), while keeping full per-error-group details in `RunSummary.failures`.
- **Admin UI (`RunInspector.tsx`):**
  - Show a compact one-line failure headline in the header (no multi-line overflow).
  - In the `Run Failed` banner, show a clear **Pass vs Fail** breakdown first (`VUs: X completed / Y failed`, `Steps: A passed / B failed (C% success)`), followed by a collapsible, deduplicated table/list of unique error signatures with occurrence counts and sample VU IDs.
- Cover with `tests/` runtime tests (100-VU failure grouping, mixed pass/fail counts, single-line header truncation) and UI component tests.

### 37. Bug: `can call blocking only when running on the multi-threaded runtime` Panic in `evento server` (LDAP / `RunManager`) — COMPLETED
- **Problem:** Running `LDAP Stress - 100 VU` (`bd9dc8c0`) inside `evento server` panicked across VUs with `task ... panicked with message "can call blocking only when running on the multi-threaded runtime"`.
- **Root Cause & Fix:** `simple-ldap`'s `StreamDropWrapper::drop()` calls `tokio::task::block_in_place` when a search stream is dropped before reaching a closed/error state (e.g., on timeout or cancellation), which panics when executed on `actix-web`'s single-threaded (`current_thread`) worker runtime.
  - Added `multi_thread_runtime_handle()` and `RuntimeFlavor::MultiThread` guards in `RunManager::execute` and `execute_shard_stateless` (`src/engine/manager.rs`).
  - Captured and threaded a multi-threaded Tokio `run_runtime: tokio::runtime::Handle` through `AppState` (`src/admin/server.rs`), `TestExecutionContext` (`src/testcases/suite_runner.rs`), `src/admin/api.rs` (`/api/v1/tests/run`, `/api/v1/runs/{id}/replay`), `src/admin/testcases_api.rs`, `src/mcp/server.rs`, `src/mcp/testcases.rs`, and `src/cli/testcases.rs`.
  - Audited and hardened `src/engine/ldap.rs` with `resolve_ldap_pool` (for `search` and `ping`) and `collect_search_entries_pooled` (offloading `simple-ldap` `streaming_search` onto `multi_thread_runtime_handle()` across both `search` and search-then-bind `authenticate` whenever invoked from a `current_thread` runtime).
- Covered in `tests/ldap_actix_runtime_test.rs` (100-VU LDAP stress, mid-stream `StreamDropWrapper` timeouts, replay, and managed TestCase run through real multi-worker `actix_web::HttpServer`, plus direct `current_thread` `LdapExecutor` and `RunManager` tests).
