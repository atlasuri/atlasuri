# <img src="./atlasuri-asset-library/assets/icons/adaptive/yaml-dsl.svg" width="26" height="26" alt="eDSL Cookbook" /> atlasuri eDSL Cookbook

The built-in `atl` command accepts the same options as `atlasuri` in every CLI example.

> **Audience:** Autonomous AI Agents (via MCP / CLI / REST) and Software / QA / SRE Engineers.  
> **Status:** Complete Verified Library — **12 Chapters** (`103` Runnable Recipes + `1` Module Schema Fixture + `9` Negative Compile/Schema/Guardrail Fixtures + `2` Profiles References across Chapters 1–12).
> **Companion Reference:** [DSL_SPECIFICATION.md](./DSL_SPECIFICATION.md)  
> **Automated Harness:** [`tests/cookbook_test.rs`](./tests/cookbook_test.rs)

---

## Why This Cookbook Exists

The [eDSL Specification](./DSL_SPECIFICATION.md) is the authoritative RFC for syntax and semantics, including both implemented capabilities and planned future extensions. However, when an **AI automation agent** or **new engineer** writes an `atlasuri` script from scratch, reading a reference specification alone is not enough — real-world failures almost always happen at the **intersections** of features (for example: `strict_variables` combined with Rhai scripts, `mock_strategy: required` combined with pure script steps, `poll` + `until` combined with stateful `mock.responses`, or `data_sources` combined with `duration` vs multi-VU batches).

This Cookbook is both:
1. **A self-explanatory, layered user guide** (`docs/cookbook/*.md`) that builds from a single request to complex distributed flows.
2. **A machine-verified executable pattern library** (`cookbook/recipes/**/*.yaml`) continuously compiled and executed by [`tests/cookbook_test.rs`](./tests/cookbook_test.rs).

### Modular Layout

- **`COOKBOOK.md` (this page)** — Golden rules, verification contract, and master chapter index.
- **`docs/cookbook/`** — Self-explanatory chapter tutorials with conceptual walkthroughs, CLI output parsing examples, and pitfalls.
- **`cookbook/data/`** — Shared CSV and JSON fixtures used by data-driven recipes.
- **`cookbook/recipes/`** — Copy-pasteable, strict-schema-valid `.yaml` plans grouped by chapter.
- **`tests/cookbook_test.rs`** — Rust integration harness that statically validates every recipe, runs them against an in-process mock target, and verifies doc/index consistency.

### The Verification Contract

Every recipe promoted from `Planned` to `Verified` in this Cookbook MUST satisfy all four guarantees:

1. **Schema-Valid:** Passes `atlasuri validate` (zero unknown-key or compiler warnings).
2. **Engine-Executed:** Runs end-to-end against the live `atlasuri` runtime (backed by an automated test in [`tests/cookbook_test.rs`](./tests/cookbook_test.rs)).
3. **Strict-Safe:** Explicitly states compatibility with `config.strict_variables: true` and `mock_strategy: required | auto | disabled`.
4. **Telemetry-Documented:** Documents exact `RunState`, `StepStatus`, `context_after`, and `RunSummary` expectations so agents know how to assert success.

---

## Agent Pre-Flight Checklist (Golden Rules)

Before authoring or modifying any eDSL plan, verify these high-impact rules:

| # | Rule | Why It Matters |
|---|------|----------------|
| 1 | **No invented keys** | `TestPlan::from_yaml_str` enforces strict schema keys. Unknown keys fail compilation with Levenshtein suggestions (custom metadata must use `x-*` prefix). |
| 2 | **Distinguish Implemented vs Planned** | Check the status tags in [DSL_SPECIFICATION.md](./DSL_SPECIFICATION.md#table-of-contents). Do not generate `runtime: python`, `runtime: wasm`, or `mode: replay`/`scheduled` when targeting immediate execution. |
| 3 | **Non-2xx HTTP fails by default** | `fail_on_http_error` defaults to `true`. To test 4xx/5xx responses (and extract/validate their bodies), set `expected_status: [404]` (or `fail_on_http_error: false`, or include a `response.status` rule in `validate`). |
| 4 | **Use `json.<path>`, not `json.parse(...)`** | In `extract` and `validate`, access parsed JSON fields directly via `json.user.id` or `json.items.0.sku`. `json.parse(response.body)` is not supported. |
| 5 | **Use `typed` in Rhai for numbers/booleans/arrays** | In `protocol: script` (Rhai), `context` stores stringified values for backward compatibility, whereas `typed` exposes lossless native JSON types (`int`, `float`, `bool`, `array`, `map`). Helpers `as_int`, `as_float`, `as_bool`, `as_str`, `as_json`, `parse_int`, `parse_float` are built in. |
| 6 | **Escape literal `${...}` under `strict_variables: true`** | With `strict_variables: true`, any unresolved `${foo}` fails fast before wire dispatch. Use `$${foo}` to emit a literal `${foo}`. Raw Rhai `script` blocks are exempt. |
| 7 | **Bound every `poll` step** | `poll` requires `interval` (`>= 100ms`), `within`, `max_attempts >= 1`, and non-empty `until`. |
| 8 | **Mock vs Script steps** | Under `mock_strategy: required`, network/protocol steps MUST have a `mock:` block; pure `protocol: script` steps and `delay` steps are exempt. `mock.behavior.latency` accepts a string (`"20ms"`) or `{ distribution, ... }`. |
| 9 | **Duration vs Timeout** | `config.duration` is steady-state load looping; `config.timeout` is the hard wall-clock ceiling. If both are set, `timeout` MUST be `>= ramp_up + duration`. |
| 10 | **Validate before running** | Always run `atlasuri validate --plan <file>` (or MCP `validate_dsl`) before `atlasuri run` / `run_test` to catch schema, regex, and graph errors in milliseconds. |
| 11 | **Validate profiles & TLS before running** | When scripts use `connection`, `auth_profile`, or `tls_profile`, pass `--profiles <file> --env <env>` (or configure server Sled profiles) and verify certs with `atlasuri profiles validate-tls`. |

---

## Master Recipe Index & Permutation Matrix

### [Chapter 1 — HTTP Fundamentals: Basic GET to Data Batches, Load & Offline Mocks](./docs/cookbook/01_http_fundamentals.md) *(16/16 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `1.1` | Minimal HTTP GET + Extraction + Compound Validation | `http`, `params`, `headers`, `extract`, `validate` (`&&`, `=~`, `exists`) | [`01_basic_http_get.yaml`](./cookbook/recipes/01_http/01_basic_http_get.yaml) | `Verified` |
| `1.2` | Multi-Step POST, Cookies, Redaction & Strict Escaping | `http`, cookie jar, `Authorization` redaction, `strict_variables: true`, `$${...}` | [`02_http_post_extract_strict_cookies.yaml`](./cookbook/recipes/01_http/02_http_post_extract_strict_cookies.yaml) | `Verified` |
| `1.3` | Expected Non-2xx HTTP Error Validation | `http`, `expected_status`, `fail_on_http_error: false`, 4xx `extract` + `validate` | [`03_http_expected_4xx_error.yaml`](./cookbook/recipes/01_http/03_http_expected_4xx_error.yaml) | `Verified` |
| `1.4` | Single-VU Sequential CSV Feed (`duration`) | `data_sources` (`csv`), `sampling: sequential`, `virtual_users: 1`, `duration`, `delay` | [`04_http_csv_single_vu_sequential.yaml`](./cookbook/recipes/01_http/04_http_csv_single_vu_sequential.yaml) | `Verified` |
| `1.5` | Parallel Batch CSV Without Replacement (`shuffle`) | `data_sources` (`csv`), `sampling: shuffle`, `virtual_users: 5` | [`05_http_csv_batch_shuffle.yaml`](./cookbook/recipes/01_http/05_http_csv_batch_shuffle.yaml) | `Verified` |
| `1.6` | Parallel Batch CSV With Replacement (`random`) | `data_sources` (`csv`), `sampling: random`, `virtual_users: 5` | [`05b_http_csv_batch_random.yaml`](./cookbook/recipes/01_http/05b_http_csv_batch_random.yaml) | `Verified` |
| `1.7` | Typed JSON Array Feed (`source: json`) | `data_sources` (`json`), native numeric fields, `sampling: sequential` | [`05c_http_json_feed_sequential.yaml`](./cookbook/recipes/01_http/05c_http_json_feed_sequential.yaml) | `Verified` |
| `1.8` | Single-VU CSV-Seeded Array Loop via Rhai Script | `data_sources` (`csv`), `data_source_rows`/`data_source_len`, Rhai `fn`, `loop: { over, from }`, `do` | [`06_http_script_array_loop_single_vu.yaml`](./cookbook/recipes/01_http/06_http_script_array_loop_single_vu.yaml) | `Verified` |
| `1.9` | Offline Step-Level Mocking & Stateful Polling | `mock_strategy: required`, `$faker.uuid()`, `$request.body.*`, `mock.responses`, `poll`/`until`, `mock.behavior.latency` | [`07_http_offline_mocking.yaml`](./cookbook/recipes/01_http/07_http_offline_mocking.yaml) | `Verified` |
| `1.10` | Full CRUD Verbs & Response Header Extraction | `GET`, `POST`, `PUT`, `PATCH`, `DELETE` (`HEAD`/`OPTIONS` also supported; unknown methods fail fast with `error_kind: "config"`), `header.*` extraction | [`08_http_full_crud_and_response_headers.yaml`](./cookbook/recipes/01_http/08_http_full_crud_and_response_headers.yaml) | `Verified` |
| `1.11` | Multi-Hop Redirects & Selective `retry_on` Recovery | `302` redirects, exponential `retry_on: [502,503,504]`, cancellable backoff, typed `ConnectorError` fast-fail `400` → `on_failure` | [`09_http_redirects_and_retry_on_503.yaml`](./cookbook/recipes/01_http/09_http_redirects_and_retry_on_503.yaml) | `Verified` |
| `1.12` | XML, HTML, `204 No Content` & Binary Payloads | Non-JSON `response.body`, HTTP `204`, `octet-stream` headers | [`10_http_xml_html_204_binary.yaml`](./cookbook/recipes/01_http/10_http_xml_html_204_binary.yaml) | `Verified` |
| `1.13` | Custom `Content-Type` Forms, XML & Text Bodies | `application/x-www-form-urlencoded`, `application/xml`, `text/plain` | [`11_http_custom_content_types_forms_xml.yaml`](./cookbook/recipes/01_http/11_http_custom_content_types_forms_xml.yaml) | `Verified` |
| `1.14` | Strict Variable Diagnostics & Pre-Dispatch Recovery | `strict_variables: true`, empty-string resolution, pre-dispatch fast-fail | [`12_http_strict_mode_diagnostics_and_recovery.yaml`](./cookbook/recipes/01_http/12_http_strict_mode_diagnostics_and_recovery.yaml) | `Verified` |
| `1.15` | Multi-VU Step Ramp-Up, Load & Cookie Isolation | `virtual_users: 6`, `ramp_up` (`step`), `duration`, cookie isolation, `business_rules` | [`13_http_multi_vu_load_ramp_up_and_isolation.yaml`](./cookbook/recipes/01_http/13_http_multi_vu_load_ramp_up_and_isolation.yaml) | `Verified` |
| `1.16` | Step-Level Timeout Cancellation & Fallback | Step `timeout: 150ms`, slow HTTP abort, `on_failure` fallback | [`14_http_step_timeout_and_recovery.yaml`](./cookbook/recipes/01_http/14_http_step_timeout_and_recovery.yaml) | `Verified` |

Recipe 1.16 sets the default with `config.step_timeout: 5s` and overrides it with step `timeout: 150ms`.
Use `timeout`, not `step_timeout`, on a step. Validation suggests the correct key for this mistake.

### [Chapter 2 — Embedded Rhai Scripting & Typed Context](./docs/cookbook/02_rhai_scripting.md) *(10/10 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `2.1` | Lossless Typed Context & Type Helpers | `protocol: script`, `typed`, `as_int`/`as_float`/`as_bool`/`as_str`/`as_json`, leading-zero preservation | [`01_typed_vs_context_and_helpers.yaml`](./cookbook/recipes/02_rhai/01_typed_vs_context_and_helpers.yaml) | `Verified` |
| `2.2` | Business Pricing, Tax Rounding & SLA Gate | Rhai `fn` helpers, `track_metric` + `dimensions`, `validation.business_rules` | [`02_business_pricing_and_tax_engine.yaml`](./cookbook/recipes/02_rhai/02_business_pricing_and_tax_engine.yaml) | `Verified` |
| `2.3` | Multi-Source CSV + JSON Join & Aggregate | `data_sources` (`csv` + `json`), `data_source_rows`, filtering, `body: "${report}"` | [`03_csv_filter_join_aggregate.yaml`](./cookbook/recipes/02_rhai/03_csv_filter_join_aggregate.yaml) | `Verified` |
| `2.4` | Canonical Request Signing & Verification | `$faker.uuid()`, FNV-1a Rhai checksum (`to_chars`/`to_int`), HTTP echo verify | [`04_dynamic_payload_and_checksum.yaml`](./cookbook/recipes/02_rhai/04_dynamic_payload_and_checksum.yaml) | `Verified` |
| `2.5` | Nested JSON Response Transform Pipeline | `mock_strategy: auto`, `response.body`, `as_json`, filter/bucket, downstream `POST` | [`05_json_response_transform_pipeline.yaml`](./cookbook/recipes/02_rhai/05_json_response_transform_pipeline.yaml) | `Verified` |
| `2.6` | Underwriting State-Machine Routing | Rhai `score_risk`, `throw` → `on_failure`, convergent `on_success` terminal step | [`06_state_machine_dynamic_routing.yaml`](./cookbook/recipes/02_rhai/06_state_machine_dynamic_routing.yaml) | `Verified` |
| `2.7` | Paginated Financial Ledger Invariant Auditor | `mock_strategy: required`, paginated merge, duplicate/monotonic/balance checks | [`07_ledger_invariant_auditor.yaml`](./cookbook/recipes/02_rhai/07_ledger_invariant_auditor.yaml) | `Verified` |
| `2.8` | Script Runtime Error Recovery & Rollback | `as_int` failure → `on_failure`, atomic `VuContext` rollback check | [`08_script_error_recovery_and_fallback.yaml`](./cookbook/recipes/02_rhai/08_script_error_recovery_and_fallback.yaml) | `Verified` |
| `2.9` | Multi-Region Loop Aggregator & Business SLA | `loop`, stateful `mock.responses`, dimensional `track_metric`, `business_rules` | [`09_multi_region_aggregator_and_sla.yaml`](./cookbook/recipes/02_rhai/09_multi_region_aggregator_and_sla.yaml) | `Verified` |
| `2.10` | Sandbox-Bounded Chunking & Backoff Helpers | `chunk_array`, `backoff_schedule`, `max_operations` sandbox safety | [`10_sandbox_bounded_algorithms.yaml`](./cookbook/recipes/02_rhai/10_sandbox_bounded_algorithms.yaml) | `Verified` |

### [Chapter 3 — Control Flow Graph Permutations](./docs/cookbook/03_control_flow_graph.md) *(11/11 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `3.1` | Diamond Failover Decision Tree | Multi-hop `on_success`/`on_failure`, skipped tertiary branch | [`01_branching_decision_tree.yaml`](./cookbook/recipes/03_control_flow/01_branching_decision_tree.yaml) | `Verified` |
| `3.2` | Fixed, Dynamic & Bounded Slice Loops | `loop.count`, `loop.count: "${var}"`, `over`/`from` + `count` | [`02_loops_count_dynamic_and_bounded_slice.yaml`](./cookbook/recipes/03_control_flow/02_loops_count_dynamic_and_bounded_slice.yaml) | `Verified` |
| `3.3` | Nested Loops Cartesian Matrix | Nested `loop.over`/`loop.from`, deterministic pair ordering | [`03_nested_loops_matrix_cartesian.yaml`](./cookbook/recipes/03_control_flow/03_nested_loops_matrix_cartesian.yaml) | `Verified` |
| `3.4` | 3-Branch Parallel Fan-Out & Merge | `parallel` concurrent fan-out, disjoint context merge | [`04_parallel_fanout_and_context_merge.yaml`](./cookbook/recipes/03_control_flow/04_parallel_fanout_and_context_merge.yaml) | `Verified` |
| `3.5` | Nested `parallel` × `loop` Permutations | `parallel` inside `loop`, `loop` inside `parallel` | [`05_nested_parallel_and_loop_permutations.yaml`](./cookbook/recipes/03_control_flow/05_nested_parallel_and_loop_permutations.yaml) | `Verified` |
| `3.6` | Fixed, Interpolated, Zero & Jittered `delay` | `delay` string, `${var}`, `0ms`, `0s`, `{ duration, jitter }`, `{ min, max, jitter }` | [`06_delay_fixed_interpolated_and_jittered.yaml`](./cookbook/recipes/03_control_flow/06_delay_fixed_interpolated_and_jittered.yaml) | `Verified` |
| `3.7` | Bounded `poll` / `until` with Backoff | Exponential `poll`, `max_interval`, `jitter`, transient `503` tolerance | [`07_poll_until_exponential_backoff_and_jitter.yaml`](./cookbook/recipes/03_control_flow/07_poll_until_exponential_backoff_and_jitter.yaml) | `Verified` |
| `3.8` | Poll Exhaustion & `on_failure` Recovery | `poll` (`max_attempts: 2`) failure routing to cancellation | [`08_poll_exhaustion_and_on_failure_recovery.yaml`](./cookbook/recipes/03_control_flow/08_poll_exhaustion_and_on_failure_recovery.yaml) | `Verified` |
| `3.9` | Async Fire-and-Forget & `wait_for` Barrier | `async: true` concurrent tasks + `wait_for` barrier | [`09_async_fire_and_forget_with_wait_for.yaml`](./cookbook/recipes/03_control_flow/09_async_fire_and_forget_with_wait_for.yaml) | `Verified` |
| `3.10` | Structured `within` & Loop Abort Recovery | `within: { duration, since }`, outer loop `on_failure` | [`10_within_temporal_and_loop_failure_recovery.yaml`](./cookbook/recipes/03_control_flow/10_within_temporal_and_loop_failure_recovery.yaml) | `Verified` |
| `3.11` | Loop `continue_on_failure` & `do` Recovery | `do` sibling `on_failure`, `loop.continue_on_failure: true`, outer summary fallback | [`11_loop_continue_on_failure_and_do_on_failure.yaml`](./cookbook/recipes/03_control_flow/11_loop_continue_on_failure_and_do_on_failure.yaml) | `Verified` |

### [Chapter 4 — Mocking, Contracts & Chaos Resilience](./docs/cookbook/04_mocking_and_chaos.md) *(10/10 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `4.1` | Hybrid `mock_strategy: auto` | Mocked gateway + live HTTP call, `$faker`, `$request.body.*` | [`01_mock_strategy_hybrid_auto.yaml`](./cookbook/recipes/04_mocking_chaos/01_mock_strategy_hybrid_auto.yaml) | `Verified` |
| `4.2` | Dynamic Request Echo & `$mock.call_count` | Nested `$request.body.*`, incrementing `$mock.call_count` | [`02_dynamic_request_echo_and_call_count.yaml`](./cookbook/recipes/04_mocking_chaos/02_dynamic_request_echo_and_call_count.yaml) | `Verified` |
| `4.3` | Stateful `on_exhausted` Sequence Modes | `repeat_last`, `cycle`, and `error` exhaustion recovery | [`03_stateful_sequences_repeat_cycle_error.yaml`](./cookbook/recipes/04_mocking_chaos/03_stateful_sequences_repeat_cycle_error.yaml) | `Verified` |
| `4.4` | Chaos `error_rate` & Retry Resilience | `1.0` circuit-breaker fallback + `0.2` probabilistic retry loop | [`04_chaos_error_rate_and_retry_resilience.yaml`](./cookbook/recipes/04_mocking_chaos/04_chaos_error_rate_and_retry_resilience.yaml) | `Verified` |
| `4.5` | Chaos `timeout_rate` Fault Injection | `timeout_rate: 1.0`, retry exhaustion → `timeout_fallback` | [`05_chaos_timeout_rate_and_recovery.yaml`](./cookbook/recipes/04_mocking_chaos/05_chaos_timeout_rate_and_recovery.yaml) | `Verified` |
| `4.6` | Statistical Latency Distributions | `fixed`, interpolated, `uniform` (`min`/`max`), `normal` (`mean`/`stddev`) | [`06_latency_distributions_fixed_uniform_normal.yaml`](./cookbook/recipes/04_mocking_chaos/06_latency_distributions_fixed_uniform_normal.yaml) | `Verified` |
| `4.7` | Multi-Protocol Offline CDC Simulation | HTTP + Postgres `rows` + Kafka `message`/`delay` + gRPC `body` | [`07_multi_protocol_offline_cdc_simulation.yaml`](./cookbook/recipes/04_mocking_chaos/07_multi_protocol_offline_cdc_simulation.yaml) | `Verified` |
| `4.8` | Contract Schemas & Runtime Enforcement | `request_schema`, `response_schema`, Rhai contract assertions | [`08_contract_schemas_and_runtime_enforcement.yaml`](./cookbook/recipes/04_mocking_chaos/08_contract_schemas_and_runtime_enforcement.yaml) | `Verified` |
| `4.9` | Multi-VU Chaos Load Error Budget & SLA | 5 VUs, `duration`, `0.2` chaos + `uniform` latency, `business_rules` | [`09_chaos_load_sla_error_budget.yaml`](./cookbook/recipes/04_mocking_chaos/09_chaos_load_sla_error_budget.yaml) | `Verified` |
| `4.10` | Pre-Implementation Distributed Saga | `402` payment failure → inventory release + Kafka `orders.cancelled` | [`10_pre_implementation_saga_compensation.yaml`](./cookbook/recipes/04_mocking_chaos/10_pre_implementation_saga_compensation.yaml) | `Verified` |

### [Chapter 5 — Data Sources & Referential Integrity](./docs/cookbook/05_data_sources.md) *(11/11 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `5.1` | RFC-4180 CSV Edge Cases & Secret Redaction | UTF-8 BOM, quoted commas, `""`, Unicode, `"00042"`, `api_key` masking | [`01_csv_rfc4180_quotes_unicode_redaction.yaml`](./cookbook/recipes/05_data_sources/01_csv_rfc4180_quotes_unicode_redaction.yaml) | `Verified` |
| `5.2` | Single-Object JSON + Streaming NDJSON | `single_config.json`, `events.ndjson`, nested paths & typed arrays | [`02_json_single_object_and_ndjson.yaml`](./cookbook/recipes/05_data_sources/02_json_single_object_and_ndjson.yaml) | `Verified` |
| `5.3` | Pure Dynamic Faker Shorthands & Templates | `uuid`, `username`, `email`, `name`, `iso8601`, `int()`, `decimal()`, `$random` | [`03_faker_generator_and_shorthands.yaml`](./cookbook/recipes/05_data_sources/03_faker_generator_and_shorthands.yaml) | `Verified` |
| `5.4` | Multi-Source Referential Integrity (`from_source`) | `csv` + `ndjson` → `faker` via `from_source(...)`, cross-field assertions | [`04_referential_integrity_from_source.yaml`](./cookbook/recipes/05_data_sources/04_referential_integrity_from_source.yaml) | `Verified` |
| `5.5` | Multi-Source Wrap-Around Under Duration Load | `sequential` CSV + `shuffle` JSON > EOF cycles, `mock_strategy: required`, SLA | [`05_multi_source_wraparound_duration.yaml`](./cookbook/recipes/05_data_sources/05_multi_source_wraparound_duration.yaml) | `Verified` |
| `5.6` | Full Dataset Access (`data_source_rows` & `$data_sources`) | Rhai `data_source_len`/`data_source_rows`, `loop.from: "${$data_sources.events}"` | [`06_data_source_full_dataset_rhai_and_direct.yaml`](./cookbook/recipes/05_data_sources/06_data_source_full_dataset_rhai_and_direct.yaml) | `Verified` |
| `5.7` | Chained `faker -> faker` & Whole-Row Binding | Two-hop `from_source(...)`, `${events}` whole JSON row embedding | [`07_full_row_object_and_chained_faker.yaml`](./cookbook/recipes/05_data_sources/07_full_row_object_and_chained_faker.yaml) | `Verified` |
| `5.8` | Postgres Data Source Seeding & `JSONB` Join | SQL seeding (`shuffle`), `JSONB` `from_source(pg_customers.metadata.region)`, redaction | [`08_postgres_database_data_source.yaml`](./cookbook/recipes/05_data_sources/08_postgres_database_data_source.yaml) | `Verified` |
| `5.9` | Memory-Mapped Sampling, `max_uses` & `dataset://` | `sample_size`, `max_uses`, `lease_batch_size`, `on_exhausted: stop_vu`, MCP discovery | [`09_mmap_sampling_max_uses_and_dataset_uri.yaml`](./cookbook/recipes/05_data_sources/09_mmap_sampling_max_uses_and_dataset_uri.yaml) | `Verified` |
| `5.10` | Headerless CSV Columns & Positional Keys | `has_header: false`, ordered `columns`, `name -> index` map, positional `col_0..` | [`10_headerless_csv_columns_and_positional_keys.yaml`](./cookbook/recipes/05_data_sources/10_headerless_csv_columns_and_positional_keys.yaml) | `Verified` |
| `5.11` | Multi-VU `iterations: until_eof` & `repeat: forever` | `iterations: until_eof`, `index -> name` columns, `repeat: forever` lookup + SLA | [`11_iterations_until_eof_and_repeat_once.yaml`](./cookbook/recipes/05_data_sources/11_iterations_until_eof_and_repeat_once.yaml) | `Verified` |

#### PostgreSQL data source

Recipe 5.8 uses `source: postgres` to load rows before a test starts.
You can also use `source: database` for the same behavior.
Set `connection` to a PostgreSQL URI or a named PostgreSQL connection profile.

```yaml
data_sources:
  - name: customers
    source: postgres
    connection: analytics_pg
    query: SELECT customer_id, email FROM customers
```

### [Chapter 6 — Multi-Protocol Orchestration](./docs/cookbook/06_multi_protocol_orchestration.md) *(9/9 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `6.1` | HTTP Intake → PostgreSQL CRUD Pipeline | `http`, `postgres` `INSERT RETURNING`/`SELECT`/`UPDATE`, `json.rows.0.*` | [`01_http_to_postgres_crud_pipeline.yaml`](./cookbook/recipes/06_multi_protocol/01_http_to_postgres_crud_pipeline.yaml) | `Verified` |
| `6.2` | HTTP → PostgreSQL → Kafka Event Pipeline | `http`, `postgres`, `kafka` produce (`cookbook.orders.events`), W3C traceparent | [`02_http_postgres_kafka_event_pipeline.yaml`](./cookbook/recipes/06_multi_protocol/02_http_postgres_kafka_event_pipeline.yaml) | `Verified` |
| `6.3` | gRPC Unary, Metadata Merging & `expected_status` | `config.grpc`, `.proto`, `authorization` redaction, `expected_status: [5]`, `response.ok`, `expect_response` | [`03_grpc_unary_metadata_and_expected_errors.yaml`](./cookbook/recipes/06_multi_protocol/03_grpc_unary_metadata_and_expected_errors.yaml) | `Verified` |
| `6.4` | gRPC Server-Streaming & `DescriptorPool` Cache | `grpc.server_streaming`, `loop`, `json.messages[0]`, `protox` cache reuse | [`04_grpc_server_streaming_and_descriptor_cache.yaml`](./cookbook/recipes/06_multi_protocol/04_grpc_server_streaming_and_descriptor_cache.yaml) | `Verified` |
| `6.5` | Pooled LDAP Search, Isolated Bind & Error `49` | `config.ldap`, `search`, `authenticate`, `expected_status: [49]`, password redaction | [`05_ldap_search_authenticate_and_error_codes.yaml`](./cookbook/recipes/06_multi_protocol/05_ldap_search_authenticate_and_error_codes.yaml) | `Verified` |
| `6.6` | Offline `ldap://noop` → HTTP Enrichment | `ldap://noop` (`ping`/`search`/`authenticate`), downstream `http` POST | [`06_ldap_noop_and_http_identity_enrichment.yaml`](./cookbook/recipes/06_multi_protocol/06_ldap_noop_and_http_identity_enrichment.yaml) | `Verified` |
| `6.7` | HTTP → Cassandra Eventual Consistency (`poll`/`within`) | `http`, `cassandra` CQL write/read, bounded `poll.until`, `within` SLA | [`07_http_to_cassandra_eventual_consistency.yaml`](./cookbook/recipes/06_multi_protocol/07_http_to_cassandra_eventual_consistency.yaml) | `Verified` |
| `6.8` | 6-Protocol Enterprise Orchestration Capstone | `ldap` → `http` → `postgres` → `parallel` (`kafka` + `cassandra`) → `grpc` → SLA | [`08_five_protocol_enterprise_orchestration.yaml`](./cookbook/recipes/06_multi_protocol/08_five_protocol_enterprise_orchestration.yaml) | `Verified` |
| `6.9` | Apache Arrow Flight & FlightSQL OLAP Basics | `arrow_flight`, `flight_sql`, `sql_info`, `noop`, `config.arrow_flight.max_bytes` | [`09_arrow_flight_olap.yaml`](./cookbook/recipes/06_multi_protocol/09_arrow_flight_olap.yaml) | `Verified` |
| `6.10` | Azure Cosmos DB NoSQL CRUD, Patch, Query & Batch | `cosmos`, `create_item`, `read_item`, `patch_item`, `query_items`, `transactional_batch`, `delete_item` | [`10_cosmos_nosql_crud_and_query.yaml`](./cookbook/recipes/06_multi_protocol/10_cosmos_nosql_crud_and_query.yaml) | `Verified` |
| `6.11` | Azure Cosmos DB NoSQL File Feed + Faker Writes | `cosmos`, `data_sources` (`json` + `faker`), `iterations: until_eof`, `upsert_item` | [`11_cosmos_nosql_file_feed_and_faker.yaml`](./cookbook/recipes/06_multi_protocol/11_cosmos_nosql_file_feed_and_faker.yaml) | `Verified` |
| `6.12` | Apache Solr Search, Facets, JSON Facet & `cursorMark` | `solr`, `select`, `fq`, `fl`, `sort`, `cursor_mark`, `facet_fields`, `json_facet`, `ping` | [`12_solr_search_and_facets.yaml`](./cookbook/recipes/06_multi_protocol/12_solr_search_and_facets.yaml) | `Verified` |
| `6.13` | Apache Solr File Feed, Faker, Atomic Updates & XML Delete | `solr`, `data_sources` (`json` + `faker`), `soft_commit`, `atomic_update`, XML `/update` | [`13_solr_writes_atomic_and_feed.yaml`](./cookbook/recipes/06_multi_protocol/13_solr_writes_atomic_and_feed.yaml) | `Verified` |
| `6.14` | LDAP Core CRUD (`add`, `modify`, `delete`) & Uniform Aliases | `ldap`, `create`, `modify`, `delete`, `rows`/`row_count`/`rows_affected`, `userPassword` redaction | [`14_ldap_crud_and_tls.yaml`](./cookbook/recipes/06_multi_protocol/14_ldap_crud_and_tls.yaml) | `Verified` |
| `6.15` | PostgreSQL Parameterized Writes & Atomic Transactions | `postgres`, `params` (`$1`), `transaction`, `statements`, `rows_affected`, `postgres://noop` | [`15_postgres_writes_and_transactions.yaml`](./cookbook/recipes/06_multi_protocol/15_postgres_writes_and_transactions.yaml) | `Verified` |
| `6.16` | Cassandra Parameterized Writes, LWT & Batch | `cassandra`, `params` (`?`), `IF NOT EXISTS` (`applied`), `batch`, `consistency`, `cassandra://noop` | [`16_cassandra_writes_lwt_and_batch.yaml`](./cookbook/recipes/06_multi_protocol/16_cassandra_writes_lwt_and_batch.yaml) | `Verified` |

#### gRPC request payload

Use `message` for a gRPC request payload. Recipe 6.3 sends this request.

```yaml
- name: call_dummy_unary
  protocol: grpc
  service: grpcbin.GRPCBin/DummyUnary
  message:
    f_string: order-check-42
    f_int32: 42
```

By default, gRPC responses serialize to canonical Protobuf JSON `camelCase` (such as `json.fString`).
Set `config.grpc.preserve_proto_field_names: true` when you want responses and error `json.details` to keep `.proto` `snake_case` field names (such as `json.f_string`).

If a gRPC step uses `body`, including `body: null`, validation fails with `Did you mean 'message'?`.
A mock response can still use `mock.response.body`.

For example, this step fails validation even though its body is null.

```yaml
- name: invalid_grpc_request
  protocol: grpc
  service: grpcbin.GRPCBin/DummyUnary
  body: null
```

Remove `body` to send an empty Protobuf request.
Use `message: {}` when you want to show the empty request explicitly.

#### Optional and required response payloads

Recipe 6.3 demonstrates both forms of `expect_response`.

```yaml
# An empty HTTP 204 response passes when expect_response is omitted.
- name: accept_empty_response
  protocol: http
  endpoint: https://example.test/no-content
  mock:
    response:
      status: 204
  validate:
    - response.ok

# The gRPC step fails if it receives no response payload.
- name: require_grpc_response
  protocol: grpc
  service: grpcbin.GRPCBin/DummyUnary
  expect_response: true
  message:
    f_string: order-check-42
  validate:
    - response.ok
```

The gRPC step uses the `config.grpc` settings in recipe 6.3.
When its required payload is absent, `response.ok` is false and the step fails.
A successful response with an empty JSON object counts as a payload.

This complete scenario demonstrates a missing required payload.
Save it as `missing-response.yaml` and run it with `atlasuri run --plan missing-response.yaml`.

```yaml
test: cookbook.response.required-payload
description: A successful HTTP response without a required payload fails the step.
config:
  mock_strategy: required
  trace_mode: full
scenario:
  - name: require_payload
    protocol: http
    endpoint: https://example.test/no-content
    expect_response: true
    mock:
      response:
        status: 204
    track_metric:
      name: reply_ok
      value: response.ok
```

The run fails with `Expected a response payload, but none was received`.
The response status is `204` and the `reply_ok` metric records `0.0`.

Use `on_failure` to route a missing response to a recovery step.
This example records the outcome in context for later steps.

```yaml
test: cookbook.response.required-payload-recovery
description: Record a missing required response and continue through recovery.
config:
  mock_strategy: required
  trace_mode: full
scenario:
  - name: require_payload
    protocol: http
    endpoint: https://example.test/no-content
    expect_response: true
    mock:
      response:
        status: 204
    track_metric:
      name: reply_ok
      value: response.ok
    on_failure: record_missing_response

  - name: record_missing_response
    protocol: script
    script: |
      context.response_outcome = "missing";
```

The `require_payload` step records the missing response error and `reply_ok` as `0.0`.
The `record_missing_response` step runs and sets `response_outcome` to `missing`.
The run completes because the recovery step succeeds.

#### Review the cluster topology

1. Open **Cluster** in the Admin UI.
2. Find the online scheduler leader at the top of the manager cards.
3. Review the other online managers and workers before the stale and offline nodes.
4. Compare offline nodes by their last heartbeat. The most recent heartbeat appears first.
5. Select a worker to inspect its capacity and heartbeat.
6. Select **Refresh Topology** to update the ordering.

Worker availability, such as busy or saturated, describes capacity.
The ordering uses node liveness and heartbeat time.
The same ordering applies to associated and unassigned workers.

### [Chapter 7 — Load Pacing, Custom Metrics & Business SLA Gates](./docs/cookbook/07_load_metrics_and_sla.md) *(13/13 Verified)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `7.1` | Linear Ramp-Up Shorthand & Duration Pacing | `ramp_up: 300ms`, `duration`, jittered `delay`, `failures_only`, `p95_latency_ms` | [`01_linear_ramp_up_and_duration_pacing.yaml`](./cookbook/recipes/07_load_metrics_sla/01_linear_ramp_up_and_duration_pacing.yaml) | `Verified` |
| `7.2` | Discrete Step Wave Ramp-Up Load | `strategy: step` (`steps: 3`), uniform latency, `throughput_steps_per_sec` | [`02_step_wave_ramp_up_load.yaml`](./cookbook/recipes/07_load_metrics_sla/02_step_wave_ramp_up_load.yaml) | `Verified` |
| `7.3` | Normal Distribution Bell-Curve Ramp-Up | `strategy: normal_distribution`, `trace_mode: off`, `p99_latency_ms` | [`03_normal_distribution_bell_curve_ramp_up.yaml`](./cookbook/recipes/07_load_metrics_sla/03_normal_distribution_bell_curve_ramp_up.yaml) | `Verified` |
| `7.4` | Numeric vs Boolean Custom Metrics & Suffixes | `order_revenue` (`_sum`/`_avg`/`_min`/`_max`) vs `high_value_order` (`_rate`) | [`04_numeric_and_boolean_custom_metrics.yaml`](./cookbook/recipes/07_load_metrics_sla/04_numeric_and_boolean_custom_metrics.yaml) | `Verified` |
| `7.5` | Multi-Dimensional `by_dimension` Breakdown | `track_metric.dimensions` (`region`, `tier`, `sku`), CSV + JSON feeds | [`05_dimensional_metrics_multi_tag_breakdown.yaml`](./cookbook/recipes/07_load_metrics_sla/05_dimensional_metrics_multi_tag_breakdown.yaml) | `Verified` |
| `7.6` | Computed Formulas & Boolean Business Rules | `operator`+`threshold`, `${$metrics.*}` arithmetic, pure boolean rules | [`06_computed_formula_and_boolean_sla_gates.yaml`](./cookbook/recipes/07_load_metrics_sla/06_computed_formula_and_boolean_sla_gates.yaml) | `Verified` |
| `7.7` | Recovered Failures vs `unrecovered_failures` | `mock.responses` `[503, 200]` + `retry`, `failures_only` trace retention contrast | [`07_recovered_failure_vs_unrecovered_sla_budget.yaml`](./cookbook/recipes/07_load_metrics_sla/07_recovered_failure_vs_unrecovered_sla_budget.yaml) | `Verified` |
| `7.8` | Production Load Profile & Multi-SLA Gate | 6 VUs `step`, `shuffle` JSON + `csv`, chaos retries, 6 concurrent SLA gates | [`08_production_load_profile_with_multi_sla_gate.yaml`](./cookbook/recipes/07_load_metrics_sla/08_production_load_profile_with_multi_sla_gate.yaml) | `Verified` |
| `7.9` | Fixed `iterations` & System `circuit_breaker` | `config.iterations: 3`, `circuit_breaker`, expected `404` tolerance, SLA | [`09_fixed_iterations_and_system_circuit_breaker.yaml`](./cookbook/recipes/07_load_metrics_sla/09_fixed_iterations_and_system_circuit_breaker.yaml) | `Verified` |
| `7.10` | Run Metadata & Think Time | VU and run metadata, typed JSON, per-step pacing override | [`10_run_metadata_and_think_time.yaml`](./cookbook/recipes/07_load_metrics_sla/10_run_metadata_and_think_time.yaml) | `Verified` |
| `7.11` | Closed-Loop Adaptive Load & Breakpoint Finder | `config.adaptive`, AIMD + binary narrowing, `slo` ceilings, `timeline` telemetry | [`11_adaptive_load_breakpoint_finder.yaml`](./cookbook/recipes/07_load_metrics_sla/11_adaptive_load_breakpoint_finder.yaml) | `Verified` |
| `7.12` | Resilient Distributed Failover & Rebalancing | `config.resilience`, `shard_epoch` fencing, `safe_replay` / `fail_fast`, elastic worker join | [`12_resilient_distributed_failover_and_rebalance.yaml`](./cookbook/recipes/07_load_metrics_sla/12_resilient_distributed_failover_and_rebalance.yaml) | `Verified` |
| `7.13` | Elastic Autoscaled Pool & Priority Lanes | `worker_pool`, `priority`, KEDA `ScaledObject`, signed Scale Webhook, `atlasuri provisioner` | [`13_elastic_autoscaled_pool_and_priority.yaml`](./cookbook/recipes/07_load_metrics_sla/13_elastic_autoscaled_pool_and_priority.yaml) | `Verified` |

### [Chapter 8 — Modularity & Composition](./docs/cookbook/08_modularity_and_composition.md) *(5/5 Verified + 1 Module Fixture)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `8.1` | YAML Anchors & Merge Keys (`x-defaults`) | `&std_headers`, `&resilient_retry`, `<<: *anchor` + per-step overrides | [`01_yaml_anchors_and_merge_keys.yaml`](./cookbook/recipes/08_modularity_composition/01_yaml_anchors_and_merge_keys.yaml) | `Verified` |
| `8.2` | Reusable Step Templates (`x-step-templates`) | Full `&http_post_template` stamped across 3 invoice lifecycle stages | [`02_reusable_step_templates_and_overrides.yaml`](./cookbook/recipes/08_modularity_composition/02_reusable_step_templates_and_overrides.yaml) | `Verified` |
| `8.3` | Shared JSON Config & Governance Metadata | `metadata`, `x-governance`, centralized `single_config.json` `data_sources` | [`03_shared_config_data_source_and_metadata.yaml`](./cookbook/recipes/08_modularity_composition/03_shared_config_data_source_and_metadata.yaml) | `Verified` |
| `8.4` | Composable `config.grpc` & `config.ldap` Defaults | Inherited endpoints/proto/credentials + `x-profiles` metadata anchor | [`04_composable_protocol_defaults_and_profiles.yaml`](./cookbook/recipes/08_modularity_composition/04_composable_protocol_defaults_and_profiles.yaml) | `Verified` |
| `8.5` | Rhai Helper Library & Data-Driven Subflows | Rhai helper `fn`, `data_source_rows`, `loop` over anchored step template | [`05_rhai_helper_library_and_data_driven_subflows.yaml`](./cookbook/recipes/08_modularity_composition/05_rhai_helper_library_and_data_driven_subflows.yaml) | `Verified` |
| `8.M` | Standalone `ModuleDefinition` Schema Contract | `module`, `inputs`, `outputs`, `scenario` (`use_module` runtime planned) | [`auth_flow.yaml`](./cookbook/modules/auth_flow.yaml) | `Schema-Verified` |

### [Chapter 9 — Negative & Guardrail Recipes (What Fails & Why)](./docs/cookbook/09_negative_and_guardrails.md) *(6/6 Guardrails + 5/5 Negative Fixtures Verified)*

Validation reports missing profiles, unknown keys, and warnings for unimplemented DSL fields.
See Chapter 9 for startup environment checks and validation examples.

| ID | Recipe / Fixture | Failure Mode & Guardrail Verified | YAML Fixture | Status |
|----|------------------|-----------------------------------|--------------|--------|
| `9.1` | Strict Unresolved Variable Pre-Dispatch Abort | `strict_variables: true` skips wire dispatch & retries → `on_failure` | [`01_strict_unresolved_var_pre_dispatch_abort.yaml`](./cookbook/recipes/09_negative_guardrails/01_strict_unresolved_var_pre_dispatch_abort.yaml) | `Verified` |
| `9.2` | Step Timeout vs Run Timeout Recovery | Step `timeout: 150ms` cancels `/delay/2` cleanly → `on_failure` recovers | [`02_step_timeout_vs_run_timeout_recovery.yaml`](./cookbook/recipes/09_negative_guardrails/02_step_timeout_vs_run_timeout_recovery.yaml) | `Verified` |
| `9.3` | Rhai Sandbox `100,000` Ops Cap Recovery | Runaway loop halted by sandbox, atomic rollback → `on_failure` | [`03_rhai_sandbox_ops_cap_recovery.yaml`](./cookbook/recipes/09_negative_guardrails/03_rhai_sandbox_ops_cap_recovery.yaml) | `Verified` |
| `9.4` | Default Non-2xx Failure vs `expected_status` | `422` fails under default `fail_on_http_error` → passes with `[422]` | [`04_non_2xx_default_failure_vs_expected_status.yaml`](./cookbook/recipes/09_negative_guardrails/04_non_2xx_default_failure_vs_expected_status.yaml) | `Verified` |
| `9.5` | Mock Sequence Exhaustion Guardrail | `on_exhausted: error` aborts 3rd loop call cleanly → outer `on_failure` | [`05_mock_exhausted_error_guardrail.yaml`](./cookbook/recipes/09_negative_guardrails/05_mock_exhausted_error_guardrail.yaml) | `Verified` |
| `9.6` | Non-Retryable `ConnectorError` Fast-Fail (`config` & `business`) | Unknown HTTP verb (`error_kind: "config"`) & Rhai runtime error (`error_kind: "business"`) abort on attempt 1 without retry sleep → `on_failure` | [`06_non_retryable_config_and_script_fast_fail.yaml`](./cookbook/recipes/09_negative_guardrails/06_non_retryable_config_and_script_fast_fail.yaml) | `Verified` |
| `9.A1` | Schema Unknown Key & Merged Anchor Typo | `protocl` / `endpont` Levenshtein suggestions | [`01_unknown_key_typo_suggestion.yaml`](./cookbook/negative_fixtures/01_unknown_key_typo_suggestion.yaml) | `Verified-Reject` |
| `9.A2` | Timeout Ceiling Lower Than `ramp_up + duration` | Pre-run bounds error | [`02_timeout_less_than_ramp_plus_duration.yaml`](./cookbook/negative_fixtures/02_timeout_less_than_ramp_plus_duration.yaml) | `Verified-Reject` |
| `9.A3` | Poll Interval Below `100ms` Floor | Pre-run `poll.interval` guard | [`03_poll_interval_below_100ms_floor.yaml`](./cookbook/negative_fixtures/03_poll_interval_below_100ms_floor.yaml) | `Verified-Reject` |
| `9.A4` | Invalid Regex Syntax in `validate` | Compile-time regex check | [`04_invalid_validate_regex.yaml`](./cookbook/negative_fixtures/04_invalid_validate_regex.yaml) | `Verified-Reject` |
| `9.A5` | Dangling `on_failure` Graph Target | Missing target step error | [`05_dangling_on_failure_target.yaml`](./cookbook/negative_fixtures/05_dangling_on_failure_target.yaml) | `Verified-Reject` |

### [Chapter 10 — Environment-Namespaced Auth, TLS & Connection Profiles](./docs/cookbook/10_profiles_auth_and_tls.md) *(8/8 Verified + 1 Reference)*

| ID | Recipe | Features Combined | YAML Fixture | Status |
|----|--------|-------------------|--------------|--------|
| `10.1` | Environment Profile + OAuth2 Single-Flight + Relative Path | `config.env`, `config.connection`, `step.path`, `oauth2_client_credentials`, `PoolManager` | [`01_env_profile_http_oauth_and_path.yaml`](./cookbook/recipes/10_profiles/01_env_profile_http_oauth_and_path.yaml) | `Verified` |
| `10.2` | Step `auth_profile` Override & Secret Redaction | `config.connection` + `step.auth_profile` override (`api_key`), `[REDACTED]` telemetry | [`02_profile_override_and_mtls.yaml`](./cookbook/recipes/10_profiles/02_profile_override_and_mtls.yaml) | `Verified` |
| `10.3` | Multi-Environment Switching (`dev` / `stage`) + `default` Fallback | Environment-agnostic YAML, `client_secret_basic` vs `client_secret_post`, `(env -> default)` fallback | [`03_multi_env_dev_stage_switching.yaml`](./cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml) | `Verified` |
| `10.4` | Custom `token_endpoint` Issuer + Single-Flight `401` Refresh | `type: token_endpoint` (`token_json_path`), HTTP `401` auto-invalidation & retry | [`04_custom_token_endpoint_and_401_refresh.yaml`](./cookbook/recipes/10_profiles/04_custom_token_endpoint_and_401_refresh.yaml) | `Verified` |
| `10.5` | HTTP Semaphore Pool Cap & Per-VU Cookie Isolation | `pool.max_connections: 2`, `cookie_mode: per_vu`, 6-VU session isolation | [`05_http_pool_cap_and_cookie_isolation.yaml`](./cookbook/recipes/10_profiles/05_http_pool_cap_and_cookie_isolation.yaml) | `Verified` |
| `10.6` | PostgreSQL Connection Profile (`credentials` + Capped `PgPool`) | `protocol: postgres`, `connection: analytics_pg`, deterministic offline mock fallback | [`06_profile_driven_postgres_and_data_source.yaml`](./cookbook/recipes/10_profiles/06_profile_driven_postgres_and_data_source.yaml) | `Verified` |
| `10.7` | Centralized Secret Redaction (URLs, Forms, XML & Validations) | Automatic `[REDACTED]` masking of query `api_key`, `Bearer` headers, form `client_secret`, and XML `<password>` tags | [`07_secret_redaction_urls_forms_and_validations.yaml`](./cookbook/recipes/10_profiles/07_secret_redaction_urls_forms_and_validations.yaml) | `Verified` |
| `10.8` | Live connection probes | OAuth, API key, HEAD, profile fallback | [`08_probe_connections.yaml`](./cookbook/recipes/10_profiles/08_probe_connections.yaml) | `Verified` |
| `10.P` | Enterprise Multi-Environment `profiles.yaml` Reference | `environments.{default,dev,stage}`, all 6 auth types, `tls_profiles`, all 6 protocols | [`profiles.sample.yml`](./cookbook/data/profiles.sample.yml) | `Reference` |

#### Remove an environment

1. Open **Profiles & Connections** in the Admin UI.
2. Select the environment.
3. Remove its connections, auth profiles, TLS profiles, and variables.
4. Select **Delete Environment**.
5. Confirm deletion.

Atlasuri selects `default` after deletion. The `default` environment is protected.
`DELETE /api/v1/environments/{env}` returns HTTP 409 while the environment holds any profiles or variables.
An empty environment has no stored profile rows. The API returns HTTP 204 for an empty namespace.

#### Restore Admin UI selections

The browser remembers the last environment and profile tab.
It restores filters in Test Runs and Test Cases, and the selected items and options in Compare.
A missing environment resets the selection to `default`. A Compare link supplies its own selections.

#### Supply test case inputs

1. Save an active test case with an HTTP step and a templated endpoint such as `https://api.example.test/items/{{item}}`.
2. Add default values under `config.variables` if the test case needs them.
3. Select **Run** in Test Cases.
4. Enter the template values and edit the HTTP path, query parameters, or headers.
5. Select **Run test case**.

The prompt remembers non-sensitive variables, query values, relative paths without queries, and common non-sensitive headers.
Authorization and unrecognized header values stay out of browser storage. A blank secret input keeps the configured value.
The overrides apply to the selected version for this run. The saved test case stays intact.

#### Replay with a replacement request body

1. Open a run in **Test Runs**.
2. Select **Replay with Overrides**.
3. Review the listed variable names and edit the values you want to change.
4. Under **Request body override**, select the HTTP step.
5. Choose **JSON** or **Raw text**.
6. Enter the body and submit the replay.

The body override applies to one named HTTP step in a single replay.
Use the existing variable overrides when replaying a batch.

#### Adjust display settings

1. Open **Settings** at the bottom of the Admin UI sidebar.
2. Open **General**.
3. Choose Light, Dark, or System.
4. Choose a text size and a separate size for code and payloads.
5. Choose a font, number alignment, and table density.

Changes preview on the current page and persist in this browser.
**Reset to Defaults** restores the dark theme and normal text sizes.

#### Check live connections before a run

Recipe 10.8 checks two HTTP services. The `dev` environment supplies `orders_api`.
The `default` environment supplies `shared_audit`.

CAUTION — The probe requests a token and sends authenticated HEAD requests to both services.

1. Configure the endpoints and credentials in a local copy of [the sample profiles](./cookbook/data/profiles.sample.yml).
2. Set `DEV_OAUTH_SECRET` and `ATLASURI_ADMIN_API_KEY` in the process environment.
3. Set the certificate paths to match your services.
4. Run the following command from the repository root.

```sh
atlasuri validate --plan cookbook/recipes/10_profiles/08_probe_connections.yaml \
  --profiles profiles.yaml --probe --probe-timeout 3s
```

5. Check that `orders` and `audit_admin` each report `ok: true`.
6. Check the credentials for HTTP 401 or 403.
7. Check HEAD support for HTTP 405.

MCP `validate_dsl` accepts the same plan in `yaml_content` with `probe: true` and `probe_timeout: "3s"`.
[The DSL specification](./DSL_SPECIFICATION.md#310-live-connection-probes) lists all six connector checks.
Omit both options for static validation.

#### Live Cosmos DB TLS validation

Both accounts are in Azure resource group `cptest`. Use the check that matches the account API.

| Account | Check | Observed result |
|---|---|---|
| `evento` (Cassandra API) | Run `atlasuri validate --probe` with a Cassandra connection, credentials, and TLS profile. | Certificate verification and authentication passed. The Cassandra session opened in 1,669 ms. |
| `evento1` (NoSQL API) | Run the #64 HTTP probe against `https://evento1.documents.azure.com:443/` without credentials. | HTTPS certificate verification passed. HEAD returned 401, so Atlasuri reported a failed probe. |
| `evento1` (NoSQL API) | Run the authenticated #64 probe with `protocol: cosmosdb.nosql`. | The certificate-verified database list request returned HTTP 200. An invalid key returned HTTP 401. |

The Cassandra probe opens a native session on port 10350.
The NoSQL probe sends an account-key signed `GET /dbs` over HTTPS on port 443.
An empty database list passes. Atlasuri reports the HTTP status without returning database names.

1. Save this validation plan as `cosmos-nosql.yaml`.

```yaml
test: azure.cosmos.nosql
config: {mock_strategy: disabled}
scenario:
  - name: cosmos_account
    protocol: cosmosdb.nosql
    endpoint: https://evento1.documents.azure.com/
    auth_profile: cosmos_account_key
```

2. Save this profile as `cosmos-profiles.yaml`.

```yaml
environments:
  default:
    auth_profiles:
      cosmos_account_key:
        type: bearer
        token: env://ATLASURI_COSMOS_ACCOUNT_KEY
```

3. Set `ATLASURI_COSMOS_ACCOUNT_KEY` from your secret store.
4. Run `atlasuri validate --probe --plan cosmos-nosql.yaml --profiles cosmos-profiles.yaml`.
5. Check for `valid: true` and HTTP 200.

The bearer profile supplies the key for request signing. Atlasuri sends the signature in the authorization header.
For full CRUD, query, patch, transactional batch, and `source: cosmos` data sources, use `protocol: cosmos` (aliases `cosmos_nosql`, `cosmosdb.nosql`). See Recipes 6.10 and 6.11.

For Apache Solr / SolrCloud `/select`, facets, `cursorMark`, JSON/XML `/update`, atomic field updates, multi-node failover, and `source: solr` data sources, use `protocol: solr` (aliases `solrcloud`, `apache_solr`). See Recipes 6.12 and 6.13.
See [Cosmos DB request signing](https://learn.microsoft.com/en-us/rest/api/cosmos-db/access-control-on-cosmosdb-resources) and [List Databases](https://learn.microsoft.com/en-us/rest/api/cosmos-db/list-databases).

#### Mutual TLS and credential isolation

1. Copy [the sample profiles](./cookbook/data/profiles.sample.yml) to a local profiles file.
2. Set the CA, client certificate, and private key paths in `internal_mtls`.
3. Set the endpoints for `orders_grpc` and `corp_ldap`.
4. Use `tls_profile: internal_mtls` on both connections.
5. Set the LDAP service account credentials in `db_directory_creds`.

The gRPC example opens two channels with a three-second connection timeout.
LDAP uses the certificate for service lookups and isolated user binds.
For STARTTLS, use `ldap://` with a separate TLS profile containing `starttls: true`.

PostgreSQL steps can use one connection with different `auth_profile` values.
Each user gets a separate pool. Each pool enforces its own `max_connections` limit.
The [wire tests](./tests/connector_pool_test.rs) check the SQL user and a concurrent gRPC token refresh.

#### HTTPS connection profile

A connection profile accepts `protocol: https` as an alias for `http`.
Atlasuri stores the canonical name `http`.
The `base_url` scheme determines whether the client uses HTTPS.

```yaml
environments:
  dev:
    connections:
      orders_api:
        protocol: https
        base_url: https://api.dev.local
```

### [Chapter 11 — Namespaced Scoped Global Variables (`ProfileKind::Variables`)](./docs/cookbook/11_global_variables.md) *(5/5 Recipes + 4/4 Negative Guardrails + 1 Reference)*

| ID | Recipe / Fixture | Features Combined | YAML Fixture | Status |
|----|------------------|-------------------|--------------|--------|
| `11.1` | 2D Scope Hierarchy (`payments.checkout`) & `default` Fallback | Dotted `scope` specificity (`payments.checkout` → `payments` → `*`), `env` fallback | [`01_2d_scope_and_env_fallback.yaml`](./cookbook/recipes/11_global_variables/01_2d_scope_and_env_fallback.yaml) | `Verified` |
| `11.2` | Typed `config` & `data_sources` AST Parameterization | Native `Integer` `virtual_users`, `Bool` `strict_variables`, CSV `path` interpolation | [`02_typed_config_and_data_source_parameterization.yaml`](./cookbook/recipes/11_global_variables/02_typed_config_and_data_source_parameterization.yaml) | `Verified` |
| `11.3` | Cross-Profile `connection` & `auth_profile` Interpolation | `connections.base_url`, `headers`, `auth_profiles.header` using `{{region}}` & `{{api_host}}` | [`03_cross_profile_connection_and_auth_interpolation.yaml`](./cookbook/recipes/11_global_variables/03_cross_profile_connection_and_auth_interpolation.yaml) | `Verified` |
| `11.4` | Precedence, `config.variables` Shadowing & `{{global.var}}` | Local override vs unshadowed `{{global.var}}`, runtime `extract` shadowing | [`04_precedence_shadowing_and_explicit_global.yaml`](./cookbook/recipes/11_global_variables/04_precedence_shadowing_and_explicit_global.yaml) | `Verified` |
| `11.5` | Secret Variables, Scrubbing & Audit Snapshot | `secret: true` redaction in traces/context, non-secret `resolved_global_variables` | [`05_secret_variables_redaction_and_audit_snapshot.yaml`](./cookbook/recipes/11_global_variables/05_secret_variables_redaction_and_audit_snapshot.yaml) | `Verified` |
| `11.P` | Multi-Environment & Scoped Globals `profiles.yaml` Reference | `environments.{default,dev,prod}`, scalar/typed/multi-scope `variables:`, cross-profile links | [`global_variables.profiles.yml`](./cookbook/data/global_variables.profiles.yml) | `Reference` |
| `11.A1` | `config.env` Self-Reference Guardrail | Rejects `config.env: "{{target_env}}"` immediately | [`06_global_var_env_self_reference.yaml`](./cookbook/negative_fixtures/06_global_var_env_self_reference.yaml) | `Verified-Reject` |
| `11.A2` | Circular Variable Reference Guardrail | Rejects `a -> b -> a` cycle with exact cycle path | [`07_global_var_cycle_profiles.yaml`](./cookbook/negative_fixtures/07_global_var_cycle_profiles.yaml) | `Verified-Reject` |
| `11.A3` | Typed `config` Field Type-Mismatch Guardrail | Rejects string variable supplied to `config.virtual_users` | [`08_global_var_type_mismatch.yaml`](./cookbook/negative_fixtures/08_global_var_type_mismatch.yaml) | `Verified-Reject` |
| `11.A4` | Strict Unresolved Global Variable Guardrail | `strict_variables: true` rejects missing `{{nonexistent_global}}` pre-dispatch | [`09_global_var_strict_missing.yaml`](./cookbook/negative_fixtures/09_global_var_strict_missing.yaml) | `Verified-Reject` |

---

### [Chapter 12 — Verify that an API call publishes a Kafka event](./docs/cookbook/12_kafka_observe.md)

[01_order_created.yaml](./cookbook/recipes/12_kafka_observe/01_order_created.yaml) checks one event after an HTTP POST.
Run it as a functional test. Load tests skip observe steps and return a warning for each skipped step.
The recipe uses a mock by default. The chapter also gives live test instructions.

## How to Validate & Execute Recipes

### Local CLI
```bash
# 1. Validate syntax, schema keys, and compiler invariants
atlasuri validate --plan cookbook/recipes/01_http/01_basic_http_get.yaml

# 2. Run locally with machine-readable JSON output
atlasuri run --plan cookbook/recipes/01_http/01_basic_http_get.yaml --format json

# 3. Enforce strict unresolved-variable checks from CLI
atlasuri run --plan cookbook/recipes/01_http/01_basic_http_get.yaml --strict-vars --format json

# 4. Validate TLS certs/keys and run environment-namespaced profile plans
atlasuri profiles validate-tls --ca-cert certs/ca.crt --client-cert certs/client.crt --client-key certs/client.key
atlasuri validate --profiles cookbook/data/profiles.sample.yml --env dev --plan cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml
atlasuri run --profiles cookbook/data/profiles.sample.yml --env stage --plan cookbook/recipes/10_profiles/03_multi_env_dev_stage_switching.yaml
```

### Connect an MCP client

1. Start Atlasuri with `atlasuri server --host 127.0.0.1 --port 8080 --mcp-port 8090`.
2. Set the client URL to `http://127.0.0.1:8090/mcp` for Streamable HTTP.
3. For stdio, set the client command to the absolute path of `atlasuri`.
4. Set its arguments to `mcp`, `--transport`, `stdio`, `--server`, and `http://127.0.0.1:8080`.
5. Omit `--server` to use embedded storage instead of the running Admin server.
6. Use `/sse` only for clients that require the older HTTP/SSE transport.

### AI Agent MCP Workflow
1. Optionally inspect or configure target profiles via `list_profiles`, `create_profile`, and `validate_tls_profile`.
2. Call `validate_dsl` with the generated YAML (and optional `env`).
3. If `unknown_keys`, profile, or compiler errors are returned, fix them using the structured diagnostics.
4. Call `run_test` (with `strict_variables: true` recommended and optional `env` override).
5. Call `get_run_results` and inspect `status`, `context_before`, `context_after`, `custom_metrics`, and `business_rules`.

### Cassandra and Cosmos DB TLS

Create a Cassandra connection and TLS profile in your profiles file.

```yaml
environments:
  default:
    tls_profiles:
      cassandra_tls:
        domain_name: example.cassandra.cosmos.azure.com
    auth_profiles:
      cassandra_auth:
        type: credentials
        username: env://CASSANDRA_USER
        password: env://CASSANDRA_PASSWORD
    connections:
      cosmos:
        protocol: cassandra
        nodes: ["example.cassandra.cosmos.azure.com:10350"]
        auth_profile: cassandra_auth
        tls_profile: cassandra_tls
```

Use `connection: cosmos` on a Cassandra step.
The system trust store verifies the server certificate.
Set `ca_cert_path` when the server uses a private CA.


### LDAP private CA and Event Hubs workload identity

See [the multi-protocol chapter](./docs/cookbook/06_multi_protocol_orchestration.md#ldap-with-a-private-ca) for LDAP CA setup.
See [workload identity](./docs/cookbook/06_multi_protocol_orchestration.md#event-hubs-workload-identity) for Event Hubs setup.
