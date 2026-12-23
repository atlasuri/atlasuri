# `atlasuri` Engineering & Testing Guidelines

This document captures the architectural postmortem from `v0.2.1`–`v0.2.2` and defines the mandatory testing matrix for all future work on `atlasuri`.

---

## 1. Deep-Study Postmortem: Why the Script → Loop → HTTP Chain Failed in the Field

During real-world validation, a customer scenario (`seed_accounts` in Rhai → `loop` `over`/`from` → real `https` GET with header substitution → `extract` `response.status` & `response.body` → Rhai assertion) exposed **five interlocking blind spots** in how we had tested `atlasuri`:

### 1.1 Parser Tests Masqueraded as Runtime Coverage
- `60` of `71` library unit tests (`src/dsl/tests.rs`) only called `TestPlan::from_yaml_str(yaml)` to verify AST deserialization. They never compiled an `ExecutionPlan` or executed a single step through `RunManager` / `VuWorker`.
- Standalone `.yaml` fixtures in `tests/` (`tests/loop_semantics.yaml`, `tests/real_http_execution.yaml`, `tests/rhai_scripting.yaml`, etc.) were orphaned files that `cargo test` never executed.
- Even `tests/loop_semantics.yaml` only exercised numeric `loop.count`, never `loop.over` / `loop.from` collection iteration.

### 1.2 Cross-Subsystem Boundary Blindness
Individual modules worked in isolation while **every handoff between modules broke**:
1. **Rhai (`ScriptExecutor`) → `VuContext`**: `context.accounts = [...]` stored `Dynamic::to_string()` (`["a", "b"]` or Rhai display format without guaranteed valid JSON quoting for nested maps), breaking `serde_json::from_str` in loops. Fixed via JSON serialization (`rhai_dynamic_to_json`).
2. **DSL Variable Syntax → `VuContext::resolve_expression`**: Real-world scripts wrote `${$context.accounts}`, `${$current_account}`, and `${$item.id}` while interpolation expected bare `${accounts}` / `${current_account}` and had no nested JSON field traversal.
3. **`VuContext` → `VuWorker` Collection Loop**: When `loop.from` failed to parse as a JSON array, `VuWorker` silently skipped the loop and returned `StepStatus::Success`, hiding broken variable substitution behind a green run.
4. **`HttpExecutor` → `ProtocolResponse::extract` → Rhai**: `extract` lacked whole-body shortcuts (`response.body`, `json`, `body`), and `VuContext` injects all values into Rhai as `String` — meaning `response.status == 200` in DSL validator rules differs from `context.responseStatus != "200"` in Rhai scripts.
5. **`reqwest` → macOS Platform / Sandbox**: `reqwest::Client::builder()` (and `Client::new()`) eagerly invoked macOS `SCDynamicStoreCreate` unless `.no_proxy()` was configured, triggering a `system-configuration` `NULL`-object panic inside restricted macOS processes/sandboxes even before any TCP socket opened.

### 1.3 Silent Degradation Masked Real Errors
- Invalid `loop.from` expressions returned `StepStatus::Success`.
- `serde_yaml` silently drops unknown or misspelled keys (e.g., `virtual_user` instead of `virtual_users`, `duration_ms` instead of `duration`), falling back to silent defaults (`virtual_users: 1`).
- Unresolved `${...}` placeholders pass through as literal strings on the wire unless explicitly asserted or checked.
- HTTP responses with `status_code >= 400` currently short-circuit before `extract` and `validate`, preventing scenarios that expect or inspect 4xx/5xx error payloads.

### 1.4 Stringly-Typed `VuContext` (`HashMap<String, String>`)
- Flattening scalars, booleans, numbers, arrays, and JSON objects into strings forces each consumer (`VuWorker` loops, `ScriptExecutor` Rhai scopes, `evaluate_boolean_rule`) to re-parse or coerce strings differently.
- Any comparison or iteration boundary must explicitly test type preservation vs stringification (e.g., `"00123"` leading zeros must remain strings, while arrays/objects must remain valid JSON).

### 1.5 Mock-Only Testing Bias
- Automated integration tests relied almost exclusively on `mock_strategy: required`, so `HttpExecutor`, TLS, `reqwest` client construction, proxy env handling, and real wire serialization/deserialization never executed during `cargo test`.

---

## 2. Comprehensive 6-Layer Testing Matrix

Every new feature, bug fix, or protocol adapter must explicitly design tests across these six layers:

| Layer | What Must Be Tested | Required Assertions |
| :--- | :--- | :--- |
| **1. Parser & Schema Validation** | Canonical YAML, supported aliases, malformed YAML, misspelled/unknown keys, boundary values (`0`, negative, oversized durations, invalid `trace_mode`) | Clear parse errors or validation warnings; zero silent fallback on invalid config |
| **2. Cross-Boundary Runtime Execution** | Full multi-step chains through `RunManager`: `Script -> VuContext -> Loop/Branch/Parallel/Retry -> Protocol -> Extract -> Script/Validate -> SledStore -> API/UI` | Verify actual `StepResult` traces (`request`, `response`, `context_diff`, `validations`) and downstream steps |
| **3. Real Wire Protocol Execution** | Live transport tests with `mock_strategy: disabled` against ephemeral local servers/harnesses (HTTP/HTTPS verbs, headers, query params, cookies, redirects, timeouts, connection refused, 2xx/4xx/5xx, `HTTP_PROXY`/`NO_PROXY`; Postgres, Kafka, Cassandra, future gRPC/JMS) | Inspect bytes/headers received *on the wire*, not only mock responses |
| **4. Data Types & Edge Cases** | Empty arrays `[]`, 1-element, large arrays (`1,000+`), nested objects/arrays, `loop.count` (`0`, `1`, `> len`), ints/floats/bools/`null`, leading-zero IDs (`"00123"`), empty/whitespace strings, Unicode (`café-日本語`), emoji, escaped quotes, newlines, URL reserved chars (`?&#%/`), payloads `> 1 MB` | Exact preservation of leading zeros, Unicode, escaping, and numeric/boolean expectations |
| **5. Diverse Payload Formats** | Valid JSON, malformed JSON with `Content-Type: application/json`, XML/SOAP, plain text, HTML 502/503 error gateway pages, `204 No Content` empty body, `application/x-www-form-urlencoded`, binary/octet-stream, SQL/CQL multi-row results | Verify extraction (`response.body`, `json.*`, `response.status`), tracing, and UI rendering without panics |
| **6. Concurrency, Isolation & Security** | Multi-VU execution (`virtual_users > 1`) with shared loops/extractors/cookies; secret redaction (`Authorization`, tokens, passwords, cookies, API keys) in traces/context/errors; Rhai CPU/memory loop limits; fail-fast negative tests; offline dependency degradation (Postgres/targets down) | Zero cross-VU state leakage; zero plaintext secret leaks; deterministic failure status on bad inputs |

---

## 3. Definition of Done Checklist

Before merging a feature or cutting a release:
1. **End-to-End Runtime Test**: At least one integration test in `tests/` compiles and runs the feature via `RunManager` — not parser-only unit tests and never unexecuted `.yaml` files.
2. **Negative & Boundary Cases**: At least one negative test verifies the feature fails loudly with a clear message on bad input (missing var, bad type, offline target, failed assertion).
3. **Edge-Case & Multi-VU Coverage**: Verify leading-zero strings, Unicode/escaping, non-JSON payloads where applicable, and multi-VU isolation when modifying `VuContext`, loops, or extractors.
4. **Real Wire Verification**: Protocol or HTTP client changes include a `mock_strategy: disabled` live-transport test.
5. **Clean Verification Gate**: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, and release binary smoke checks (`atlasuri --version`, `atlasuri run`) all pass after the final edit.

### Live connector regression tests

CAUTION — Live probes contact configured services. Use test accounts and isolated endpoints.

1. Run `cargo test --test connector_pool_test --test ldap_custom_ca_test --test probe_test`.
2. Run `cargo test --test kafka_observe_container_test` with a Docker-compatible socket.
3. Run `cargo test --test cookbook_test` to check the recipes and their index.
4. Run `cargo test --all-targets --no-fail-fast` for the full regression suite.

The PostgreSQL and Kafka tests start temporary containers.
The gRPC and LDAP tests generate temporary certificates with OpenSSL.
[Recipe 10.8](./COOKBOOK.md#check-live-connections-before-a-run) covers a live preflight followed by a normal run.
The probe uses HEAD. The run uses GET.
MCP `validate_dsl` defaults to static validation. Set `probe: true` to check configured services before a run.

## 4. Agent development and verification loop

Use managed Atlasuri test cases as the review record for application behavior. A test case preserves the scenario and its versions. A test run records one execution of a test case version.

### Name the test case

1. Use `<system>.<capability>.<scenario>` in the eDSL `test` field.
2. Use lowercase words joined by hyphens within each segment.
3. Name the scenario for the behavior under test.
4. Use the slash form `<system>/<capability>/<scenario>` when looking up the test case or filtering runs.
5. Keep the same namespace for all versions and runs of a test case.
6. Put the user story ID in the managed test case's `story_ref` field.
7. Put the target environment in `env`.
8. Use the Atlasuri run ID to identify a test run.

| Field | RDT example |
|---|---|
| eDSL `test` | `rdt.device-change.same-tier-skips-order` |
| Test case and run namespace | `rdt/device-change/same-tier-skips-order` |
| Display name | Same-tier device change skips order creation |
| Managed `story_ref` | `US-02` |
| Test case identity | Atlasuri test case UUID |
| Test run identity | Atlasuri run UUID |

### Describe the scenario

1. State the observable behavior in the hypothesis.
2. State the initial data and dependencies under **Given**.
3. State the action that starts the scenario under **When**.
4. State the business outcome and observable side effects under **Then**.
5. Include counts, expected values, and observation windows where they affect the verdict.
6. Give each assertion a name or step description that explains what it proves.
7. Use the eDSL `description` as the source for the managed test case description.
8. Put review notes about a revision in `change_note`.

Example eDSL header for the RDT same-tier scenario:

```yaml
test: rdt.device-change.same-tier-skips-order
description: |
  Hypothesis: A device change within the same tier keeps insurance unchanged.
  Given: An insured test account has two devices in tier A.
  When: Kafka receives a device.change event with a fresh event ID.
  Then: The exact Temporal workflow returns SKIPPED.
  Then: The mock order service records zero orders for the test account.
  Then: Kafka records zero matching rdt.failures events within 52 seconds of publish.
```

### Save, run, and verify

1. Read the current acceptance criteria and identify the evidence for each expected result.
2. Look up the test case with MCP `get_test_case` by its exact namespace.
3. Write the assertions before changing the application.
4. Validate the plan with `validate_dsl`.
5. Save a new test case with `create_test_case` and include its `story_ref`.
6. Use `update_test_case` with the existing test case UUID when you revise its assertions or description.
7. Use `draft` while dependencies are incomplete.
8. Validate required profiles before setting the test case to `active`.
9. Run the saved case with `run_test_case` using the test case UUID and explicit version.
10. Use fresh fixture IDs and the same test case namespace for each run.
11. Read the run with `get_run_results` and confirm its test case UUID and version.
12. Record the expected failure before changing the application.
13. Resolve setup or transport failures before you use a run as evidence of an application defect.
14. Change the application code that owns the failed behavior.
15. Rerun the same test case version to verify the fix.
16. Run the related test cases to check for regressions.
17. Record the test case namespace, UUID, version, and red and green run IDs.
18. Verify that a reviewer can find the case by namespace and its runs by ID in Atlasuri.

Use direct `run_test` for a temporary investigation. Save and run a managed test case when you use its result as acceptance evidence. If the baseline already passes, record that result and the behavior it proves.

### Apply the convention to existing cases

1. Map each existing identifier to the new namespace before you change it.
2. Move the user story ID into `story_ref` and add the scenario description.
3. Verify that the original test case versions and run IDs remain accessible.
4. Use the new namespace in future runs and record the old namespace for historical lookup.

---

## 5. Protocol Implementation & Testing Mitigations (Item 67 Lessons)

Lessons captured from implementing write/mutation support across LDAP (`67A`), PostgreSQL (`67B`), and Cassandra (`67C`):

### 5.1 Schema & Cross-Layer Wiring Checklist (Mitigate Parser/Worker Churn)
- Adding a protocol config block spans a fixed wiring surface: `src/dsl/dsl_parser.rs`, `src/dsl/schema_check.rs`, `src/engine/state.rs`, `src/engine/context.rs`, `src/engine/compiler.rs`, `src/engine/worker.rs`, and `src/engine/probe.rs`.
- Wire protocol aliases (`resolve_protocol_name`), `scrub_step_for_storage`, `validate_step_strict_variables`, `build_request_trace`, and `noop` probe exclusions in the same initial pass before writing integration tests.
- Prefer `..Default::default()` in test `Step` struct literals so adding a new optional protocol field does not break unrelated test files.
- Keep `serde_step_fields_do_not_drift_from_schema_checks` and `DSL_SPECIFICATION.md` in sync on every field or alias change.

### 5.2 Unified Error Classification Across Connect and Query Paths
- Driver session/pool builders (`sqlx`, `scylla::SessionBuilder`, `ldap3`) often surface authentication, TLS, or bad-config errors during connection establishment rather than query execution.
- `classify_anyhow_error` in `src/engine/error.rs` MUST downcast or match driver connect/auth/TLS errors (`Authentication failed`, `bad credentials`, invalid certificates) to non-retryable `FailureClass::Business` (`auth` / `tls`), reserving `FailureClass::System` (`transport` / `timeout` / `rate_limited`) for transient infrastructure failures so circuit breakers do not trip on bad credentials or invalid queries.

### 5.3 Mandatory Local Podman TLS Harnesses & Edge/Negative Matrix
- Every protocol connector must ship an ephemeral Podman TLS launcher under `scripts/podman-*-tls.sh` with auto-generated CA, server, and client certificates.
- Store generated certificates under `${REPO_ROOT}/target/tmp-*-certs` (never host `/tmp`, which is not mounted into macOS Podman VMs).
- Every live protocol test suite must verify: untrusted/missing CA rejection, wrong-credential `FailureClass::Business` classification, typed round-trips preserving leading-zero strings (`"00123"`), Unicode, structured/JSON blob payloads, `max_rows`/`max_bytes` guardrails, and multi-VU concurrency isolation.
