# Chapter 9 — Negative & Guardrail Recipes (What Fails & Why)

CLI, REST, and MCP validation report unknown keys and missing profile references consistently.
Unimplemented DSL fields produce `unimplemented_field` warnings. They do not affect execution.
For example, `config: {mode: replay}` does not replay traffic.
Use a supported test plan and check the returned `warnings` array before running it.

For example, validate this plan with `atlasuri validate --plan planned.yaml`:

```yaml
test: cookbook.validation.planned_mode
config:
  mode: replay
scenario:
  - name: request
    protocol: http
    endpoint: https://example.com
```

The plan is valid, but validation returns an `unimplemented_field` warning for `config.mode`.
Remove the planned field before you run the plan.

Startup rejects invalid `ATLASURI_RETENTION_TTL`, `ATLASURI_RETENTION_MAX_RUNS`,
`ATLASURI_RETENTION_SWEEP_INTERVAL`, and `ATLASURI_LIVE_STATS_INTERVAL` values.
Set `ATLASURI_RETENTION_MAX_RUNS=0` to disable the run-count limit.

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, plus local `atlasuri-httpbin` on `:8082` (for Recipes `9.1`, `9.2`, `9.4`; Recipes `9.3` and `9.5` run 100% offline).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_09_guardrails_and_negative_fixtures`)

---

## Part A — Compile & Schema Rejection Catalog (`cookbook/negative_fixtures/`)

These 5 intentionally invalid fixtures are excluded from valid-recipe globs and instead asserted to **fail fast before execution** with actionable error diagnostics:

| ID | Negative Fixture | Stage & Exact Error Diagnostic | How to Fix |
|----|------------------|--------------------------------|------------|
| `9.A1` | [`01_unknown_key_typo_suggestion.yaml`](../../cookbook/negative_fixtures/01_unknown_key_typo_suggestion.yaml) | `TestPlan::from_yaml_str` — `Unknown key 'protocl' ... did you mean 'protocol'?` (caught even inside merged `&anchor` blocks) | Fix spelling (`protocol`, `endpoint`) or prefix custom metadata with `x-`. |
| `9.A2` | [`02_timeout_less_than_ramp_plus_duration.yaml`](../../cookbook/negative_fixtures/02_timeout_less_than_ramp_plus_duration.yaml) | `Compiler::compile` — `Invalid config.timeout (4000ms): must be >= ramp_up + duration (8000ms)` | Set `timeout >= ramp_up + duration` or omit `timeout` to let the compiler auto-extend. |
| `9.A3` | [`03_poll_interval_below_100ms_floor.yaml`](../../cookbook/negative_fixtures/03_poll_interval_below_100ms_floor.yaml) | `Compiler::compile` — `poll.interval` below minimum `100ms` floor | Increase `poll.interval` to `>= 100ms`. |
| `9.A4` | [`04_invalid_validate_regex.yaml`](../../cookbook/negative_fixtures/04_invalid_validate_regex.yaml) | `Compiler::compile` — invalid regex syntax in `=~ "[unclosed"` | Escape brackets or close the character class before compiling. |
| `9.A5` | [`05_dangling_on_failure_target.yaml`](../../cookbook/negative_fixtures/05_dangling_on_failure_target.yaml) | `Compiler::compile` — `Step 'start' references unknown on_failure target 'nonexistent_recovery_step'` | Declare the target step name in `scenario` or fix the typo. |

Validate any plan against Rules `9.A1`–`9.A5` in milliseconds without executing network steps:
```bash
atlasuri validate --plan my_plan.yaml
```

---

## Part B — Runnable Runtime Guardrails (`cookbook/recipes/09_negative_guardrails/`)

Each recipe below triggers a runtime guardrail intentionally in Step 1, proves the safety mechanism works without silent corruption, and recovers cleanly via `on_failure` so `RunState == Completed`:

### Recipe 9.1: `strict_variables: true` Pre-Dispatch Abort (Zero Retries)
- **Status:** `Verified`
- **Recipe File:** [`01_strict_unresolved_var_pre_dispatch_abort.yaml`](../../cookbook/recipes/09_negative_guardrails/01_strict_unresolved_var_pre_dispatch_abort.yaml)

When `Authorization: "Bearer ${missing_auth_token}"` cannot resolve under `strict_variables: true`, `atlasuri` aborts on attempt 1 **before sending any wire traffic** and **skips remaining `retry.max_attempts`**, routing immediately to `record_strict_guard`.

---

### Recipe 9.2: Step Timeout (`150ms`) Recovery vs Hard `config.timeout`
- **Status:** `Verified`
- **Recipe File:** [`02_step_timeout_vs_run_timeout_recovery.yaml`](../../cookbook/recipes/09_negative_guardrails/02_step_timeout_vs_run_timeout_recovery.yaml)

Cancels a 2-second HTTP `/delay/2` call cleanly at `timeout: 150ms` and recovers via `on_failure: handle_step_timeout` (`RunState::Completed`). By contrast (verified in `cookbook_chapter_09_guardrails_and_negative_fixtures`), hitting the global `config.timeout` terminates the entire VU immediately (`RunState::Failed`) and does **not** run `on_failure` recovery.

---

### Recipe 9.3: Rhai Sandbox `100,000`-Operation Cap Recovery
- **Status:** `Verified`
- **Recipe File:** [`03_rhai_sandbox_ops_cap_recovery.yaml`](../../cookbook/recipes/09_negative_guardrails/03_rhai_sandbox_ops_cap_recovery.yaml)

Intentionally executes an unbounded `loop { n += 1; }` inside `protocol: script`. Rhai's `max_operations(100_000)` halts the script instantaneously, rolls back any partial mutations atomically, and routes to `record_sandbox_guard`.

---

### Recipe 9.4: Default Non-2xx Rejection vs `expected_status: [422]`
- **Status:** `Verified`
- **Recipe File:** [`04_non_2xx_default_failure_vs_expected_status.yaml`](../../cookbook/recipes/09_negative_guardrails/04_non_2xx_default_failure_vs_expected_status.yaml)

Contrasts identical `GET /status/422` calls back-to-back: Step 1 fails under default `fail_on_http_error: true` and routes via `on_failure` to Step 2, which adds `expected_status: [422]` and succeeds cleanly while asserting `response.status == 422`.

---

### Recipe 9.5: Fail-Loud Mock Sequence Exhaustion (`on_exhausted: error`)
- **Status:** `Verified`
- **Recipe File:** [`05_mock_exhausted_error_guardrail.yaml`](../../cookbook/recipes/09_negative_guardrails/05_mock_exhausted_error_guardrail.yaml)

Runs a 3-iteration `loop` against a 2-response stateful mock configured with `on_exhausted: error`. Iterations 1 and 2 extract `seq = 1` and `seq = 2`; iteration 3 aborts cleanly with `"Mock responses exhausted"` and routes via outer loop `on_failure: record_exhaustion_guard`.

---

### Recipe 9.6: Non-Retryable `ConnectorError` Fast-Fail (`config` & `business`)
- **Status:** `Verified`
- **Recipe File:** [`06_non_retryable_config_and_script_fast_fail.yaml`](../../cookbook/recipes/09_negative_guardrails/06_non_retryable_config_and_script_fast_fail.yaml)

Proves that deterministic non-retryable `ConnectorError` failures bypass `retry.max_attempts` and backoff delays completely: Step 1 sends an invalid HTTP verb (`method: FOOBAR`) and fails on attempt 1 with `failure_class: "business"` and `error_kind: "config"`; Step 2 throws a Rhai script error and fails on attempt 1 with `failure_class: "business"` and `error_kind: "business"`; Step 3 (`record_fast_fail_guard`) confirms clean recovery (`RunState::Completed`).
