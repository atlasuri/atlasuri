# Chapter 7 — Load Pacing, Custom Metrics & Business SLA Gates

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, plus local `atlasuri-httpbin` on `:8082` (for Recipes `7.1`, `7.4`, `7.5`; Recipes `7.2`, `7.3`, `7.6`, `7.7`, `7.8` run 100% offline with `mock_strategy: required`).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_07_recipes_execute_and_assert`, `cookbook_chapter_07_load_and_sla_guardrails`)

---

## Mental Model: VU Scheduling, Telemetry Overhead & SLA Evaluation

### 1. Load Pacing & Ramp-Up Strategies (`config.ramp_up`, `duration`, `timeout`)
When `virtual_users > 1`, `atlasuri` staggers VU launches using `compute_vu_start_delay`:

| Strategy | YAML Syntax | Scheduling Curve |
|----------|-------------|------------------|
| **Linear** | `ramp_up: 300ms` *(shorthand)* or `{ strategy: linear, duration: 300ms }` | Uniformly spaced across `[0, duration]`. |
| **Step** | `{ strategy: step, duration: 300ms, steps: 3 }` | Launches VUs in discrete waves (`steps` defaults to `clamp(virtual_users, 1, 5)` if omitted). |
| **Normal Distribution** | `{ strategy: normal_distribution, duration: 350ms }` | Acklam inverse-CDF Gaussian bell curve — ramp density peaks near `duration / 2`. |

**Timeout Invariant:** If both `ramp_up` / `duration` and explicit `timeout` are set, `Compiler::compile` enforces:
`config.timeout >= ramp_up.duration + duration`.

---

### 2. Trace Retention Matrix (`config.trace_mode`)
Because high-RPS runs generate massive trace volumes, `atlasuri` automatically chooses `full` only for small single-shot runs (`virtual_users <= 5 && duration.is_none()`) and defaults everything else to `failures_only`:

| `trace_mode` | Passing Steps | Failed / Retried Steps | Impact on Custom Metrics & SLA Rules |
|--------------|---------------|------------------------|--------------------------------------|
| `full` | Request/response/headers/context kept | Kept | None (all metrics recorded) |
| `failures_only` | `request` and `response` stripped to `None` | Full trace preserved | **None** (metrics & SLA rules still evaluate 100%) |
| `off` | `request` and `response` stripped to `None` | Stripped to `None` | **None** (fastest mode for throughput runs) |

---

### 3. Complete `metrics.*` & Custom Metric Suffix Reference
At run completion, `validation.business_rules` evaluates expressions inside a sandboxed Rhai scope with a `metrics` map populated by `RunSummary`:

- **Built-in Summary Keys:**
  - Counts & Rates: `metrics.total_steps`, `metrics.passed_steps`, `metrics.failed_steps`, `metrics.unrecovered_failures`, `metrics.error_rate`, `metrics.success_rate`
  - Latency (ms): `metrics.min_latency_ms`, `metrics.avg_latency_ms`, `metrics.p50_latency_ms`, `metrics.p95_latency_ms`, `metrics.p99_latency_ms`, `metrics.max_latency_ms`
  - Throughput: `metrics.elapsed_ms`, `metrics.throughput_steps_per_sec`
- **Every `track_metric: { name: foo, ... }` exposes:**
  - `metrics.foo` — For **boolean** metrics (`"response.status == 200"` or `"json.flag == true"`), defaults to **`rate`/`avg`** (`0.0–1.0`); for **numeric** metrics (`"json.amount"`), defaults to **`sum`**.
  - Explicit unambiguous suffixes (always recommended): `metrics.foo_count`, `metrics.foo_sum`, `metrics.foo_avg`, `metrics.foo_rate`, `metrics.foo_min`, `metrics.foo_max`.

### 4. Three `validation.business_rules` Expression Styles
1. **Direct metric threshold:** `actual: "metrics.p95_latency_ms"`, `operator: "<="`, `threshold: 500.0` (supported operators: `>=`, `<=`, `>`, `<`, `==`, `!=`).
2. **Computed `${$metrics.*}` formula:** `actual: "${$metrics.order_total_sum / metrics.order_total_count}"`, `operator: ">="`, `threshold: 500.0`.
3. **Pure boolean expression (no `operator`/`threshold`):** `actual: "metrics.error_rate == 0.0 && metrics.unrecovered_failures == 0.0 && metrics.avg_latency_ms <= 200.0"`.

---

## Layer 1 — Linear Ramp-Up Shorthand & Duration Pacing

### Recipe 7.1: `ramp_up: 300ms` + Steady-State `duration` + Jittered `delay`
- **Status:** `Verified`
- **Recipe File:** [`01_linear_ramp_up_and_duration_pacing.yaml`](../../cookbook/recipes/07_load_metrics_sla/01_linear_ramp_up_and_duration_pacing.yaml)

Launches 6 VUs linearly across `300ms`, sustains traffic for `400ms` with `40ms` + 25% jittered pacing delays, uses `trace_mode: failures_only`, and gates `total_steps >= 6`, `error_rate == 0.0`, and `p95_latency_ms <= 2000.0`.

---

## Layer 2 — Discrete Step Wave Ramp-Up

### Recipe 7.2: Launching 6 VUs in 3 Discrete Waves (`strategy: step`)
- **Status:** `Verified`
- **Recipe File:** [`02_step_wave_ramp_up_load.yaml`](../../cookbook/recipes/07_load_metrics_sla/02_step_wave_ramp_up_load.yaml)

Demonstrates step-ladder concurrency (`steps: 3`, `duration: 300ms`) with uniform `10–25ms` mock latency and a throughput SLA gate (`throughput_steps_per_sec >= 5.0`).

---

## Layer 3 — Normal Distribution Bell-Curve Ramp-Up & `trace_mode: off`

### Recipe 7.3: Gaussian Launch Staggering (`strategy: normal_distribution`)
- **Status:** `Verified`
- **Recipe File:** [`03_normal_distribution_bell_curve_ramp_up.yaml`](../../cookbook/recipes/07_load_metrics_sla/03_normal_distribution_bell_curve_ramp_up.yaml)

Staggers 8 VUs along an inverse-CDF Gaussian curve with normal mock latency (`mean: 15ms`, `stddev: 4ms`) and `trace_mode: off` (confirming request/response bodies are stripped while SLA rules still evaluate).

---

## Layer 4 — Numeric vs Boolean Custom Metrics (`_sum`, `_avg`, `_rate`, ...)

### Recipe 7.4: Continuous Order Revenue vs Boolean High-Value Rate
- **Status:** `Verified`
- **Recipe File:** [`04_numeric_and_boolean_custom_metrics.yaml`](../../cookbook/recipes/07_load_metrics_sla/04_numeric_and_boolean_custom_metrics.yaml)

Processes all 4 orders from [`orders.json`](../../cookbook/data/orders.json), tracking both continuous `order_revenue` (`sum = 2258.46`, `count = 4`, `avg = 564.615`) and boolean `high_value_order` (`rate = 0.75`), proving the default alias difference (`metrics.order_revenue` → sum vs `metrics.high_value_order` → rate) and asserting all 8 rules.

**Inspect Custom Metrics JSON Summary:**
```bash
atlasuri run --plan cookbook/recipes/07_load_metrics_sla/04_numeric_and_boolean_custom_metrics.yaml --format json | jq '{
  custom_metrics: .summary.custom_metrics,
  business_rules: .summary.business_rules
}'
```

---

## Layer 5 — Multi-Dimensional Tag Breakdowns (`by_dimension`)

### Recipe 7.5: Slicing Revenue and Availability by `region`, `tier`, and `sku`
- **Status:** `Verified`
- **Recipe File:** [`05_dimensional_metrics_multi_tag_breakdown.yaml`](../../cookbook/recipes/07_load_metrics_sla/05_dimensional_metrics_multi_tag_breakdown.yaml)

Joins [`users.csv`](../../cookbook/data/users.csv) and [`orders.json`](../../cookbook/data/orders.json) across 5 VUs, emitting `checkout_value` tagged by `{ region, tier, sku }` and `checkout_ok` tagged by `{ region, tier }`, producing per-combination breakdowns inside `RunSummary.custom_metrics[].by_dimension`.

---

## Layer 6 — Computed Formulas & Pure Boolean Business Rules

### Recipe 7.6: All Three `validation.business_rules` Forms Combined
- **Status:** `Verified`
- **Recipe File:** [`06_computed_formula_and_boolean_sla_gates.yaml`](../../cookbook/recipes/07_load_metrics_sla/06_computed_formula_and_boolean_sla_gates.yaml)

Combines a direct `<=` latency rule, two `${$metrics.*}` ratio formulas (`order_total_sum / order_total_count`, `passed_steps / total_steps`), and a compound boolean health gate (`error_rate == 0.0 && unrecovered_failures == 0.0 && avg_latency_ms <= 200.0`) with no explicit threshold field.

---

## Layer 7 — Recovered vs Unrecovered Failures & `failures_only` Traces

### Recipe 7.7: Graceful Degradation (`unrecovered_failures == 0`)
- **Status:** `Verified`
- **Recipe File:** [`07_recovered_failure_vs_unrecovered_sla_budget.yaml`](../../cookbook/recipes/07_load_metrics_sla/07_recovered_failure_vs_unrecovered_sla_budget.yaml)

Every VU receives an initial `503` on attempt 1 of `transient_checkout_retry` and recovers cleanly with `200` on retry attempt 2 (`mock.responses: [503, 200]`). At run end `failed_steps == 4`, yet **`unrecovered_failures == 0`** (`latest_attempt` per `(vu_id, iteration, task_id)` succeeded!). Meanwhile, `trace_mode: failures_only` preserves request details on failed attempt 1 and strips request/response traces from succeeded attempt 2 and downstream `confirm_end_to_end_sla`.

> **Semantics Note — `retry` vs `on_failure`:** `unrecovered_failures` tracks the **final retry attempt per `(vu_id, iteration, task_id)`**. Transient failures recovered by `retry` report `unrecovered_failures == 0`; if an exhausted task instead jumps via `on_failure` to a separate step, its own task remains counted in `unrecovered_failures` (use a `track_metric` on the fallback step to measure fallback SLA independently).

---

## Layer 8 — Production Load Profile with Multi-SLA Gate

### Recipe 7.8: 6-VU Step Load + Chaos Retries + Multi-Tag Metrics + 6 SLA Gates
- **Status:** `Verified`
- **Recipe File:** [`08_production_load_profile_with_multi_sla_gate.yaml`](../../cookbook/recipes/07_load_metrics_sla/08_production_load_profile_with_multi_sla_gate.yaml)

Brings together every Chapter 7 primitive: `strategy: step` ramp-up, `500ms` steady-state load, CSV + shuffled JSON data sources, 15% transient `503` chaos absorbed by exponential retries, normal latency distribution, dimensional `revenue_usd` + `order_sla_ok` metrics, jittered `delay`, and 6 concurrent `business_rules` gates.

---

## Layer 9 — Fixed `config.iterations` & Moving-Window `circuit_breaker`

### Recipe 7.9: Bounded Iteration Counts & System vs Business Failure Separation
- **Status:** `Verified`
- **Recipe File:** [`09_fixed_iterations_and_system_circuit_breaker.yaml`](../../cookbook/recipes/07_load_metrics_sla/09_fixed_iterations_and_system_circuit_breaker.yaml)

Runs 2 VUs for `iterations: 3` (`6` total iterations) with explicit `config.circuit_breaker` (`window: 15s`, `min_samples: 4`, `failure_rate_threshold: 0.5`, `consecutive_failures: 3`). Domain `404` probes, `config` errors, and `business` script errors are classified as `failure_class: "business"` without tripping the breaker, while recurring HTTP/Kafka/EventHub `5xx`, gRPC/LDAP server outages, and `transport`/`timeout`/`rate_limited` errors are recorded with `failure_class: "system"` and `error_kind` on `StepResult`/`FailureDetail` and trip the moving-window circuit breaker across all VUs (`atlasuri_circuit_breaker_trips_total`).

---

## Layer 10 — Run Metadata and Think Time

[Recipe 7.10](../../cookbook/recipes/07_load_metrics_sla/10_run_metadata_and_think_time.yaml) sends VU and run metadata in a mocked request.
`${$vu.id}` and `${$vu.iteration}` are zero-based numbers. `${$run.id}` is the run ID.
`${$env}` is the selected environment. Rhai scripts can read `vu.id`, `vu.iteration`, `run.id`, and `env`.
The recipe waits 20 milliseconds after each request. The script overrides the wait with `think_time: 0ms`.
The wait does not create a step result or increase step latency. Elapsed run time includes the wait.

---

## Layer 11 — Closed-Loop Adaptive Load & Breakpoint Finder

### Recipe 7.11: Automatic Capacity Ceiling Discovery (`config.adaptive`)
- **Status:** `Verified`
- **Recipe File:** [`11_adaptive_load_breakpoint_finder.yaml`](../../cookbook/recipes/07_load_metrics_sla/11_adaptive_load_breakpoint_finder.yaml)

Replaces static `ramp_up` with a closed-loop AIMD + binary-search controller that modulates active Virtual Users at iteration boundaries using live windowed `HDRHistogram` latency, unrecovered error rate, and client CPU utilization. The recipe ramps from `initial_vus: 3` up to `virtual_users: 12` under `max_p99_ms: 250.0`, `max_error_rate: 0.02`, and `max_client_cpu: 0.98`, recording per-window actions in `RunSummary.adaptive_load.timeline` without resetting cumulative latency statistics.

**Inspect Adaptive Load Telemetry JSON:**
```bash
atlasuri run --plan cookbook/recipes/07_load_metrics_sla/11_adaptive_load_breakpoint_finder.yaml --format json | jq '{
  status: .summary.adaptive_load.status,
  breakpoint_vus: .summary.adaptive_load.breakpoint_vus,
  peak_healthy_vus: .summary.adaptive_load.peak_healthy_vus,
  peak_achieved_rps: .summary.adaptive_load.peak_achieved_rps,
  timeline: .summary.adaptive_load.timeline
}'
```

---

## Layer 12 — Resilient Distributed Failover & Rebalancing

### Recipe 7.12: Worker Failover, Epoch Fencing & Elastic Join (`config.resilience`)
- **Status:** `Verified`
- **Recipe File:** [`12_resilient_distributed_failover_and_rebalance.yaml`](../../cookbook/recipes/07_load_metrics_sla/12_resilient_distributed_failover_and_rebalance.yaml)

Adds `config.resilience` alongside `config.adaptive` (also works on functional `iterations:` and `duration:` runs). When a distributed worker crashes or drains on `SIGTERM`, the Manager bumps `run_shards.shard_epoch`, fences stale payloads (`atlasuri_stale_epoch_rejections_total`), requeues the shard onto a healthy worker up to `max_shard_reassignments`, and deduplicates metrics/traces to each shard's winning `shard_epoch`. Newly online workers receive elastic shards (`is_elastic: true`) after `rebalance_cooldown`, triggering a single-window `Hold("worker_rebalance")` in `AdaptiveController`.

---

## Layer 13 — Elastic Autoscaled Pools & Priority Lanes

### Recipe 7.13: Worker Pool Affinity, Priority Lanes & Scale Webhooks
- **Status:** `Verified`
- **Recipe File:** [`13_elastic_autoscaled_pool_and_priority.yaml`](../../cookbook/recipes/07_load_metrics_sla/13_elastic_autoscaled_pool_and_priority.yaml)

Routes load runs exclusively onto workers registered with `--tags pool=load` while allowing high-priority functional runs (`priority: high`, `worker_pool: functional`) to bypass blocked load queues. Leader Managers emit `atlasuri_cluster_desired_workers{pool="..."}` for [`deploy/keda/worker-scaledobject.yaml`](../../deploy/keda/worker-scaledobject.yaml) and optional HMAC-SHA256 signed webhooks consumed by `atlasuri provisioner local|podman` with idle-first scale-down.

## Compile & Runtime Guardrails

Verified by `cookbook_chapter_07_load_and_sla_guardrails` in [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs):

1. **Timeout Ceiling Enforcement:** `config.timeout < ramp_up + duration` fails compilation (`"must be >= ramp_up + duration"`).
2. **Invalid Ramp-Up Strategy Rejected:** Unknown `ramp_up.strategy` values fail compilation explicitly.
3. **Rule Schema Guards:** Unknown comparison operators (`~=`) and `operator` without `threshold` fail compilation.
4. **Runtime SLA Failure Semantics:** Even when 100% of scenario steps succeed (`StepStatus::Success`), failing any `validation.business_rules` gate transitions the overall run to `RunState::Failed("Business rule '<name>' failed: ...")`.
5. **Adaptive Load Mutual Exclusion & SLO Guards:** Pairing `config.adaptive` with `config.ramp_up` or omitting both `slo.max_p99_ms` and `slo.max_error_rate` fails compilation explicitly.
