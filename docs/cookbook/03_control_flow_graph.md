# Chapter 3 — Control Flow Graph Permutations

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, optional local `httpbin` on `http://localhost:8082` (`3.5` and `3.7` run 100% offline with `mock_strategy: required`).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_03_recipes_execute_and_assert`)\
> **Data Fixtures:** [`cookbook/data/users.csv`](../../cookbook/data/users.csv)

---

## Mental Model: How `atlasuri` Executes a Control Flow Graph

`atlasuri` compiles every `scenario:` list into a Control Flow Graph (CFG) walked by `VuWorker`. Understanding four core rules prevents every common orchestration pitfall:

1. **Sequential Default & Preventing Branch Fallthrough:** Without `on_success`, a step flows directly to the next YAML step. Whenever you define a recovery branch below a primary branch (`on_failure: fallback`), set an explicit `on_success:` on the primary path so healthy runs skip the recovery handler.
2. **Loop Fail-Fast Semantics:** Both `loop.count` and `loop.over/from` execute sequentially in-place inside `VuContext`. If any inner `do:` step fails, remaining iterations abort immediately and the loop step emits `StepStatus::Failed` (honoring an outer `on_failure:` handler).
3. **`parallel` vs `async` Context Semantics:**
   - **`parallel:`** clones `VuContext` for each concurrent branch, runs all branches to completion, and **merges modified keys back** into the parent `VuContext`. Keep keys written by sibling branches **disjoint** so branches do not overwrite each other!
   - **`async: true` + `wait_for:`** spawns background fire-and-forget tasks on a **cloned** `VuContext` (great for background writes/telemetry) and synchronizes completion at `wait_for`, without merging mutations back into the parent `VuContext`.
4. **Choosing `delay` vs `poll` vs `within`:**
   - **`delay`** — Cancellable non-blocking wait (`30ms`, `"${pause}"`, `{ duration, jitter }`, or `{ min, max, jitter }`).
   - **`poll`** — Bounded conditional polling (`interval >= 100ms`, `within`, `max_attempts >= 1`, `backoff`, `jitter`, `until: [...]`) persisting only the final outcome to Sled.
   - **`within`** — SLA retry loop (`within: 3s` or `{ duration: 3s, since: prior_step }`) retrying failed attempts every `500ms` until passing or deadline expiry.

---

## Layer 1 — Multi-Hop Failover Decision Tree

### Recipe 3.1: Diamond Failover via `on_success` / `on_failure`
- **Status:** `Verified`
- **Features Combined:** `on_success`, `on_failure`, skipped tertiary fallback, terminal convergence
- **Recipe File:** [`01_branching_decision_tree.yaml`](../../cookbook/recipes/03_control_flow/01_branching_decision_tree.yaml)

```yaml
test: cookbook.cfg.branching_decision_tree
description: "Layer 1: Diamond failover decision tree using on_success / on_failure without accidental fallthrough"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: primary_region_probe
    protocol: http
    endpoint: https://primary.internal.example/health
    method: GET
    mock:
      response:
        status: 503
        body:
          region: us-east
          healthy: false
    on_success: record_outcome
    on_failure: secondary_region_probe

  - name: secondary_region_probe
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      region: us-west
    extract:
      served_by: json.args.region
    validate:
      - response.status == 200
      - json.args.region == "us-west"
    on_success: record_outcome
    on_failure: tertiary_fallback

  - name: tertiary_fallback
    protocol: script
    script: |
      typed.tertiary_ran = true;

  - name: record_outcome
    protocol: script
    script: |
      if context.served_by != "us-west" {
        throw "Expected served_by=us-west, got " + context.served_by;
      }
      if "tertiary_ran" in typed {
        throw "tertiary_fallback should have been skipped";
      }
      typed.decision_tree_ok = true;
```

---

## Layer 2 — Fixed, Dynamic & Bounded Slice Loops

### Recipe 3.2: `loop.count`, `${dynamic_limit}`, and `over`/`from` + `count`
- **Status:** `Verified`
- **Features Combined:** `loop.count`, templated `loop.count: "${var}"`, `loop.over`/`loop.from` + `count` slice over `${$data_sources.users}`
- **Recipe File:** [`02_loops_count_dynamic_and_bounded_slice.yaml`](../../cookbook/recipes/03_control_flow/02_loops_count_dynamic_and_bounded_slice.yaml)

```yaml
test: cookbook.cfg.loops_count_and_slice
description: "Layer 2: Fixed count loop, dynamic context count loop, and bounded CSV collection slice (over/from + count)"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: sequential

scenario:
  - name: seed_limits
    protocol: script
    script: |
      typed.count_hits = 0;
      typed.dyn_hits = 0;
      typed.dynamic_limit = 2;
      typed.sliced_ids = [];

  - name: fixed_count_loop
    loop:
      count: 3
    do:
      - name: bump_fixed
        protocol: script
        script: |
          typed.count_hits = as_int(typed.count_hits) + 1;

  - name: dynamic_count_loop
    loop:
      count: "${dynamic_limit}"
    do:
      - name: bump_dynamic
        protocol: script
        script: |
          typed.dyn_hits = as_int(typed.dyn_hits) + 1;

  - name: bounded_csv_slice_loop
    loop:
      over: user
      from: "${$data_sources.users}"
      count: 3
    do:
      - name: post_sliced_user
        protocol: http
        endpoint: http://localhost:8082/post
        method: POST
        body:
          id: "${user.user_id}"
        extract:
          echo_id: json.json.id
        validate:
          - response.status == 200
          - json.json.id == "${user.user_id}"

      - name: append_sliced_id
        protocol: script
        script: |
          let arr = typed.sliced_ids;
          arr.push(context.echo_id);
          typed.sliced_ids = arr;

  - name: verify_loop_modes
    protocol: script
    script: |
      if as_int(typed.count_hits) != 3 || as_int(typed.dyn_hits) != 2 {
        throw "Unexpected loop hit counts";
      }
      if typed.sliced_ids.len() != 3 || typed.sliced_ids[0] != "u-101" || typed.sliced_ids[2] != "u-103" {
        throw "Unexpected bounded CSV slice items";
      }
      typed.loop_modes_ok = true;
```

---

## Layer 3 — Nested Loops (Cartesian Matrix)

### Recipe 3.3: Outer Regions × Inner Services Matrix
- **Status:** `Verified`
- **Features Combined:** Nested `loop.over`/`loop.from` subgraphs, shared outer/inner iterator interpolation
- **Recipe File:** [`03_nested_loops_matrix_cartesian.yaml`](../../cookbook/recipes/03_control_flow/03_nested_loops_matrix_cartesian.yaml)

```yaml
test: cookbook.cfg.nested_loops_matrix
description: "Layer 3: Nested collection loops computing a deterministic Cartesian product across regions x services"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_matrix
    protocol: script
    script: |
      typed.regions = ["us-east", "eu-central"];
      typed.services = ["auth", "billing"];
      typed.matrix_pairs = [];

  - name: outer_region_loop
    loop:
      over: region
      from: "${$context.regions}"
    do:
      - name: inner_service_loop
        loop:
          over: service
          from: "${$context.services}"
        do:
          - name: probe_pair
            protocol: http
            endpoint: http://localhost:8082/post
            method: POST
            body:
              pair: "${region}:${service}"
            extract:
              echo_pair: json.json.pair
            validate:
              - response.status == 200
              - json.json.pair == "${region}:${service}"

          - name: record_pair
            protocol: script
            script: |
              let arr = typed.matrix_pairs;
              arr.push(context.echo_pair);
              typed.matrix_pairs = arr;

  - name: verify_cartesian
    protocol: script
    script: |
      let p = typed.matrix_pairs;
      if p.len() != 4 || p[0] != "us-east:auth" || p[1] != "us-east:billing" || p[2] != "eu-central:auth" || p[3] != "eu-central:billing" {
        throw "Unexpected Cartesian matrix output: " + as_str(p);
      }
      typed.matrix_verified = true;
```

---

## Layer 4 — Parallel Fan-Out & Context Merge

### Recipe 3.4: 3-Branch Concurrent Checks Merging into Checkout
- **Status:** `Verified`
- **Features Combined:** `parallel` 3-branch fan-out, disjoint `extract` keys, downstream merge interpolation
- **Recipe File:** [`04_parallel_fanout_and_context_merge.yaml`](../../cookbook/recipes/03_control_flow/04_parallel_fanout_and_context_merge.yaml)

```yaml
test: cookbook.cfg.parallel_fanout_merge
description: "Layer 4: 3-branch concurrent parallel fan-out writing disjoint context keys and merging into downstream POST"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: fanout_checks
    parallel:
      - - name: check_inventory
          protocol: http
          endpoint: http://localhost:8082/get
          method: GET
          params:
            inv: ready
          extract:
            inv_state: json.args.inv
          validate:
            - response.status == 200
      - - name: check_pricing
          protocol: http
          endpoint: http://localhost:8082/get
          method: GET
          params:
            price: "149.99"
          extract:
            price_val: json.args.price
          validate:
            - response.status == 200
      - - name: check_fraud
          protocol: http
          endpoint: http://localhost:8082/get
          method: GET
          params:
            fraud: clear
          extract:
            fraud_state: json.args.fraud
          validate:
            - response.status == 200

  - name: checkout_confirm
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      inventory: "${inv_state}"
      price: "${price_val}"
      fraud: "${fraud_state}"
    extract:
      confirmed_inv: json.json.inventory
      confirmed_fraud: json.json.fraud
    validate:
      - response.status == 200
      - json.json.inventory == "ready"
      - json.json.price == "149.99"
      - json.json.fraud == "clear"
```

---

## Layer 5 — Bidirectional Nesting (`parallel` × `loop`)

### Recipe 3.5: `parallel` Inside `loop` & `loop` Inside `parallel`
- **Status:** `Verified`
- **Features Combined:** `parallel` nested inside `loop.do`, `loop` nested inside `parallel` branches, `mock_strategy: required`
- **Recipe File:** [`05_nested_parallel_and_loop_permutations.yaml`](../../cookbook/recipes/03_control_flow/05_nested_parallel_and_loop_permutations.yaml)

```yaml
test: cookbook.cfg.nested_parallel_loop
description: "Layer 5: Bidirectional nesting — parallel inside loop AND loop inside parallel branches"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_branch_lists
    protocol: script
    script: |
      typed.list_a = ["a1", "a2"];
      typed.list_b = ["b1", "b2"];

  - name: parallel_inside_loop
    loop:
      count: 2
    do:
      - name: par_pair
        parallel:
          - - name: par_a
              protocol: http
              endpoint: https://svc-a.internal.example/ping
              method: GET
              mock:
                response:
                  status: 200
                  body:
                    ok: "true"
              extract:
                par_a_ok: json.ok
          - - name: par_b
              protocol: http
              endpoint: https://svc-b.internal.example/ping
              method: GET
              mock:
                response:
                  status: 200
                  body:
                    ok: "true"
              extract:
                par_b_ok: json.ok

  - name: loop_inside_parallel
    parallel:
      - - name: branch_a_loop
          loop:
            over: a
            from: "${$context.list_a}"
          do:
            - name: call_a
              protocol: http
              endpoint: "https://svc-a.internal.example/items/${a}"
              method: POST
              mock:
                response:
                  status: 200
                  body:
                    id: "${a}"
              extract:
                branch_a_last: json.id
      - - name: branch_b_loop
          loop:
            over: b
            from: "${$context.list_b}"
          do:
            - name: call_b
              protocol: http
              endpoint: "https://svc-b.internal.example/items/${b}"
              method: POST
              mock:
                response:
                  status: 200
                  body:
                    id: "${b}"
              extract:
                branch_b_last: json.id

  - name: verify_nested_cfg
    protocol: script
    script: |
      if context.par_a_ok != "true" || context.par_b_ok != "true" {
        throw "Parallel-in-loop variables missing";
      }
      if context.branch_a_last != "a2" || context.branch_b_last != "b2" {
        throw "Loop-in-parallel merged values mismatch";
      }
      typed.nested_cfg_ok = true;
```

---

## Layer 6 — Non-Blocking `delay` Variants

### Recipe 3.6: Fixed, Interpolated, Zero & Jittered Delays
- **Status:** `Verified`
- **Features Combined:** `delay` scalar string, `${var}` interpolation, `0ms` and `0s`, `{ duration, jitter }`, `{ min, max, jitter }`
- **Recipe File:** [`06_delay_fixed_interpolated_and_jittered.yaml`](../../cookbook/recipes/03_control_flow/06_delay_fixed_interpolated_and_jittered.yaml)

Set the optional pause to `0s` to keep the delay step and continue without waiting.
The next HTTP step still runs.

```yaml
test: cookbook.cfg.delay_variants
description: Run fixed, interpolated, zero, and jittered delays before an HTTP request.
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_pause
    description: Seed dynamic pause duration into context
    protocol: script
    script: |
      context.custom_pause = "25ms";
      context.optional_pause = "0s";

  - name: delay_fixed
    description: Fixed duration string delay
    delay: 30ms

  - name: delay_interpolated
    description: Dynamic duration resolved from context
    delay: "${custom_pause}"

  - name: delay_fixed_with_jitter
    description: Structured fixed duration plus additive 0..20% jitter
    delay:
      duration: 30ms
      jitter: 0.2

  - name: delay_range_with_jitter
    description: Uniform random range [20ms, 40ms] plus additive 0..10% jitter
    delay:
      min: 20ms
      max: 40ms
      jitter: 0.1

  - name: delay_zero_ms
    description: Continue without waiting when the fixed delay is 0ms
    delay: 0ms

  - name: delay_zero_seconds
    description: Continue without waiting when the fixed delay is 0s
    delay: 0s

  - name: delay_zero_interpolated
    description: Disable an optional delay with a context value
    delay: "${optional_pause}"

  - name: delay_zero_with_jitter
    description: Keep a structured zero delay at zero when jitter is set
    delay:
      duration: 0ms
      jitter: 0.2

  - name: post_delay_http
    description: Proceed cleanly after all non-blocking delays complete
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      after_delays: "true"
    validate:
      - response.status == 200
      - json.args.after_delays == "true"
```

---

## Layer 7 — Bounded `poll` / `until` with Exponential Backoff

### Recipe 3.7: Polling Through `503` & `202` Until `200 READY`
- **Status:** `Verified`
- **Features Combined:** `poll` (`interval`, `within`, `max_attempts`, `backoff: exponential`, `max_interval`, `jitter`, `until`), stateful `mock.responses`
- **Recipe File:** [`07_poll_until_exponential_backoff_and_jitter.yaml`](../../cookbook/recipes/03_control_flow/07_poll_until_exponential_backoff_and_jitter.yaml)

```yaml
test: cookbook.cfg.poll_exponential_backoff
description: "Layer 7: Bounded poll/until with exponential backoff, max_interval cap, jitter, and transient 503 tolerance"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: poll_build_artifact
    protocol: http
    endpoint: https://ci.internal.example/api/builds/99
    method: GET
    poll:
      interval: 100ms
      within: 3s
      max_attempts: 5
      backoff: exponential
      max_interval: 400ms
      jitter: 0.1
      until:
        - response.status == 200 && json.state == "READY"
    mock:
      responses:
        - status: 503
          body:
            error: warming_up
        - status: 202
          body:
            state: QUEUED
            progress: 40
        - status: 200
          body:
            state: READY
            artifactUrl: https://cdn.example/build-99.tgz
      on_exhausted: repeat_last
    extract:
      artifact_url: json.artifactUrl
      final_state: json.state
    validate:
      - response.status == 200
      - json.state == "READY"

  - name: verify_polled_artifact
    protocol: script
    script: |
      if context.artifact_url != "https://cdn.example/build-99.tgz" {
        throw "Unexpected artifact URL: " + context.artifact_url;
      }
      typed.poll_converged = true;
```

---

## Layer 8 — Poll Exhaustion & Compensation

### Recipe 3.8: Handling `poll` Exhaustion via `on_failure`
- **Status:** `Verified`
- **Features Combined:** `poll` (`max_attempts: 2`), stalled `202` exhaustion, `on_failure` cancellation request
- **Recipe File:** [`08_poll_exhaustion_and_on_failure_recovery.yaml`](../../cookbook/recipes/03_control_flow/08_poll_exhaustion_and_on_failure_recovery.yaml)

```yaml
test: cookbook.cfg.poll_exhaustion_recovery
description: "Layer 8: Bounded poll exhausting max_attempts cleanly and routing to on_failure compensation"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: poll_stalled_job
    protocol: http
    endpoint: https://jobs.internal.example/api/jobs/stalled-1
    method: GET
    poll:
      interval: 100ms
      within: 2s
      max_attempts: 2
      until:
        - response.status == 200 && json.state == "DONE"
    mock:
      response:
        status: 202
        body:
          state: STALLED
    on_failure: cancel_stalled_job

  - name: should_not_proceed
    protocol: script
    script: |
      typed.proceeded_erroneously = true;

  - name: cancel_stalled_job
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      action: CANCEL
      reason: POLL_EXHAUSTED
    extract:
      cancel_action: json.json.action
    validate:
      - response.status == 200
      - json.json.action == "CANCEL"
```

---

## Layer 9 — Async Fire-and-Forget & `wait_for` Barriers

### Recipe 3.9: Background Async Steps Synchronized by `wait_for`
- **Status:** `Verified`
- **Features Combined:** `async: true` across live + mocked steps, foreground concurrency, `wait_for` synchronization barrier
- **Recipe File:** [`09_async_fire_and_forget_with_wait_for.yaml`](../../cookbook/recipes/03_control_flow/09_async_fire_and_forget_with_wait_for.yaml)

```yaml
test: cookbook.cfg.async_wait_for_barrier
description: "Layer 9: async: true fire-and-forget background tasks synchronized via wait_for barrier"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: bg_audit_write
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    async: true
    body:
      event: audit_started
    validate:
      - response.status == 200

  - name: bg_telemetry_ping
    protocol: http
    endpoint: https://telemetry.internal.example/ping
    method: POST
    async: true
    body:
      source: cookbook
    mock:
      behavior:
        latency: 40ms
      response:
        status: 200
        body:
          pinged: true
    validate:
      - response.status == 200

  - name: foreground_work
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      phase: foreground
    extract:
      fg_phase: json.args.phase
    validate:
      - response.status == 200

  - name: post_barrier_finalize
    wait_for:
      - bg_audit_write
      - bg_telemetry_ping
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      phase: "${fg_phase}"
      barrier: cleared
    extract:
      barrier_state: json.json.barrier
    validate:
      - response.status == 200
      - json.json.phase == "foreground"
      - json.json.barrier == "cleared"
```

---

## Layer 10 — Structured `within` Temporal SLAs & Loop Abort Recovery

### Recipe 3.10: `within: { duration, since }` Convergence & Outer Loop `on_failure`
- **Status:** `Verified`
- **Features Combined:** `within: { duration, since }`, temporal retry convergence, `loop` fail-fast abort → outer `on_failure`
- **Recipe File:** [`10_within_temporal_and_loop_failure_recovery.yaml`](../../cookbook/recipes/03_control_flow/10_within_temporal_and_loop_failure_recovery.yaml)

```yaml
test: cookbook.cfg.within_and_loop_recovery
description: "Layer 10: Structured within(since) temporal convergence + loop abort recovery via outer on_failure"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: trigger_async_job
    protocol: http
    endpoint: https://jobs.internal.example/start
    method: POST
    mock:
      response:
        status: 202
        body:
          jobId: "${$faker.uuid()}"
    extract:
      job_id: json.jobId
    validate:
      - response.status == 202

  - name: converge_within_sla
    protocol: http
    endpoint: "https://jobs.internal.example/status/${job_id}"
    method: GET
    within:
      duration: 3s
      since: trigger_async_job
    mock:
      responses:
        - status: 503
          body:
            ready: false
        - status: 200
          body:
            ready: true
            jobId: "${job_id}"
      on_exhausted: repeat_last
    extract:
      converged: json.ready
    validate:
      - response.status == 200
      - json.ready == true

  - name: aborting_loop
    loop:
      count: 3
    do:
      - name: flaky_loop_item
        protocol: http
        endpoint: https://batch.internal.example/item
        method: POST
        mock:
          responses:
            - status: 200
              body:
                ok: true
            - status: 500
              body:
                err: boom
          on_exhausted: repeat_last
        validate:
          - response.status == 200
    on_failure: recover_aborted_loop

  - name: recover_aborted_loop
    protocol: script
    script: |
      if !as_bool(typed.converged) {
        throw "Expected converge_within_sla to succeed";
      }
      typed.loop_abort_recovered = true;
```

---

## Layer 11 — Loop `continue_on_failure` & `do`-Block Recovery

### Recipe 3.11: Inner `do` Sibling `on_failure` Recovery & Partial Batch Continuation
- **Status:** `Verified`
- **Features Combined:** `do` sibling `on_failure`/`on_success`, `loop.continue_on_failure: true`, outer loop `on_failure` summary handler
- **Recipe File:** [`11_loop_continue_on_failure_and_do_on_failure.yaml`](../../cookbook/recipes/03_control_flow/11_loop_continue_on_failure_and_do_on_failure.yaml)

Demonstrates both recovery styles inside `loop` blocks:
1. Inside `recoverable_do_loop`, a `409` on iteration 2 jumps to sibling `resolve_conflict` via `on_failure`, repairs state, and finishes every iteration cleanly (`StepStatus::Success`).
2. Inside `batch_sweep_loop`, `continue_on_failure: true` ensures all 4 batch items execute even though items 2 and 4 fail with `422`; after completing all iterations, the loop summarizes `2/4 failed iteration(s)` as `StepStatus::Failed` and transfers control to outer `handle_partial_batch_failures`.
