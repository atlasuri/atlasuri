# Chapter 4 — Mocking, Contracts & Chaos Resilience

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build` (9 of 10 recipes run 100% offline with `mock_strategy: required`; Recipe `4.1` pairs an offline mock with live `httpbin` on `:8082`).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_04_recipes_execute_and_assert`, `cookbook_chapter_04_mock_strategy_modes_guardrail`)

---

## Mental Model: Mocking, Fault Injection & Chaos Evaluation Order

`atlasuri` lets you validate multi-service distributed flows *before* downstream services exist — and inject controlled latency, errors, and timeouts into existing flows.

### 1. Global `mock_strategy` Matrix
| Strategy | Step has `mock:` | Step omits `mock:` | Script / `delay` step |
|----------|------------------|--------------------|-----------------------|
| **`auto`** *(default)* | Uses `mock:` | Calls live target | Runs normally |
| **`disabled`** | Ignores `mock:`, calls live target | Calls live target | Runs normally |
| **`required`** | Uses `mock:` | **Fails immediately** (`No mock configuration found`) | **Exempt** (runs normally) |

### 2. Dynamic Mock Variables
Inside any `mock.response` or `mock.responses` item (headers, body, message, rows), `atlasuri` injects:
- **`${$mock.call_count}`** — 1-based invocation counter per step name inside the current VU iteration.
- **`${$request.body.<path>}`** — Flattened JSON request body values (e.g., `${$request.body.customer.id}`, `${$request.body.items.0.sku}`).
- **`${$faker.*}` / `${$random.*}`** — Synthetic UUIDs, names, integers, decimals, and emails.

### 3. Stateful Sequences (`on_exhausted`)
When `mock.responses` has $N$ entries and is called $>N$ times:
- **`repeat_last`** *(default)* — Repeats the final entry forever (`[A, B]` → `A, B, B, ...`).
- **`cycle`** — Wraps modulo $N$ (`[A, B]` → `A, B, A, B, ...`).
- **`error`** — Fails loudly with `"Mock responses exhausted for step '<name>' after N calls"`, triggering `on_failure`.

### 4. Chaos `behavior` Evaluation Order
On every mock call, `VuWorker` evaluates `mock.behavior` in this exact sequence:
1. **`latency`** — Fixed string (`25ms`, `"${target_delay}"`), `{ distribution: uniform, min, max }`, or `{ distribution: normal, mean, stddev }`.
2. **`timeout_rate`** — Probability (`0.0–1.0`) of returning `"Mock simulated timeout"` immediately.
3. **`error_rate`** — Probability (`0.0–1.0`) of returning `mock.behavior.error_response` (defaults to HTTP `500` if omitted).
4. **`responses` / `response`** — Normal synthetic response (HTTP `status`/`headers`/`body`, Postgres `rows`, Kafka `message` + `delay`, or gRPC/LDAP `body` with `status: 0`).
   - **Critical Protocol Status Rule:** `http`/`https` mocks treat `status < 400` as success (default `200`), whereas **`grpc` and `ldap` mocks require `status: 0`** (`OK` / `Success`). Setting `status: 200` on a `grpc` mock fails with `"gRPC Error 200"`!

### 5. Notes on Contract Schemas & Built-In Simulator
- **`mock.request_schema` & `mock.response_schema`:** Parsed and strictly validated as Draft-07 schema metadata today; pair them with `validate:` rules or a Rhai validator step (Recipe `4.8`) when you want runtime assertion failure on schema drift.
- **Built-In HTTP Simulator (`:8081`):** When `atlasuri server` is running, external services can also call `http://localhost:8081/<path>` (passing `X-Atlasuri-Run-Id` if multiple active plans match) to receive the `mock.response` defined in your submitted plan.

---

## Layer 1 — Hybrid `mock_strategy: auto`

### Recipe 4.1: Combining Offline Mocked Gateways with Live Services
- **Status:** `Verified`
- **Recipe File:** [`01_mock_strategy_hybrid_auto.yaml`](../../cookbook/recipes/04_mocking_chaos/01_mock_strategy_hybrid_auto.yaml)

```yaml
test: cookbook.mock.hybrid_auto_strategy
description: "Layer 1: mock_strategy: auto combining a mocked unbuilt service with a real downstream HTTP service"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: authorize_payment_mock
    protocol: http
    endpoint: https://payments.internal.example/authorize
    method: POST
    body:
      amount: 89.50
      currency: USD
    mock:
      response:
        status: 201
        headers:
          x-mock-call: "${$mock.call_count}"
        body:
          authCode: "${$faker.uuid()}"
          echoAmount: "${$request.body.amount}"
    extract:
      auth_code: json.authCode
      mock_call: header.x-mock-call
    validate:
      - response.status == 201
      - json.authCode exists

  - name: record_order_live
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      authCode: "${auth_code}"
      amount: 89.50
    extract:
      recorded_auth: json.json.authCode
    validate:
      - response.status == 200
      - json.json.authCode == "${auth_code}"
```

---

## Layer 2 — Dynamic `$request.body.*` Echo & `$mock.call_count`

### Recipe 4.2: Echoing Nested Request Fields & Call Counters Across Loops
- **Status:** `Verified`
- **Recipe File:** [`02_dynamic_request_echo_and_call_count.yaml`](../../cookbook/recipes/04_mocking_chaos/02_dynamic_request_echo_and_call_count.yaml)

```yaml
test: cookbook.mock.dynamic_request_echo
description: "Layer 2: Offline mock echoing nested $request.body fields and tracking $mock.call_count across loops"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: init_calls
    protocol: script
    script: |
      typed.seen_counts = [];

  - name: loop_dynamic_mock
    loop:
      count: 3
    do:
      - name: place_order_mock
        protocol: http
        endpoint: https://orders.internal.example/v1/orders
        method: POST
        body:
          customer:
            id: cust-42
          items:
            - sku: SKU-A
              qty: 2
        mock:
          response:
            status: 201
            latency: 10ms
            headers:
              x-attempt: "${$mock.call_count}"
            body:
              customerId: "${$request.body.customer.id}"
              firstSku: "${$request.body.items.0.sku}"
              orderId: "${$faker.uuid()}"
              callNumber: "${$mock.call_count}"
        extract:
          call_num: json.callNumber
          echo_cust: json.customerId
          echo_sku: json.firstSku
        validate:
          - response.status == 201
          - json.customerId == "cust-42"
          - json.firstSku == "SKU-A"

      - name: record_call_count
        protocol: script
        script: |
          let arr = typed.seen_counts;
          arr.push(as_int(context.call_num));
          typed.seen_counts = arr;

  - name: assert_call_progression
    protocol: script
    script: |
      let c = typed.seen_counts;
      if c.len() != 3 || c[0] != 1 || c[1] != 2 || c[2] != 3 {
        throw "Unexpected call progression: " + as_str(c);
      }
      typed.dynamic_mock_ok = true;
```

---

## Layer 3 — Stateful Mock Sequences (`repeat_last`, `cycle`, `error`)

### Recipe 4.3: All Three `on_exhausted` Sequence Behaviors
- **Status:** `Verified`
- **Recipe File:** [`03_stateful_sequences_repeat_cycle_error.yaml`](../../cookbook/recipes/04_mocking_chaos/03_stateful_sequences_repeat_cycle_error.yaml)

```yaml
test: cookbook.mock.stateful_exhaustion_modes
description: "Layer 3: Exercise all three stateful mock.on_exhausted modes — repeat_last, cycle, and error"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: init_seq
    protocol: script
    script: |
      typed.repeat_seen = [];
      typed.cycle_seen = [];

  - name: repeat_last_loop
    loop:
      count: 3
    do:
      - name: probe_repeat
        protocol: http
        endpoint: https://jobs.internal.example/repeat
        method: GET
        mock:
          responses:
            - status: 200
              body:
                state: initializing
            - status: 200
              body:
                state: ready
          on_exhausted: repeat_last
        extract:
          rep_state: json.state
      - name: push_repeat
        protocol: script
        script: |
          let arr = typed.repeat_seen;
          arr.push(context.rep_state);
          typed.repeat_seen = arr;

  - name: cycle_loop
    loop:
      count: 4
    do:
      - name: probe_cycle
        protocol: http
        endpoint: https://endpoints.internal.example/cycle
        method: GET
        mock:
          responses:
            - status: 200
              body:
                node: primary
            - status: 200
              body:
                node: secondary
          on_exhausted: cycle
        extract:
          cyc_state: json.node
      - name: push_cycle
        protocol: script
        script: |
          let arr = typed.cycle_seen;
          arr.push(context.cyc_state);
          typed.cycle_seen = arr;

  - name: quota_exhausted_probe
    protocol: http
    endpoint: https://quota.internal.example/limited
    method: GET
    retry:
      max_attempts: 2
      delay: 10ms
      retry_on:
        - 503
    mock:
      responses:
        - status: 503
          body:
            err: retry
      on_exhausted: error
    on_failure: handle_exhausted_mock

  - name: handle_exhausted_mock
    protocol: script
    script: |
      let r = typed.repeat_seen;
      let c = typed.cycle_seen;
      if r.len() != 3 || r[0] != "initializing" || r[1] != "ready" || r[2] != "ready" {
        throw "Unexpected repeat_last sequence: " + as_str(r);
      }
      if c.len() != 4 || c[0] != "primary" || c[1] != "secondary" || c[2] != "primary" || c[3] != "secondary" {
        throw "Unexpected cycle sequence: " + as_str(c);
      }
      typed.exhaustion_modes_verified = true;
```

---

## Layer 4 — Chaos `error_rate` & Retry Resilience

### Recipe 4.4: Deterministic Circuit-Breaker Fallback + 20% Flaky Retry Loop
- **Status:** `Verified`
- **Recipe File:** [`04_chaos_error_rate_and_retry_resilience.yaml`](../../cookbook/recipes/04_mocking_chaos/04_chaos_error_rate_and_retry_resilience.yaml)

```yaml
test: cookbook.mock.chaos_error_retry
description: "Layer 4: Chaos error_rate injection (100% circuit-breaker fallback + 20% probabilistic retry recovery)"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: deterministic_503_chaos
    protocol: http
    endpoint: https://payments.internal.example/charge
    method: POST
    retry:
      max_attempts: 2
      delay: 20ms
      retry_on:
        - 503
    mock:
      behavior:
        error_rate: 1.0
        error_response:
          status: 503
          headers:
            Retry-After: "1"
          body:
            code: UPSTREAM_OVERLOADED
      response:
        status: 200
        body:
          ok: true
    on_failure: circuit_breaker_fallback

  - name: circuit_breaker_fallback
    protocol: http
    endpoint: https://cache.internal.example/fallback
    method: GET
    mock:
      response:
        status: 200
        body:
          mode: degraded_cache
          ok: true
    extract:
      fallback_mode: json.mode
    validate:
      - response.status == 200
      - json.mode == "degraded_cache"

  - name: probabilistic_chaos_recovery
    loop:
      count: 6
    do:
      - name: flaky_gateway
        protocol: http
        endpoint: https://flaky.internal.example/api
        method: GET
        retry:
          max_attempts: 6
          delay: 5ms
          retry_on:
            - 503
        mock:
          behavior:
            error_rate: 0.2
            error_response:
              status: 503
              body:
                err: flaky
          response:
            status: 200
            body:
              ok: true
        validate:
          - response.status == 200
        track_metric:
          name: chaos_recovered
          value: "response.status == 200"
```

---

## Layer 5 — Chaos `timeout_rate` Fault Injection

### Recipe 4.5: Simulating Upstream Timeouts & Recovering Cleanly
- **Status:** `Verified`
- **Recipe File:** [`05_chaos_timeout_rate_and_recovery.yaml`](../../cookbook/recipes/04_mocking_chaos/05_chaos_timeout_rate_and_recovery.yaml)

```yaml
test: cookbook.mock.chaos_timeout_recovery
description: "Layer 5: Simulated timeout_rate chaos fault injection with retry exhaustion and recovery"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: simulated_timeout_chaos
    protocol: http
    endpoint: https://slow.internal.example/ping
    method: GET
    retry:
      max_attempts: 2
      delay: 20ms
    mock:
      behavior:
        timeout_rate: 1.0
      response:
        status: 200
        body:
          ok: true
    on_failure: timeout_fallback

  - name: timeout_fallback
    protocol: script
    script: |
      typed.timeout_chaos_recovered = true;
```

---

## Layer 6 — Statistical Latency Distributions

### Recipe 4.6: Fixed, Interpolated, Uniform & Normal Mock Latency
- **Status:** `Verified`
- **Recipe File:** [`06_latency_distributions_fixed_uniform_normal.yaml`](../../cookbook/recipes/04_mocking_chaos/06_latency_distributions_fixed_uniform_normal.yaml)

```yaml
test: cookbook.mock.latency_distributions
description: "Layer 6: Exercise fixed, interpolated, uniform, and normal mock latency distributions"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_latency
    protocol: script
    script: |
      context.target_delay = "20ms";

  - name: fixed_latency_mock
    protocol: http
    endpoint: https://svc.internal.example/fixed
    method: GET
    mock:
      behavior:
        latency: 25ms
      response:
        status: 200
        body:
          mode: fixed
    validate:
      - response.status == 200

  - name: interpolated_latency_mock
    protocol: http
    endpoint: https://svc.internal.example/interp
    method: GET
    mock:
      behavior:
        latency: "${target_delay}"
      response:
        status: 200
        body:
          mode: interpolated
    validate:
      - response.status == 200

  - name: uniform_latency_mock
    protocol: http
    endpoint: https://svc.internal.example/uniform
    method: GET
    mock:
      behavior:
        latency:
          distribution: uniform
          min: 15ms
          max: 35ms
      response:
        status: 200
        body:
          mode: uniform
    validate:
      - response.status == 200

  - name: normal_latency_mock
    loop:
      count: 3
    do:
      - name: sample_normal_latency
        protocol: http
        endpoint: https://svc.internal.example/normal
        method: GET
        mock:
          behavior:
            latency:
              distribution: normal
              mean: 20ms
              stddev: 4ms
          response:
            status: 200
            body:
              mode: normal
        validate:
          - response.status == 200
```

---

## Layer 7 — Multi-Protocol Offline CDC Simulation

### Recipe 4.7: Chaining HTTP → Postgres `rows` → Kafka `message` → gRPC `body` Offline
- **Status:** `Verified`
- **Recipe File:** [`07_multi_protocol_offline_cdc_simulation.yaml`](../../cookbook/recipes/04_mocking_chaos/07_multi_protocol_offline_cdc_simulation.yaml)

```yaml
test: cookbook.mock.multi_protocol_cdc
description: "Layer 7: End-to-end offline multi-protocol CDC simulation (HTTP -> Postgres rows -> Kafka message -> gRPC)"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: create_order_http
    protocol: http
    endpoint: https://orders.internal.example/api/orders
    method: POST
    body:
      sku: SKU-100
      amount: 199.99
    mock:
      response:
        status: 201
        body:
          orderId: "${$faker.uuid()}"
          amount: 199.99
    extract:
      order_id: json.orderId
    validate:
      - response.status == 201

  - name: verify_order_postgres
    protocol: postgres
    connection: postgres://mock-db/orders
    query: "SELECT id, status FROM orders WHERE id = '${order_id}'"
    mock:
      response:
        rows:
          - id: "${order_id}"
            status: PENDING
            amount: 199.99
    extract:
      db_status: json.rows.0.status
      db_row_count: json.row_count
    validate:
      - json.row_count == 1
      - json.rows.0.status == "PENDING"

  - name: observe_cdc_kafka
    protocol: kafka
    topic: orders.cdc
    mode: observe
    mock:
      response:
        delay: 20ms
        message:
          op: INSERT
          table: orders
          order_id: "${order_id}"
          status: PENDING
    extract:
      cdc_op: json.op
    validate:
      - json.op == "INSERT"
      - json.order_id == "${order_id}"

  - name: reserve_inventory_grpc
    protocol: grpc
    service: inventory.InventoryService/Reserve
    message:
      order_id: "${order_id}"
      qty: 1
    mock:
      response:
        status: 0
        body:
          reserved: true
          order_id: "${order_id}"
    extract:
      grpc_reserved: json.reserved
    validate:
      - response.status == 0
      - json.reserved == true

  - name: verify_offline_cdc_chain
    protocol: script
    script: |
      if context.db_status != "PENDING" || context.cdc_op != "INSERT" || !as_bool(typed.grpc_reserved) {
        throw "Multi-protocol CDC verification failed";
      }
      typed.cdc_simulation_ok = true;
```

---

## Layer 8 — Contract Schemas & Runtime Enforcement

### Recipe 4.8: Declaring `request_schema` / `response_schema` + Rhai Assertions
- **Status:** `Verified`
- **Recipe File:** [`08_contract_schemas_and_runtime_enforcement.yaml`](../../cookbook/recipes/04_mocking_chaos/08_contract_schemas_and_runtime_enforcement.yaml)

```yaml
test: cookbook.mock.contract_schemas
description: "Layer 8: Declarative JSON Schema request_schema/response_schema contracts paired with Rhai runtime contract checks"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: create_invoice_with_contracts
    protocol: http
    endpoint: https://billing.internal.example/api/v1/invoices
    method: POST
    body:
      customerId: cust-88
      totalCents: 4500
    mock:
      request_schema:
        type: object
        required:
          - customerId
          - totalCents
        properties:
          customerId:
            type: string
          totalCents:
            type: integer
            minimum: 1
      response_schema:
        type: object
        required:
          - invoiceId
          - status
          - totalCents
        properties:
          invoiceId:
            type: string
          status:
            type: string
            enum:
              - DRAFT
              - ISSUED
              - PAID
          totalCents:
            type: integer
      response:
        status: 201
        body:
          invoiceId: "${$faker.uuid()}"
          status: ISSUED
          totalCents: "${$request.body.totalCents}"
    extract:
      raw_resp: response.body
    validate:
      - response.status == 201
      - json.invoiceId exists
      - json.status in ["DRAFT", "ISSUED", "PAID"]

  - name: enforce_response_contract
    protocol: script
    script: |
      let resp = as_json(context.raw_resp);
      let required = ["invoiceId", "status", "totalCents"];
      for k in required {
        if !(k in resp) {
          throw `Contract violation: missing field '${k}'`;
        }
      }
      if as_int(resp.totalCents) <= 0 {
        throw "Contract violation: totalCents must be positive";
      }
      let allowed = ["DRAFT", "ISSUED", "PAID"];
      if !(resp.status in allowed) {
        throw `Contract violation: invalid status '${resp.status}'`;
      }
      typed.contract_verified = true;
```

---

## Layer 9 — Multi-VU Chaos Error Budget & SLA Gates

### Recipe 4.9: Sustaining Steady-State Load Under 20% Fault Injection
- **Status:** `Verified`
- **Recipe File:** [`09_chaos_load_sla_error_budget.yaml`](../../cookbook/recipes/04_mocking_chaos/09_chaos_load_sla_error_budget.yaml)

> **Important Telemetry Distinction:** `track_metric` on a step with `retry:` records **one sample per attempt** (measuring raw upstream reliability `raw_attempt_ok ~ 0.80`), whereas `track_metric` on the downstream post-retry step (`finalize_checkout`) measures **end-to-end user-perceived availability** (`checkout_sla_ok == 1.0`).

```yaml
test: cookbook.mock.chaos_load_sla
description: "Layer 9: Multi-VU steady-state load under 20% chaos errors contrasting raw-attempt rate vs post-retry SLA"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 5
  duration: 500ms
  timeout: 15s
  strict_variables: true
  trace_mode: failures_only

scenario:
  - name: resilient_checkout_under_chaos
    protocol: http
    endpoint: https://checkout.internal.example/submit
    method: POST
    retry:
      max_attempts: 6
      backoff: exponential
      delay: 5ms
      retry_on:
        - 503
    mock:
      behavior:
        error_rate: 0.2
        error_response:
          status: 503
          body:
            err: transient
        latency:
          distribution: uniform
          min: 10ms
          max: 20ms
      response:
        status: 200
        body:
          ok: true
    validate:
      - response.status == 200
    track_metric:
      name: raw_attempt_ok
      value: "response.status == 200"

  - name: finalize_checkout
    protocol: http
    endpoint: https://checkout.internal.example/confirm
    method: POST
    mock:
      response:
        status: 200
        body:
          confirmed: true
    validate:
      - response.status == 200
    track_metric:
      name: checkout_sla_ok
      value: "response.status == 200"

  - name: pace
    delay: 50ms

validation:
  business_rules:
    - name: checkout_sla_rate
      operator: ">="
      threshold: 0.95
      actual: "metrics.checkout_sla_ok"
    - name: raw_attempt_floor
      operator: ">="
      threshold: 0.50
      actual: "metrics.raw_attempt_ok"
    - name: chaos_p95_latency
      operator: "<="
      threshold: 1000.0
      actual: "metrics.p95_latency_ms"
```

---

## Layer 10 — Pre-Implementation Saga Compensation

### Recipe 4.10: Payment `402` Failure Rolling Back Inventory & Publishing Kafka Event
- **Status:** `Verified`
- **Recipe File:** [`10_pre_implementation_saga_compensation.yaml`](../../cookbook/recipes/04_mocking_chaos/10_pre_implementation_saga_compensation.yaml)

```yaml
test: cookbook.mock.saga_compensation
description: "Layer 10: Pre-implementation distributed Saga failure triggering inventory release and Kafka cancellation event"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: reserve_inventory
    protocol: http
    endpoint: https://inventory.internal.example/api/inventory/reserve
    method: POST
    body:
      sku: SKU-PRO
      qty: 1
    mock:
      response:
        status: 200
        body:
          reservationId: "${$faker.uuid()}"
          held: true
    extract:
      reservation_id: json.reservationId
    validate:
      - response.status == 200
      - json.held == true

  - name: charge_payment_fails
    protocol: http
    endpoint: https://payments.internal.example/api/payments/charge
    method: POST
    body:
      reservationId: "${reservation_id}"
      amount: 299.00
    mock:
      response:
        status: 402
        body:
          code: INSUFFICIENT_FUNDS
    on_failure: compensate_release_inventory

  - name: confirm_order
    protocol: http
    endpoint: https://orders.internal.example/api/orders/confirm
    method: POST
    mock:
      response:
        status: 200
        body:
          confirmed: true

  - name: compensate_release_inventory
    protocol: http
    endpoint: https://inventory.internal.example/api/inventory/release
    method: POST
    body:
      reservationId: "${reservation_id}"
    mock:
      response:
        status: 200
        body:
          released: true
          reservationId: "${reservation_id}"
    extract:
      released: json.released
    validate:
      - response.status == 200
      - json.released == true

  - name: publish_cancelled_event
    protocol: kafka
    topic: orders.cancelled
    mock:
      response:
        message:
          reservationId: "${reservation_id}"
          reason: PAYMENT_FAILED
    validate:
      - json.reason == "PAYMENT_FAILED"

  - name: verify_saga_compensated
    protocol: script
    script: |
      if !as_bool(typed.released) {
        throw "Expected inventory to be released";
      }
      typed.saga_compensated = true;
```
