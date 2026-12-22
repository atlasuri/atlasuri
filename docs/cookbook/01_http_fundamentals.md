# Chapter 1 — HTTP Fundamentals: From Single GET to Data-Driven Batches & Offline Mocks

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build` (or `atlasuri` installed), optional local `httpbin` on `http://localhost:8082` (Recipe `1.9` runs 100% offline with zero network services).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs)\
> **Data Fixtures:** [`cookbook/data/users.csv`](../../cookbook/data/users.csv) and [`cookbook/data/orders.json`](../../cookbook/data/orders.json)

---

## How to Use This Guide

This chapter builds HTTP testing skills **one layer at a time**:

1. **Layer 1 (`1.1`)** — Send a single `GET`, pass query `params` & `headers`, `extract` fields, and `validate` them.
2. **Layer 2 (`1.2`)** — Chain `POST` requests, persist HTTP cookies across steps, enable `strict_variables: true`, escape literal `$${...}`, and verify automatic secret redaction in traces.
3. **Layer 3 (`1.3`)** — Test intentional `4xx`/`5xx` failures with `expected_status` and `fail_on_http_error: false`.
4. **Layer 4 (`1.4`–`1.7`)** — Feed dynamic data from **CSV** and **JSON** files using `virtual_users: 1` (`sequential` over `duration`) and multi-VU batch modes (`shuffle`, `random`, `sequential`).
5. **Layer 5 (`1.8`)** — Process every row from a declared CSV `data_sources` entry sequentially inside **1 Virtual User** using Rhai (`data_source_rows("users")`, `data_source_len("users")`, `fn process_row(row)`) + `loop` (`over` / `from`), or directly via `loop.from: "${$data_sources.users}"`.
6. **Layer 6 (`1.9`)** — Run completely **offline** with `mock_strategy: required`, dynamic `$faker.*` / `$request.body.*` templates, stateful `mock.responses` polling, and latency simulation.
7. **Layer 7 (`1.10`)** — Execute full CRUD (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, plus `HEAD` and `OPTIONS`; unknown verbs fail loudly with `error_kind: "config"`) and extract response headers (`header.<name>`).
8. **Layer 8 (`1.11`)** — Follow multi-hop `302` redirects and configure selective `retry_on: [502, 503, 504]` vs fast-failing non-retryable `400`.
9. **Layer 9 (`1.12`)** — Validate non-JSON responses (`application/xml`, `text/html`, `204 No Content`, and binary `application/octet-stream`).
10. **Layer 10 (`1.13`)** — Send explicit custom `Content-Type` bodies (`application/x-www-form-urlencoded`, `application/xml`, `text/plain`).
11. **Layer 11 (`1.14`)** — Master `strict_variables: true` diagnostics (defined empty strings pass; unresolved variables fail fast pre-dispatch without wasting retries).
12. **Layer 12 (`1.15`)** — Run multi-VU step `ramp_up` + steady-state `duration` load while proving per-VU cookie jar isolation and gating SLAs via `business_rules`.
13. **Layer 13 (`1.16`)** — Enforce step-level `timeout` cancellation on slow HTTP endpoints and recover via `on_failure`.

### Quick Setup for Local Live Runs

```bash
# 1. Build atlasuri locally
cargo build

# 2. Start a local httpbin target on port 8082 (for Layers 1–5)
podman run -d --name atlasuri-httpbin -p 8082:80 docker.io/kennethreitz/httpbin:latest

# 3. Validate any recipe statically (zero network calls)
./target/debug/atlasuri validate --plan cookbook/recipes/01_http/01_basic_http_get.yaml
```

### Reading and Parsing Output (CLI & REST)

Every recipe can be run locally with `--format json` so both humans (via `jq`) and AI agents can inspect `state`, `summary`, `steps`, `context_before`, and `context_after`:

```bash
./target/debug/atlasuri run \
  --plan cookbook/recipes/01_http/01_basic_http_get.yaml \
  --format json | jq '{
    state,
    passed: .summary.passed_steps,
    failed: .summary.failed_steps,
    avg_ms: .summary.avg_latency_ms,
    extracted: [.results[] | {step: .step_name, status: .status, context_after: .context_after}]
  }'
```

When running against a persistent `atlasuri server`:

```bash
# Submit plan
RUN_ID=$(./target/debug/atlasuri-client run --server http://localhost:8080 --plan cookbook/recipes/01_http/01_basic_http_get.yaml | jq -r '.run_id')

# Inspect aggregated summary + latency percentiles
curl -s "http://localhost:8080/api/v1/tests/runs/${RUN_ID}/summary" | jq

# Inspect every step's context_before, context_after, and redacted request/response traces
curl -s "http://localhost:8080/api/v1/tests/runs/${RUN_ID}/results" | jq
```

---

## Layer 1 — Basic HTTP GET, Params, Extraction & Compound Validation

### Recipe 1.1: Minimal HTTP GET + Extraction + Compound Validation
- **Status:** `Verified`
- **Difficulty:** `Foundational`
- **Features Combined:** `http`, `headers`, `params`, `extract`, `validate` (`&&`, `=~`, `exists`), `trace_mode: full`
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`01_basic_http_get.yaml`](../../cookbook/recipes/01_http/01_basic_http_get.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Goal
Send a single HTTP `GET` request with structured query parameters and headers, extract response fields into `VuContext`, and assert multiple conditions in `validate`.

#### How It Works
- `params:` appends URL-encoded query parameters (`?env=staging&page=1`) cleanly without manual string concatenation.
- `extract:` binds values from `response.status` and parsed JSON (`json.args.env`) into `VuContext`. **Important:** `atlasuri` automatically parses JSON bodies under the `json.*` root — never call `json.parse(...)`.
- `validate:` supports compound boolean logic (`&&`, `||`, `!`), regex matching (`=~ /pattern/`), and key-existence checks (`exists`).

#### Verified eDSL
```yaml
test: cookbook.http.basic_get
description: "Layer 1: Minimal HTTP GET with query params, headers, extraction, and compound validation"
config:
  mode: realtime
  virtual_users: 1
  timeout: 15s
  trace_mode: full

scenario:
  - name: fetch_get_echo
    description: Send a GET request with query parameters and inspect echoed response
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    headers:
      x-client: atlasuri-cookbook
      Accept: application/json
    params:
      env: staging
      page: "1"
    extract:
      http_status: response.status
      echo_env: json.args.env
      echo_page: json.args.page
    validate:
      - response.status == 200 && json.args.env == "staging"
      - json.args.page =~ /^[0-9]+$/
      - json.url exists
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed` (`passed_steps: 1`, `failed_steps: 0`)
- `context_after`: `{"http_status": "200", "echo_env": "staging", "echo_page": "1"}`

#### Agent Notes & Pitfalls
- Quote numeric strings in YAML (`page: "1"`) when you intentionally want a query parameter string; unquoted `1` works too, while `params` converts values for URL encoding.
- The `test` field uses dot-separated segments (`cookbook.http.basic_get`), which `atlasuri` maps into the Admin UI namespace `cookbook/http/basic_get`.

---

## Layer 2 — POST Bodies, Cookie Persistence, Secret Redaction & `strict_variables`

### Recipe 1.2: Multi-Step POST, Cookies, Secret Redaction & Strict Escaping
- **Status:** `Verified`
- **Difficulty:** `Foundational`
- **Features Combined:** `http`, per-VU cookie jar (across 302 redirects), `Authorization` trace redaction, `strict_variables: true`, `$${literal}` escape, cross-step `${var}` interpolation
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Requires $${...} when sending literal brace placeholders`
- **Recipe File:** [`02_http_post_extract_strict_cookies.yaml`](../../cookbook/recipes/01_http/02_http_post_extract_strict_cookies.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Goal
Chain multiple stateful HTTP steps inside a single VU: acquire a cookie via redirect, verify the cookie persists, send an authenticated JSON `POST` containing an escaped literal template string, and reuse an extracted field in a follow-up `GET`.

#### How It Works
- Each VU owns an isolated `ResettableCookieJar`. When `/cookies/set/session_id/tok-9876` returns a `302` with `Set-Cookie`, `reqwest` stores the cookie and automatically sends it on `verify_cookie_persisted`.
- `Authorization` headers (and sensitive JSON keys such as `password`, `token`, `secret`) are automatically masked as `"[REDACTED]"` in persisted `request`/`response` traces (`StepRequestTrace`), even under `trace_mode: full`.
- Enabling `config.strict_variables: true` catches typos like `${echoed_custmer}` **before** sending a network request. If your payload legitimately needs a literal `${...}` string, escape it with `$${...}` (`$${literal_placeholder}` evaluates to `${literal_placeholder}`).

#### Verified eDSL
```yaml
test: cookbook.http.post_extract_strict_cookies
description: "Layer 2: HTTP POST, session cookies across steps, Authorization trace redaction, and strict_variables escaping"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: set_session_cookie
    description: Hit cookie-setting endpoint (302 redirect followed automatically with cookie jar)
    protocol: http
    endpoint: http://localhost:8082/cookies/set/session_id/tok-9876
    method: GET
    validate:
      - response.status == 200
      - json.cookies.session_id == "tok-9876"

  - name: verify_cookie_persisted
    description: Verify cookie jar persists session_id on subsequent request
    protocol: http
    endpoint: http://localhost:8082/cookies
    method: GET
    extract:
      session_cookie: json.cookies.session_id
    validate:
      - response.status == 200
      - json.cookies.session_id == "tok-9876"

  - name: create_order_post
    description: Send JSON POST with Bearer token (redacted in trace) and escaped literal placeholder
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    headers:
      Authorization: Bearer super-secret-token-123
    body:
      customer: alice
      sessionId: "${session_cookie}"
      amount: 149.99
      template: "$${literal_placeholder}"
    extract:
      echoed_customer: json.json.customer
      echoed_session: json.json.sessionId
      echoed_template: json.json.template
    validate:
      - response.status == 200
      - json.json.customer == "alice"
      - json.json.sessionId == "tok-9876"
      - json.json.amount == 149.99

  - name: followup_with_extracted_var
    description: Use value extracted from POST response in a follow-up GET query param
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      customer: "${echoed_customer}"
    validate:
      - response.status == 200
      - json.args.customer == "alice"
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed` (`passed_steps: 4`, `failed_steps: 0`)
- `verify_cookie_persisted.context_after.session_cookie`: `"[REDACTED]"` (any variable key containing `password`, `secret`, `token`, `authorization`, `api_key`, `api-key`, or `cookie` is masked in persisted telemetry, while its real value `"tok-9876"` still flows live into `create_order_post` as shown by `echoed_session: "tok-9876"`)
- `create_order_post.request.headers.authorization`: `"[REDACTED]"`
- `create_order_post.context_after.echoed_template`: `"${literal_placeholder}"`

---

## Layer 3 — Testing Intentional 4xx / 5xx Errors

### Recipe 1.3: Expected Non-2xx HTTP Error Handling
- **Status:** `Verified`
- **Difficulty:** `Foundational`
- **Features Combined:** `http`, `expected_status` (scalar & list), `fail_on_http_error: false`, 4xx `extract` + compound `validate`
- **Execution Mode:** `Mixed (live :8082 + mock_strategy: auto)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`03_http_expected_4xx_error.yaml`](../../cookbook/recipes/01_http/03_http_expected_4xx_error.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Goal
Validate negative API cases (such as `404 Not Found` or `422 Unprocessable Entity`) without having `atlasuri` treat HTTP `>= 400` as a test failure, while still extracting and asserting fields from the error JSON body.

#### How It Works
- By default (`fail_on_http_error: true`), any HTTP status `>= 400` marks the step as `Failed`.
- Setting `expected_status: 404` or `expected_status: [400, 422]` (or `fail_on_http_error: false`) tells `VuWorker` that those non-2xx statuses are acceptable, and `extract` **always** runs on 4xx/5xx JSON payloads before `validate`.

#### Verified eDSL
```yaml
test: cookbook.http.expected_4xx_error
description: "Layer 3: Intentional non-2xx HTTP status validation and 4xx payload extraction"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 15s
  trace_mode: full

scenario:
  - name: live_not_found
    description: Verify live HTTP 404 is treated as success when listed in expected_status
    protocol: http
    endpoint: http://localhost:8082/status/404
    method: GET
    expected_status: 404
    extract:
      not_found_status: response.status
    validate:
      - response.status == 404

  - name: mocked_validation_error
    description: Allow 400 or 422 via expected_status list + fail_on_http_error false and assert error body
    protocol: http
    endpoint: http://localhost:8082/api/v1/orders
    method: POST
    fail_on_http_error: false
    expected_status:
      - 400
      - 422
    body:
      sku: SKU-100
      qty: -5
    mock:
      response:
        status: 422
        body:
          errorCode: INVALID_QUANTITY
          field: qty
          retryable: false
    extract:
      error_status: response.status
      error_code: json.errorCode
      error_field: json.field
    validate:
      - response.status in [400, 422] && json.errorCode == "INVALID_QUANTITY"
      - "!json.retryable && json.field == \"qty\""
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed` (`passed_steps: 2`, `failed_steps: 0`)
- `live_not_found.context_after.not_found_status`: `"404"`
- `mocked_validation_error.context_after.error_code`: `"INVALID_QUANTITY"`

---

## Layer 4 — Dynamic Inputs from CSV & JSON (`sequential`, `shuffle`, `random`)

### Understanding `data_sources` Sampling Options Today

Before choosing a pattern, understand how `DataSourceRegistry` seeds rows into `VuContext`:

1. Each VU iteration draws **one row** from each configured `data_sources` entry before Step 1 runs, seeding both `${source.column}` and `${source}` (the full JSON object).
2. **`sampling: sequential`** — Deterministic round-robin cursor across rows (`row 0`, `row 1`, ..., wrapping at EOF).
   - **1 VU + `config.duration`:** Runs one VU sequentially through row 0, row 1, row 2... until `duration` expires (Recipe `1.4`).
   - **N VUs (no `duration`):** Runs N concurrent VUs once, giving VU 0 row 0, VU 1 row 1, etc. (Recipe `1.7`).
3. **`sampling: shuffle`** — Shuffled deck without replacement across all rows before reshuffling. If `users.csv` has 5 rows and you launch `virtual_users: 5` (single-shot), **every row is processed exactly once in randomized order** (Recipe `1.5`).
4. **`sampling: random`** — Uniform random selection with replacement on each VU iteration (Recipe `1.6`).

> **Single-VU Exact CSV Batch Iteration:** Native `until_eof` / `config.iterations` exhaustion mode is tracked on the roadmap (Backlog #21) and not yet implemented for outer VU loops. However, if you want **1 Virtual User** to process every row of a declared `csv`, `json`, or `database` `data_sources` entry sequentially once and stop deterministically, use **Layer 5 (Recipe `1.8`)** with `data_source_rows("users")` inside Rhai (or directly `loop: { over: user, from: "${$data_sources.users}" }`)! Rhai scripts remain filesystem-sandboxed and read only declared `data_sources` via `data_source_rows("<name>")` and `data_source_len("<name>")`.

---

### Recipe 1.4: Single VU Sequentially Consuming CSV Rows (`duration` + `sequential`)
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `data_sources` (`csv`), `sampling: sequential`, `virtual_users: 1`, `duration`, `delay`, `strict_variables: true`
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`04_http_csv_single_vu_sequential.yaml`](../../cookbook/recipes/01_http/04_http_csv_single_vu_sequential.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Verified eDSL
```yaml
test: cookbook.http.csv_single_vu_sequential
description: "Layer 4a: Single Virtual User sequentially pulling rows from a CSV file across a duration window"
config:
  mode: realtime
  virtual_users: 1
  duration: 600ms
  timeout: 15s
  strict_variables: true
  trace_mode: full

data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: sequential

scenario:
  - name: submit_csv_user
    description: Send the next sequential CSV user row over HTTP POST
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      user_id: "${users.user_id}"
      username: "${users.username}"
      email: "${users.email}"
      tier: "${users.tier}"
      region: "${users.region}"
    extract:
      processed_user_id: json.json.user_id
      processed_username: json.json.username
    validate:
      - response.status == 200 && json.json.user_id =~ /^u-10[1-5]$/
      - json.json.email contains "@example.com"

  - name: pace_iterations
    description: Brief non-blocking pause between iterations
    delay: 100ms
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed`
- Iteration 0 processes `u-101` (`alice`), Iteration 1 processes `u-102` (`bob`), continuing sequentially until `600ms` expires, where any in-flight `delay` stops cleanly without failing the run.

---

### Recipe 1.5: Parallel Batch Processing Every CSV Row (`sampling: shuffle`)
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `data_sources` (`csv`), `sampling: shuffle`, `virtual_users: 5`, `strict_variables: true`
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`05_http_csv_batch_shuffle.yaml`](../../cookbook/recipes/01_http/05_http_csv_batch_shuffle.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Verified eDSL
```yaml
test: cookbook.http.csv_batch_shuffle
description: "Layer 4b: Parallel VU batch consuming every CSV row without replacement via sampling: shuffle"
config:
  mode: realtime
  virtual_users: 5
  timeout: 20s
  strict_variables: true
  trace_mode: full

data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: shuffle

scenario:
  - name: process_shuffled_user
    description: Each VU draws one unique shuffled row from users.csv and posts it
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      user_id: "${users.user_id}"
      username: "${users.username}"
      email: "${users.email}"
      tier: "${users.tier}"
    extract:
      echo_user_id: json.json.user_id
      echo_username: json.json.username
    validate:
      - response.status == 200
      - json.json.user_id =~ /^u-10[1-5]$/
      - json.json.email contains "@example.com"
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed` (`passed_steps: 5`, `failed_steps: 0`)
- All 5 distinct `user_id` values (`u-101` through `u-105`) are processed exactly once across the 5 VUs in randomized deck order.

---

### Recipe 1.6: Batch CSV Sampling with Replacement (`sampling: random`)
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `data_sources` (`csv`), `sampling: random`, `virtual_users: 5`
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`05b_http_csv_batch_random.yaml`](../../cookbook/recipes/01_http/05b_http_csv_batch_random.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Verified eDSL
```yaml
test: cookbook.http.csv_batch_random
description: "Layer 4c: Parallel VU batch sampling CSV rows with replacement via sampling: random"
config:
  mode: realtime
  virtual_users: 5
  timeout: 20s
  strict_variables: true
  trace_mode: full

data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: random

scenario:
  - name: process_random_user
    description: Each VU draws a random row (with replacement) from users.csv and posts it
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      user_id: "${users.user_id}"
      username: "${users.username}"
      email: "${users.email}"
    extract:
      echo_user_id: json.json.user_id
      echo_username: json.json.username
    validate:
      - response.status == 200
      - json.json.user_id =~ /^u-10[1-5]$/
      - json.json.email contains "@example.com"
```

---

### Recipe 1.7: JSON Array Feed with Lossless Typed Numbers (`source: json`)
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `data_sources` (`json`), native numeric interpolation (`qty`, `amount`), `sampling: sequential`
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`05c_http_json_feed_sequential.yaml`](../../cookbook/recipes/01_http/05c_http_json_feed_sequential.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### How It Works
Unlike CSV (where fields arrive as strings), `source: json` preserves native JSON types (`qty: 1`, `amount: 1299.50`). When a JSON body value is a standalone `"${orders.qty}"` expression, `atlasuri` emits a JSON number rather than a quoted string — enabling numeric assertions such as `json.json.qty >= 1`.

#### Verified eDSL
```yaml
test: cookbook.http.json_feed_sequential
description: "Layer 4d: Typed JSON array data_source feeding 4 VUs sequentially"
config:
  mode: realtime
  virtual_users: 4
  timeout: 20s
  strict_variables: true
  trace_mode: full

data_sources:
  - name: orders
    source: json
    path: cookbook/data/orders.json
    sampling: sequential

scenario:
  - name: submit_json_order
    description: Submit typed JSON fields (qty integer, amount float) from orders.json
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      order_id: "${orders.order_id}"
      sku: "${orders.sku}"
      qty: "${orders.qty}"
      amount: "${orders.amount}"
    extract:
      echo_order_id: json.json.order_id
      echo_sku: json.json.sku
      echo_qty: json.json.qty
    validate:
      - response.status == 200
      - json.json.order_id =~ /^ord-50[1-4]$/
      - json.json.qty >= 1
      - json.json.amount > 0
```

---

## Layer 5 — Single-VU CSV-Seeded Array Loop via Rhai Script

### Recipe 1.8: Deterministic Single-VU Batch Loop Seeded from CSV via Rhai
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `data_sources` (`csv`), `protocol: script` (`data_source_rows`, `data_source_len`, `fn process_row(row)`), `loop: { over, from }`, `do` subgraph, HTTP per-item extraction & counter verification
- **Execution Mode:** `Local Simulator / httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`06_http_script_array_loop_single_vu.yaml`](../../cookbook/recipes/01_http/06_http_script_array_loop_single_vu.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Goal
Read all rows from a declared CSV `data_sources` entry (`users.csv`) inside **one** Virtual User, transform/enrich each row using a Rhai helper function (`fn process_row(row)`), iterate sequentially over the resulting list with `loop: { over, from }`, send each enriched row over HTTP, and assert the processed count matches `data_source_len("users")`.

#### How It Works
- `data_sources` loads `cookbook/data/users.csv` once before VU launch without granting Rhai raw filesystem access.
- `seed_batch_from_csv` calls `data_source_rows("users")` to obtain a `rhai::Array` of row maps, invokes `process_row(row)` to attach `row.label` (e.g., `"erin (enterprise)"`), and saves `typed.batch_users` plus `typed.expected_total = data_source_len("users")`.
- `process_each_user` iterates strictly once per row inside VU 0 via `loop: { over: user, from: "${$context.batch_users}" }`. *(Tip: if you do not need custom Rhai row transformation, you can loop directly without any script using `from: "${$data_sources.users}"`.)*
- `verify_batch_total` asserts all rows completed (`processed_count == expected_total`).

#### Verified eDSL
```yaml
test: cookbook.http.script_array_loop_single_vu
description: "Layer 5: Single VU seeding and transforming rows from a CSV data_source in Rhai, then iterating deterministically via loop over/from"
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
  - name: seed_batch_from_csv
    description: Read all rows from the declared CSV data_source in Rhai, enrich each row with a helper function, and store in typed context
    protocol: script
    script: |
      fn process_row(row) {
        return `${row.username} (${row.tier})`;
      }

      let rows = data_source_rows("users");
      let batch = [];
      for row in rows {
        row.label = process_row(row);
        batch.push(row);
      }

      typed.batch_users = batch;
      typed.expected_total = data_source_len("users");
      typed.processed_count = 0;

  - name: process_each_user
    description: Iterate over every enriched CSV row sequentially inside one Virtual User
    loop:
      over: user
      from: "${$context.batch_users}"
    do:
      - name: call_http
        protocol: http
        endpoint: http://localhost:8082/post
        method: POST
        headers:
          x-user-id: "${user.user_id}"
        body:
          user_id: "${user.user_id}"
          username: "${user.username}"
          email: "${user.email}"
          label: "${user.label}"
        extract:
          echo_user_id: json.json.user_id
          echo_label: json.json.label
        validate:
          - response.status == 200
          - json.json.user_id == "${user.user_id}"
          - json.json.label == "${user.label}"

      - name: increment_counter
        protocol: script
        script: |
          typed.processed_count = as_int(typed.processed_count) + 1;
          context.last_user_id = context.echo_user_id;
          context.last_label = context.echo_label;

  - name: verify_batch_total
    description: Assert every row from users.csv was processed exactly once
    protocol: script
    script: |
      let actual = as_int(typed.processed_count);
      let expected = as_int(typed.expected_total);
      if actual != expected {
        throw `Expected ${expected} processed rows, got ${actual}`;
      }
      typed.batch_verified = true;
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed` (`passed_steps: 12`, `failed_steps: 0`: `1` seed + `5 * 2` loop steps + `1` verify)
- `call_http` executes 5 times sequentially for `u-101` through `u-105`.
- `verify_batch_total.context_after`: `processed_count: "5"`, `expected_total: "5"`, `last_user_id: "u-105"`, `last_label: "erin (enterprise)"`, `batch_verified: "true"`.

---

## Layer 6 — Fully Offline Step-Level Mocking

### Recipe 1.9: Offline HTTP Flow with Dynamic Mocks, Stateful Polling & Latency Simulation
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `mock_strategy: required`, `$faker.uuid()`, `$request.body.*`, `mock.responses` + `on_exhausted: repeat_last`, `poll` / `until`, `mock.behavior.latency`, pure `script` mock exemption
- **Execution Mode:** `Offline (mock_strategy: required)` — **runs anywhere with zero containers or network**
- **Strict Variables:** `Compatible`
- **Recipe File:** [`07_http_offline_mocking.yaml`](../../cookbook/recipes/01_http/07_http_offline_mocking.yaml)
- **Verification Test:** `tests/cookbook_test.rs::cookbook_chapter_01_recipes_execute_and_assert`

#### Goal
Validate an entire multi-step API flow (session creation → asynchronous job polling → latency-simulated audit logging → script summary) completely offline before backend services exist.

#### How It Works
- `mock_strategy: required` guarantees **no real network traffic leaves the runner**; any protocol step without a `mock:` block fails immediately, while pure `protocol: script` steps remain exempt.
- `poll_job_mock` combines `poll` (`interval: 100ms`, `within: 2s`, `max_attempts: 5`, `until`) with stateful `mock.responses`: attempt 1 receives `202 pending`, attempt 2 receives `200 completed` and satisfies `until`.
- `mock.behavior.latency: 20ms` accepts either a fixed duration string (`"20ms"`) or a distribution object (`{ distribution: normal | uniform, ... }`).

#### Verified eDSL
```yaml
test: cookbook.http.offline_mocking
description: "Layer 6: Fully offline step-level mocking (dynamic $faker/$request, stateful poll sequence, latency behavior, script exemption)"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: create_session_mock
    description: Mock POST response echoing request body and generating UUID token
    protocol: http
    endpoint: https://auth.internal.example/api/sessions
    method: POST
    body:
      user: alice
    mock:
      response:
        status: 201
        body:
          sessionToken: "${$faker.uuid()}"
          user: "${$request.body.user}"
    extract:
      session_token: json.sessionToken
      session_user: json.user
    validate:
      - response.status == 201
      - json.user == "alice"
      - json.sessionToken exists

  - name: poll_job_mock
    description: Bounded poll driving a stateful mock sequence from 202 pending to 200 completed
    protocol: http
    endpoint: https://jobs.internal.example/api/jobs/42
    method: GET
    headers:
      Authorization: "Bearer ${session_token}"
    poll:
      interval: 100ms
      within: 2s
      max_attempts: 5
      until:
        - response.status == 200 && json.state == "completed"
    mock:
      responses:
        - status: 202
          body:
            state: pending
            progress: 50
        - status: 200
          body:
            state: completed
            progress: 100
            result: job-ok-42
      on_exhausted: repeat_last
    extract:
      job_state: json.state
      job_result: json.result
    validate:
      - response.status == 200 && json.result == "job-ok-42"

  - name: latency_behavior_mock
    description: Simulate deterministic downstream latency under mock.behavior
    protocol: http
    endpoint: https://audit.internal.example/api/events
    method: POST
    body:
      jobResult: "${job_result}"
    mock:
      behavior:
        latency: 20ms
      response:
        status: 200
        body:
          recorded: true
          jobResult: "${$request.body.jobResult}"
    extract:
      audit_recorded: json.recorded
    validate:
      - response.status == 200 && json.recorded == true

  - name: summarize_offline_run
    description: Pure script step is exempt from mock_strategy required
    protocol: script
    script: |
      if !as_bool(typed.audit_recorded) {
        throw "Expected audit_recorded to be true";
      }
      context.offline_summary = context.session_user + ":" + context.job_result;
```

#### Expected Outcome & Telemetry
- `RunState`: `Completed` (`passed_steps: 4`, `failed_steps: 0`)
- `poll_job_mock.retry_attempt`: `2` (resolved on 2nd poll attempt)
- `latency_behavior_mock.latency_ms`: `>= 20`
- `summarize_offline_run.context_after.offline_summary`: `"alice:job-ok-42"`

---

## Layer 7 — Full CRUD Verbs & Response Header Extraction

### Recipe 1.10: `GET`, `POST`, `PUT`, `PATCH`, `DELETE` + `header.*` Extraction
- **Status:** `Verified`
- **Difficulty:** `Foundational`
- **Features Combined:** `GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `extract: header.<name>`, cross-step correlation headers
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`08_http_full_crud_and_response_headers.yaml`](../../cookbook/recipes/01_http/08_http_full_crud_and_response_headers.yaml)

#### Verified eDSL
```yaml
test: cookbook.http.full_crud_and_headers
description: "Layer 7: Full HTTP CRUD verbs (GET, POST, PUT, PATCH, DELETE) with response header extraction and correlation propagation"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: acquire_request_headers
    description: Fetch dynamic response headers and extract them case-insensitively
    protocol: http
    endpoint: http://localhost:8082/response-headers
    method: GET
    params:
      x-request-id: req-42
      x-ratelimit-remaining: "99"
    extract:
      req_id: header.x-request-id
      rate_remaining: header.x-ratelimit-remaining
    validate:
      - response.status == 200

  - name: create_resource_post
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    headers:
      x-correlation-id: "${req_id}"
    body:
      id: res-1
      name: alpha
    validate:
      - response.status == 200
      - json.json.name == "alpha"

  - name: replace_resource_put
    protocol: http
    endpoint: http://localhost:8082/put
    method: PUT
    headers:
      x-correlation-id: "${req_id}"
    body:
      id: res-1
      name: beta
      version: 2
    validate:
      - response.status == 200
      - json.json.name == "beta"
      - json.json.version == 2

  - name: update_resource_patch
    protocol: http
    endpoint: http://localhost:8082/patch
    method: PATCH
    headers:
      x-correlation-id: "${req_id}"
    body:
      active: true
    validate:
      - response.status == 200
      - json.json.active == true

  - name: delete_resource
    protocol: http
    endpoint: http://localhost:8082/delete
    method: DELETE
    headers:
      x-correlation-id: "${req_id}"
    params:
      id: res-1
    validate:
      - response.status == 200
      - json.args.id == "res-1"
```

---

## Layer 8 — Multi-Hop Redirects & Selective `retry_on` Recovery

### Recipe 1.11: `302` Redirect Chains, `retry_on: [502, 503, 504]` vs Fast-Fail `400`
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** Auto-followed `302` redirects, `retry` (`max_attempts`, `backoff: exponential`, `retry_on`), stateful `mock.responses`, fast-fail `400` → `on_failure`
- **Execution Mode:** `Mixed (Live :8082 + Auto Mocks)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`09_http_redirects_and_retry_on_503.yaml`](../../cookbook/recipes/01_http/09_http_redirects_and_retry_on_503.yaml)

#### How It Works
- `retry_on: [502, 503, 504]` retries only transient server/gateway errors and retryable `ConnectorError` failures (`transport`, `timeout`, `rate_limited`, refreshable `auth`). Deterministic failures (`config`, `tls`, non-refreshable `auth`, `business` script errors, `cancelled`) and non-matching HTTP `400` responses **abort immediately on attempt 1** without wasting backoff retries and route directly to `handle_bad_request` via `on_failure`. Retry backoff sleeps also honor cancellation tokens, circuit-breaker trips, and run deadlines.

#### Verified eDSL
```yaml
test: cookbook.http.redirects_and_retry_503
description: "Layer 8: Multi-hop 302 redirects, selective retry_on [502,503,504] recovery, and fast-fail on non-retryable 400"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: follow_redirect_chain
    description: Follow a 2-hop HTTP 302 redirect chain automatically to /get
    protocol: http
    endpoint: http://localhost:8082/redirect/2
    method: GET
    validate:
      - response.status == 200
      - json.url contains "/get"

  - name: retry_transient_503
    description: Retry transient 503 responses with exponential backoff and succeed on attempt 3
    protocol: http
    endpoint: https://payments.internal.example/charge
    method: GET
    retry:
      max_attempts: 4
      backoff: exponential
      delay: 50ms
      retry_on:
        - 502
        - 503
        - 504
    mock:
      responses:
        - status: 503
          body:
            error: upstream_unavailable
        - status: 503
          body:
            error: upstream_unavailable
        - status: 200
          body:
            settled: true
      on_exhausted: repeat_last
    extract:
      settled: json.settled
    validate:
      - response.status == 200
      - json.settled == true

  - name: non_retryable_400_fast_fail
    description: Verify HTTP 400 is NOT retried when retry_on lists only [503], routing straight to on_failure
    protocol: http
    endpoint: https://payments.internal.example/charge
    method: POST
    retry:
      max_attempts: 4
      delay: 50ms
      retry_on:
        - 503
    mock:
      response:
        status: 400
        body:
          code: BAD_CARD
    on_failure: handle_bad_request

  - name: handle_bad_request
    description: Compensation handler triggered immediately after fast-fail 400
    protocol: script
    script: |
      typed.bad_request_handled = true;
```

---

## Layer 9 — XML, HTML, `204 No Content` & Binary Payloads

### Recipe 1.12: Handling Non-JSON HTTP Responses Safely
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `response.body contains`, HTTP `204`, non-UTF-8 `application/octet-stream` bytes, `header.content-type` & `header.content-length`
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`10_http_xml_html_204_binary.yaml`](../../cookbook/recipes/01_http/10_http_xml_html_204_binary.yaml)

#### Verified eDSL
```yaml
test: cookbook.http.non_json_payloads
description: "Layer 9: Validate XML, HTML, HTTP 204 No Content, and non-UTF-8 binary byte responses"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: fetch_xml
    protocol: http
    endpoint: http://localhost:8082/xml
    method: GET
    extract:
      xml_ct: header.content-type
      xml_body: response.body
    validate:
      - response.status == 200
      - response.body contains "<slideshow"

  - name: fetch_html
    protocol: http
    endpoint: http://localhost:8082/html
    method: GET
    extract:
      html_ct: header.content-type
    validate:
      - response.status == 200
      - response.body contains "<!DOCTYPE html>"

  - name: fetch_204_no_content
    protocol: http
    endpoint: http://localhost:8082/status/204
    method: GET
    validate:
      - response.status == 204

  - name: fetch_binary_bytes
    protocol: http
    endpoint: http://localhost:8082/bytes/32
    method: GET
    extract:
      bin_ct: header.content-type
      bin_len: header.content-length
    validate:
      - response.status == 200

  - name: verify_headers
    protocol: script
    script: |
      if !context.xml_ct.contains("xml") {
        throw "Expected xml Content-Type, got " + context.xml_ct;
      }
      if !context.html_ct.contains("text/html") {
        throw "Expected text/html Content-Type, got " + context.html_ct;
      }
      if !context.bin_ct.contains("octet-stream") || context.bin_len != "32" {
        throw "Unexpected binary headers: " + context.bin_ct + " len=" + context.bin_len;
      }
      typed.non_json_verified = true;
```

---

## Layer 10 — Custom `Content-Type` Bodies (Forms, XML & Text)

### Recipe 1.13: Sending Form URL-Encoded, XML & Plain-Text Payloads
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** Custom `Content-Type` header preservation, string `body` interpolation (`${client_id}`, `${order_id}`), `json.form.*` & `json.data` validation
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`11_http_custom_content_types_forms_xml.yaml`](../../cookbook/recipes/01_http/11_http_custom_content_types_forms_xml.yaml)

#### Verified eDSL
```yaml
test: cookbook.http.custom_content_types
description: "Layer 10: Explicit Content-Type headers for form-urlencoded, XML, and plain-text POST bodies"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_inputs
    protocol: script
    script: |
      context.client_id = "svc-checkout";
      context.order_id = "ord-900";

  - name: post_form_urlencoded
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    headers:
      Content-Type: application/x-www-form-urlencoded
    body: "grant_type=client_credentials&scope=orders.read&client_id=${client_id}"
    extract:
      echo_grant: json.form.grant_type
      echo_client: json.form.client_id
    validate:
      - response.status == 200
      - json.form.grant_type == "client_credentials"
      - json.form.client_id == "svc-checkout"

  - name: post_xml_body
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    headers:
      Content-Type: application/xml
    body: "<order><id>${order_id}</id><qty>2</qty></order>"
    extract:
      echo_xml: json.data
    validate:
      - response.status == 200
      - json.data contains "<id>ord-900</id>"

  - name: post_plain_text
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    headers:
      Content-Type: text/plain
    body: "ping:${order_id}"
    validate:
      - response.status == 200
      - json.data == "ping:ord-900"
```

---

## Layer 11 — Strict Variable Diagnostics & Pre-Dispatch Guard

### Recipe 1.14: Empty Strings vs Unresolved Pre-Dispatch Failure (`strict_variables: true`)
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `strict_variables: true`, defined `""` resolution, pre-dispatch wire blocking (bypasses retries), `on_failure` recovery
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Demonstrates strict failure & recovery`
- **Recipe File:** [`12_http_strict_mode_diagnostics_and_recovery.yaml`](../../cookbook/recipes/01_http/12_http_strict_mode_diagnostics_and_recovery.yaml)

#### How It Works
- Defined variables holding `""` (or JSON `null`) count as **resolved** and pass cleanly.
- Missing keys (`${never_defined_token}`) fail **before any TCP connection opens** (`response: null`), skip configured `retry` attempts (`retry_attempt: 1`), and route straight to `on_failure`.

#### Verified eDSL
```yaml
test: cookbook.http.strict_mode_diagnostics
description: "Layer 11: strict_variables empty-string acceptance vs fail-fast pre-dispatch guard bypassing retries"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_empty_string_var
    protocol: script
    script: |
      context.optional_tag = "";

  - name: empty_var_is_resolved
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      tag: "${optional_tag}"
      ok: "yes"
    validate:
      - response.status == 200
      - json.args.ok == "yes"

  - name: strict_unresolved_guard
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      token: "${never_defined_token}"
    retry:
      max_attempts: 3
      delay: 50ms
    on_failure: recover_strict_failure

  - name: recover_strict_failure
    protocol: script
    script: |
      context.recovered_token = "safe-default-token";
      typed.strict_guard_caught = true;

  - name: post_recovery_call
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      token: "${recovered_token}"
    validate:
      - response.status == 200
      - json.args.token == "safe-default-token"
```

---

## Layer 12 — Multi-VU Load Pacing, Ramp-Up & Cookie Isolation

### Recipe 1.15: Step Ramp-Up + Duration Load with Isolated VU Cookie Jars & Business SLAs
- **Status:** `Verified`
- **Difficulty:** `Advanced`
- **Features Combined:** `virtual_users: 6`, `ramp_up` (`strategy: step`), `duration`, `trace_mode: failures_only`, `data_sources` (`shuffle`), isolated per-VU `ResettableCookieJar`, `track_metric`, `validation.business_rules`
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`13_http_multi_vu_load_ramp_up_and_isolation.yaml`](../../cookbook/recipes/01_http/13_http_multi_vu_load_ramp_up_and_isolation.yaml)

#### Verified eDSL
```yaml
test: cookbook.http.multi_vu_load_ramp_up
description: "Layer 12: Multi-VU step ramp-up + steady-state duration load with isolated per-VU cookies and business SLAs"
config:
  mode: realtime
  virtual_users: 6
  ramp_up:
    strategy: step
    duration: 300ms
    steps: 3
  duration: 600ms
  timeout: 20s
  strict_variables: true
  trace_mode: failures_only

data_sources:
  - name: users
    source: csv
    path: cookbook/data/users.csv
    sampling: shuffle

scenario:
  - name: set_vu_cookie
    protocol: http
    endpoint: "http://localhost:8082/cookies/set/vu_user/${users.username}"
    method: GET
    validate:
      - response.status == 200
      - json.cookies.vu_user == "${users.username}"

  - name: verify_vu_cookie_isolation
    protocol: http
    endpoint: http://localhost:8082/cookies
    method: GET
    validate:
      - response.status == 200
      - json.cookies.vu_user == "${users.username}"
    track_metric:
      name: cookie_isolation_ok
      value: "response.status == 200"
      dimensions:
        tier: "${users.tier}"

  - name: pace
    delay: 80ms

validation:
  business_rules:
    - name: isolation_rate_sla
      operator: ">="
      threshold: 1.0
      actual: "metrics.cookie_isolation_ok"
    - name: p95_latency_sla
      operator: "<="
      threshold: 5000.0
      actual: "metrics.p95_latency_ms"
```

---

## Layer 13 — Step-Level Timeout Cancellation & Fallback

### Recipe 1.16: Aborting Slow HTTP Requests via `step.timeout` + `on_failure`
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** Per-step `timeout` override (`150ms` vs global `step_timeout: 5s`), slow endpoint cancellation, `on_failure` fallback
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`14_http_step_timeout_and_recovery.yaml`](../../cookbook/recipes/01_http/14_http_step_timeout_and_recovery.yaml)

#### Verified eDSL
```yaml
test: cookbook.http.step_timeout_recovery
description: "Layer 13: Step-level timeout cancels slow HTTP response cleanly and routes to fallback endpoint"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  step_timeout: 5s
  trace_mode: full

scenario:
  - name: slow_endpoint_times_out
    protocol: http
    endpoint: http://localhost:8082/delay/2
    method: GET
    timeout: 150ms
    on_failure: fallback_fast_endpoint

  - name: fallback_fast_endpoint
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      source: timeout_fallback
    extract:
      fallback_source: json.args.source
    validate:
      - response.status == 200
      - json.args.source == "timeout_fallback"
```
## Step timeout defaults and overrides

Recipe 1.16 sets `config.step_timeout: 5s` for all steps.
Its `slow_endpoint_times_out` step sets `timeout: 150ms` to override the default.
Use `timeout` on a step. A step-level `step_timeout` is invalid and produces a suggestion.
Run [recipe 1.16](../../cookbook/recipes/01_http/14_http_step_timeout_and_recovery.yaml) to check the timeout and fallback.

```yaml
test: timeout.example
config:
  step_timeout: 5s
scenario:
  - name: slow_endpoint_times_out
    protocol: http
    endpoint: http://localhost:8082/delay/2
    timeout: 150ms
```
