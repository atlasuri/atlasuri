# Chapter 2 — Embedded Rhai Scripting & Typed Context

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, optional local `httpbin` on `http://localhost:8082` (Recipes `2.7` and `2.9` run 100% offline with `mock_strategy: required`).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_02_recipes_execute_and_assert`, `cookbook_chapter_02_sandbox_infinite_loop_guardrail`)\
> **Data Fixtures:** [`cookbook/data/users.csv`](../../cookbook/data/users.csv) and [`cookbook/data/orders.json`](../../cookbook/data/orders.json)

---

## Mental Model: How Rhai Runs Inside `atlasuri`

`atlasuri` embeds **Rhai** (`rhai 1.25.1`) as a sandboxed, zero-VM Rust scripting layer (`protocol: script`, or any step with `script:` and no `protocol:`). Knowing four core mechanics guarantees deterministic scripts on the first try:

### 1. `context` vs `typed` Synchronization
Every `script` step starts with two synchronized maps in scope:
- **`context`** — Stringified values (`"3"`, `"true"`, `"{\"a\":1}"`) for backward compatibility.
- **`typed`** — Lossless JSON values (`int`, `float`, `bool`, `array`, `map`) backed by `VuContext.typed_values`. Writing `typed.qty = 3` keeps `3` as a JSON integer so downstream standalone JSON templates (`qty: "${qty}"`) emit `3` instead of `"3"`, while leading-zero strings (`"00123"`) remain `"00123"`.

### 2. Built-In Helper Functions
| Helper | Signature / Behavior | Example |
|--------|----------------------|---------|
| `as_int(v)` | Parses int, float, bool, or numeric string to `i64` (errors on invalid string) | `as_int(context.raw_qty)` |
| `as_float(v)` | Parses int, float, bool, or numeric string to finite `f64` | `as_float(o.amount)` |
| `as_bool(v)` | Converts `"true"`/`"1"`/`"false"`/`"0"`, ints, or bools | `as_bool(context.raw_active)` |
| `as_str(v)` | Stringifies primitives or serializes arrays/maps as JSON | `as_str(parsed_meta.tier)` |
| `as_json(v)` | Parses a raw JSON string (e.g., `response.body`) into a Rhai map/array | `as_json(context.raw_catalog)` |
| `parse_int(v)` / `parse_float(v)` | Idempotent numeric overloads alongside Rhai string parsers | `parse_int(3)` |
| `data_source_rows(name)` | Returns `rhai::Array` of `rhai::Map` rows from a tabular `data_sources` entry | `data_source_rows("users")` |
| `data_source_len(name)` | Returns row count `i64` for a tabular `data_sources` entry | `data_source_len("users")` |

### 3. Sandbox Guardrails & Mock Exemption
- **Sandbox limits:** `max_operations: 100_000`, `max_call_levels: 32`, `max_string_size: 1 MiB`, `max_array_size: 10_000`, `max_map_size: 10_000`, and zero raw filesystem/network I/O. Runaway loops terminate cleanly in milliseconds with `StepStatus::Failed` and honor `on_failure`.
- **Mock exemption:** Pure `protocol: script` steps are exempt from `mock_strategy: required`.
- **Strict variables exemption:** Raw Rhai `script` blocks are excluded from `strict_variables: true` `${...}` scanning so Rhai native backtick interpolation (`` `${row.username}` ``) works naturally.

### 4. Atomic Rollback on Script Failure
`ScriptExecutor` only writes changes from `context` and `typed` back to `VuContext` **after** `eval_with_scope` returns `Ok(())`. If a script mutates `typed.dirty_marker = "..."` and then calls `throw` (or fails in `as_int`), **those in-script mutations roll back atomically** and never leak into your `on_failure` branch.

---

## Layer 1 — `typed` vs `context` & Built-In Type Helpers

### Recipe 2.1: Lossless Typed Context & Type Conversion Helpers
- **Status:** `Verified`
- **Difficulty:** `Foundational`
- **Features Combined:** `protocol: script`, `typed`, `context`, `as_int`, `as_float`, `as_bool`, `as_str`, `as_json`, `parse_int`, `parse_float`, leading-zero preservation
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`01_typed_vs_context_and_helpers.yaml`](../../cookbook/recipes/02_rhai/01_typed_vs_context_and_helpers.yaml)

#### Goal
Convert stringified context inputs into lossless JSON types (`int`, `float`, `bool`, `array`), preserve leading-zero identifiers (`"00123"`), and verify that downstream JSON bodies receive native types rather than coerced strings.

#### Verified eDSL
```yaml
test: cookbook.rhai.typed_vs_context_helpers
description: "Layer 1: Contrast stringified context vs lossless typed Rhai maps, preserve leading zeros, and exercise all built-in type helpers"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_and_convert_types
    description: Seed native JSON types via typed, preserve leading-zero strings, and exercise conversion helpers
    protocol: script
    script: |
      // 1. Seed raw inputs (mix of stringified context and native typed values)
      context.raw_qty = "3";
      context.raw_price = "19.95";
      context.raw_active = "true";
      context.raw_json = "{\"vip\":true,\"tier\":\"gold\"}";
      context.zip_code = "00123"; // Must remain "00123" (not 123)

      // 2. Convert explicitly with built-in type helpers + idempotent parse_* helpers
      let qty = as_int(context.raw_qty);
      let price = as_float(context.raw_price);
      let active = as_bool(context.raw_active);
      let parsed_meta = as_json(context.raw_json);

      // Idempotent numeric overloads on native values
      let qty_idempotent = parse_int(qty);
      let price_idempotent = parse_float(price);

      typed.qty = qty_idempotent;
      typed.unit_price = price_idempotent;
      typed.is_active = active;
      typed.zip_code = context.zip_code;
      typed.tags = ["vip", as_str(parsed_meta.tier)];
      typed.summary_text = "qty=" + as_str(qty) + ",active=" + as_str(active);

  - name: send_lossless_json_payload
    description: Verify standalone placeholders emit native JSON int, float, bool, array, and leading-zero string
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      qty: "${qty}"
      unitPrice: "${unit_price}"
      active: "${is_active}"
      zip: "${zip_code}"
      tags: "${tags}"
      summary: "${summary_text}"
    extract:
      echo_qty: json.json.qty
      echo_zip: json.json.zip
      echo_active: json.json.active
      echo_tag0: json.json.tags.0
    validate:
      - response.status == 200
      - json.json.qty == 3
      - json.json.unitPrice == 19.95
      - json.json.active == true
      - json.json.zip == "00123"
      - json.json.tags.0 == "vip"
      - json.json.tags.1 == "gold"
```

---

## Layer 2 — Business Pricing Engine & Custom SLA Gates

### Recipe 2.2: Multi-Line Cart Discount, Tax Rounding & `track_metric` SLA
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** Rhai `fn` helpers, array-of-maps iteration, `track_metric` with `dimensions`, `validation.business_rules`
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`02_business_pricing_and_tax_engine.yaml`](../../cookbook/recipes/02_rhai/02_business_pricing_and_tax_engine.yaml)

#### Goal
Compute an invoice with tier discounts, regional tax, and 2-decimal cent rounding in Rhai, publish it over HTTP, track `invoice_total` with `tier`/`region` dimensions, and gate the run with `validation.business_rules`.

#### Verified eDSL
```yaml
test: cookbook.rhai.pricing_tax_engine
description: "Layer 2: Multi-line cart discount, regional tax, cent rounding, and SLA gating via track_metric + business_rules"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: compute_invoice
    description: Calculate discounted subtotal, tax, and rounded total with pure Rhai business functions
    protocol: script
    script: |
      fn tier_discount(tier) {
        if tier == "enterprise" { return 0.15; }
        if tier == "pro" { return 0.08; }
        return 0.0;
      }

      fn tax_rate(region) {
        if region == "us-east" { return 0.0825; }
        if region == "eu-central" { return 0.19; }
        return 0.05;
      }

      fn round_cents(val) {
        let scaled = (val * 100.0 + 0.5).to_int();
        return to_float(scaled) / 100.0;
      }

      let tier = "enterprise";
      let region = "us-east";
      let cart = [
        #{ sku: "SKU-LAPTOP", qty: 1, price: 1200.0 },
        #{ sku: "SKU-MOUSE",  qty: 2, price: 45.50 }
      ];

      let gross = 0.0;
      let item_count = 0;
      for item in cart {
        gross += to_float(item.qty) * item.price;
        item_count += item.qty;
      }

      let discount = round_cents(gross * tier_discount(tier));
      let net = round_cents(gross - discount);
      let tax = round_cents(net * tax_rate(region));
      let total = round_cents(net + tax);

      typed.tier = tier;
      typed.region = region;
      typed.gross_amount = gross;
      typed.discount_amount = discount;
      typed.tax_amount = tax;
      typed.invoice_total = total;
      typed.item_count = item_count;

  - name: submit_invoice
    description: Post computed invoice and record custom business metric with tier/region dimensions
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      tier: "${tier}"
      region: "${region}"
      itemCount: "${item_count}"
      gross: "${gross_amount}"
      discount: "${discount_amount}"
      tax: "${tax_amount}"
      total: "${invoice_total}"
    extract:
      echo_total: json.json.total
    validate:
      - response.status == 200
      - json.json.total > 1000.0
      - json.json.itemCount == 3
    track_metric:
      name: invoice_total
      value: "json.json.total"
      dimensions:
        tier: "${tier}"
        region: "${region}"

validation:
  business_rules:
    - name: invoice_min_sla
      operator: ">="
      threshold: 100.0
      actual: "metrics.invoice_total"
```

---

## Layer 3 — Multi-Source Data Filtering & Aggregation

### Recipe 2.3: Join & Aggregate CSV + JSON `data_sources` in Rhai
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** Multiple `data_sources` (`csv` + `json`), `data_source_rows`, Rhai filtering/aggregation, nested `typed.report` body interpolation
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`03_csv_filter_join_aggregate.yaml`](../../cookbook/recipes/02_rhai/03_csv_filter_join_aggregate.yaml)

#### Goal
Load both `users.csv` and `orders.json`, filter paid accounts, compute revenue and high-value SKUs in Rhai, and ship the consolidated analytics JSON object via `body: "${report}"`.

#### Verified eDSL
```yaml
test: cookbook.rhai.csv_json_join_aggregate
description: "Layer 3: Load both CSV and JSON data_sources into Rhai, filter, aggregate, and ship a consolidated analytics payload"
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
  - name: orders
    source: json
    path: cookbook/data/orders.json
    sampling: sequential

scenario:
  - name: join_and_aggregate_sources
    description: Combine users.csv and orders.json inside Rhai without filesystem escapes
    protocol: script
    script: |
      let users = data_source_rows("users");
      let orders = data_source_rows("orders");

      let paid_users = [];
      let enterprise_count = 0;
      for u in users {
        if u.tier != "starter" {
          paid_users.push(u.username);
        }
        if u.tier == "enterprise" {
          enterprise_count += 1;
        }
      }

      let total_revenue = 0.0;
      let high_value_skus = [];
      for o in orders {
        let amt = as_float(o.amount);
        total_revenue += amt;
        if amt >= 300.0 {
          high_value_skus.push(o.sku);
        }
      }

      let avg_order = total_revenue / to_float(orders.len());

      typed.report = #{
        paid_users: paid_users,
        paid_user_count: paid_users.len(),
        enterprise_count: enterprise_count,
        order_count: orders.len(),
        total_revenue: total_revenue,
        avg_order_value: avg_order,
        high_value_skus: high_value_skus,
        high_value_count: high_value_skus.len()
      };

  - name: publish_analytics_report
    description: Post the aggregated multi-source report and assert summary metrics
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body: "${report}"
    extract:
      reported_paid_users: json.json.paid_user_count
      reported_orders: json.json.order_count
      reported_high_value: json.json.high_value_count
    validate:
      - response.status == 200
      - json.json.paid_user_count == 4
      - json.json.enterprise_count == 2
      - json.json.order_count == 4
      - json.json.high_value_count == 3
      - json.json.total_revenue > 2200.0
```

---

## Layer 4 — Canonical Request Signing & Verification

### Recipe 2.4: Dynamic Nonce + FNV-1a Canonical Checksum
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `$faker.uuid()`, Rhai `to_chars()` / `to_int()` / XOR checksum, dynamic header + nested envelope, independent post-response signature re-verification
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`04_dynamic_payload_and_checksum.yaml`](../../cookbook/recipes/02_rhai/04_dynamic_payload_and_checksum.yaml)

#### Verified eDSL
```yaml
test: cookbook.rhai.dynamic_payload_checksum
description: "Layer 4: Canonical request signing with FNV-1a-style Rhai checksum, HTTP round-trip, and independent verification"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: acquire_nonce
    description: Fetch a request-scoped UUID nonce via live HTTP echo
    protocol: http
    endpoint: http://localhost:8082/get
    method: GET
    params:
      nonce: "${$faker.uuid()}"
    extract:
      nonce: json.args.nonce
    validate:
      - response.status == 200
      - json.args.nonce exists

  - name: sign_canonical_payload
    description: Compute deterministic FNV-1a 32-bit signature over canonical method|path|nonce|account string
    protocol: script
    script: |
      fn fnv1a_32(input) {
        let hash = 2166136261;
        let prime = 16777619;
        let modulus = 4294967296;
        for ch in input.to_chars() {
          hash = (hash ^ ch.to_int()) * prime % modulus;
        }
        return "fnv1a-" + hash.to_string();
      }

      let account_id = "acct-9001";
      let canonical = "POST|/post|" + context.nonce + "|" + account_id;
      let sig = fnv1a_32(canonical);

      typed.canonical_str = canonical;
      typed.x_signature = sig;
      typed.signed_envelope = #{
        meta: #{
          account_id: account_id,
          nonce: context.nonce,
          algo: "fnv1a-32"
        },
        payload: #{
          action: "TRANSFER",
          currency: "USD",
          cents: 25000
        }
      };

  - name: send_signed_request
    description: Transmit signed envelope with canonical signature header
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    headers:
      x-atlasuri-signature: "${x_signature}"
      x-atlasuri-nonce: "${nonce}"
    body: "${signed_envelope}"
    extract:
      echo_body: response.body
    validate:
      - response.status == 200
      - json.json.meta.account_id == "acct-9001"
      - json.json.payload.cents == 25000

  - name: verify_echoed_signature
    description: Recompute signature from echoed HTTP response fields and confirm exact match
    protocol: script
    script: |
      fn fnv1a_32(input) {
        let hash = 2166136261;
        let prime = 16777619;
        let modulus = 4294967296;
        for ch in input.to_chars() {
          hash = (hash ^ ch.to_int()) * prime % modulus;
        }
        return "fnv1a-" + hash.to_string();
      }

      let parsed = as_json(context.echo_body);
      let meta = parsed.json.meta;
      let recomputed = fnv1a_32("POST|/post|" + meta.nonce + "|" + meta.account_id);
      let echoed_sig = parsed.headers["X-Atlasuri-Signature"];
      if echoed_sig == () {
        echoed_sig = parsed.headers["x-atlasuri-signature"];
      }
      if recomputed != echoed_sig {
        throw `Signature mismatch: expected ${recomputed}, got ${echoed_sig}`;
      }
      typed.signature_verified = true;
```

---

## Layer 5 — JSON Response Reshaping Pipeline

### Recipe 2.5: Parse `response.body`, Filter & Categorize, and Re-POST
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** `mock_strategy: auto`, `extract: response.body`, `as_json`, filtering/bucketing, downstream live `POST`
- **Execution Mode:** `Mixed (Mocked upstream + Live httpbin :8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`05_json_response_transform_pipeline.yaml`](../../cookbook/recipes/02_rhai/05_json_response_transform_pipeline.yaml)

#### Verified eDSL
```yaml
test: cookbook.rhai.json_transform_pipeline
description: "Layer 5: Parse raw nested JSON response via as_json, filter out-of-stock items, categorize, and post reshaped manifest"
config:
  mode: realtime
  mock_strategy: auto
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: fetch_raw_catalog
    description: Retrieve nested product catalog JSON (mocked pre-implementation upstream)
    protocol: http
    endpoint: https://catalog.internal.example/v2/items
    method: GET
    mock:
      response:
        status: 200
        body:
          warehouse: us-east-1
          items:
            - sku: WIDGET-A
              price: 24.50
              stock: 10
            - sku: WIDGET-ZERO
              price: 99.00
              stock: 0
            - sku: SERVER-RACK
              price: 450.00
              stock: 2
            - sku: CABLE-PACK
              price: 12.00
              stock: 5
    extract:
      raw_catalog: response.body
    validate:
      - response.status == 200

  - name: reshape_catalog_manifest
    description: Filter in-stock SKUs, split into budget/premium buckets, and compute total inventory valuation
    protocol: script
    script: |
      let catalog = as_json(context.raw_catalog);
      let budget = [];
      let premium = [];
      let total_value = 0.0;
      let in_stock_count = 0;

      for item in catalog.items {
        let stock = as_int(item.stock);
        if stock <= 0 {
          continue;
        }
        let price = as_float(item.price);
        in_stock_count += 1;
        total_value += to_float(stock) * price;

        if price >= 100.0 {
          premium.push(item.sku);
        } else {
          budget.push(item.sku);
        }
      }

      typed.manifest = #{
        warehouse: catalog.warehouse,
        in_stock_count: in_stock_count,
        budget_skus: budget,
        premium_skus: premium,
        total_valuation: total_value
      };

  - name: publish_reshaped_manifest
    description: Post the reshaped manifest to downstream httpbin and assert structure
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body: "${manifest}"
    extract:
      posted_count: json.json.in_stock_count
      posted_valuation: json.json.total_valuation
    validate:
      - response.status == 200
      - json.json.warehouse == "us-east-1"
      - json.json.in_stock_count == 3
      - json.json.premium_skus.0 == "SERVER-RACK"
      - json.json.total_valuation == 1205.0
```

---

## Layer 6 — Dynamic State-Machine Branching

### Recipe 2.6: Underwriting Decision Engine with Non-Fallthrough Routing
- **Status:** `Verified`
- **Difficulty:** `Advanced`
- **Features Combined:** Rhai `fn score_risk(app)`, `throw` → `on_failure`, convergent `on_success` terminal step, atomic pre-throw rollback
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`06_state_machine_dynamic_routing.yaml`](../../cookbook/recipes/02_rhai/06_state_machine_dynamic_routing.yaml)

#### Agent Notes & Pitfalls
Notice how **both** `fast_track_approve` and `route_manual_rejection` set `on_success: underwriting_audit_done`. Without `on_success` on the success branch, sequential execution would fall straight through into the rejection step right below it!

#### Verified eDSL
```yaml
test: cookbook.rhai.state_machine_routing
description: "Layer 6: Rhai risk/underwriting decision engine routing execution via on_success / on_failure without accidental fallthrough"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: prepare_application
    description: Seed credit application parameters into typed context
    protocol: script
    script: |
      typed.applicant = #{
        id: "app-77",
        credit_score: 540,
        dti: 0.58,
        requested: 25000
      };
      typed.decision_reason = "pending";

  - name: evaluate_underwriting_rules
    description: Evaluate risk rules in Rhai and throw on REJECT so CFG routes to manual rejection branch
    protocol: script
    script: |
      fn score_risk(app) {
        if app.credit_score < 600 || app.dti > 0.50 {
          return "REJECT";
        }
        return "APPROVE";
      }

      let decision = score_risk(typed.applicant);
      if decision == "REJECT" {
        // Mutating typed before throw rolls back atomically on failure
        typed.decision_reason = "mutated_before_throw_should_rollback";
        throw "UNDERWRITING_REJECTED";
      }
      typed.decision_reason = "AUTO_APPROVED";
    on_success: fast_track_approve
    on_failure: route_manual_rejection

  - name: fast_track_approve
    description: Only executed when underwriting succeeds
    protocol: script
    script: |
      typed.final_route = "FAST_TRACK";
    on_success: underwriting_audit_done

  - name: route_manual_rejection
    description: Rejection compensation branch posting audit notice to downstream service
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      applicantId: "${applicant.id}"
      priorState: "${decision_reason}"
      outcome: MANUAL_REVIEW_REQUIRED
    extract:
      audit_outcome: json.json.outcome
    validate:
      - response.status == 200
      - json.json.applicantId == "app-77"
      - json.json.priorState == "pending"
      - json.json.outcome == "MANUAL_REVIEW_REQUIRED"
    on_success: underwriting_audit_done

  - name: underwriting_audit_done
    description: Converged terminal verification step
    protocol: script
    script: |
      if context.audit_outcome != "MANUAL_REVIEW_REQUIRED" {
        throw "Expected MANUAL_REVIEW_REQUIRED";
      }
      typed.state_machine_complete = true;
```

---

## Layer 7 — Multi-Page Invariant Auditing

### Recipe 2.7: Financial Ledger Reconciler (Uniqueness, Monotonicity & Balance)
- **Status:** `Verified`
- **Difficulty:** `Advanced`
- **Features Combined:** `mock_strategy: required`, paginated JSON merge via `as_json`, `Map` set deduplication, strict balance assertion
- **Execution Mode:** `Offline (mock_strategy: required)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`07_ledger_invariant_auditor.yaml`](../../cookbook/recipes/02_rhai/07_ledger_invariant_auditor.yaml)

#### Verified eDSL
```yaml
test: cookbook.rhai.ledger_invariant_auditor
description: "Layer 7: Reconcile paginated ledger pages in Rhai checking uniqueness, monotonic sequences, and exact accounting balance"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: fetch_ledger_page_1
    description: Fetch first ledger page (mocked offline)
    protocol: http
    endpoint: https://ledger.internal.example/api/accounts/a-1/entries?page=1
    method: GET
    mock:
      response:
        status: 200
        body:
          opening_balance: 1000.0
          entries:
            - tx_id: tx-101
              seq: 1
              kind: credit
              amount: 250.00
            - tx_id: tx-102
              seq: 2
              kind: debit
              amount: 74.50
    extract:
      page1_raw: response.body
    validate:
      - response.status == 200

  - name: fetch_ledger_page_2
    description: Fetch second ledger page (mocked offline)
    protocol: http
    endpoint: https://ledger.internal.example/api/accounts/a-1/entries?page=2
    method: GET
    mock:
      response:
        status: 200
        body:
          closing_balance: 1125.50
          entries:
            - tx_id: tx-103
              seq: 3
              kind: debit
              amount: 100.00
            - tx_id: tx-104
              seq: 4
              kind: credit
              amount: 50.00
    extract:
      page2_raw: response.body
    validate:
      - response.status == 200

  - name: audit_ledger_invariants
    description: Merge pages and assert no duplicate tx_id, strictly increasing seq, and balanced totals
    protocol: script
    script: |
      let p1 = as_json(context.page1_raw);
      let p2 = as_json(context.page2_raw);

      let entries = [];
      for e in p1.entries { entries.push(e); }
      for e in p2.entries { entries.push(e); }

      let seen = #{};
      let prev_seq = 0;
      let balance = as_float(p1.opening_balance);

      for e in entries {
        if e.tx_id in seen {
          throw `Duplicate transaction ID detected: ${e.tx_id}`;
        }
        seen[e.tx_id] = true;

        let seq = as_int(e.seq);
        if seq <= prev_seq {
          throw `Non-monotonic sequence: ${seq} after ${prev_seq}`;
        }
        prev_seq = seq;

        let amt = as_float(e.amount);
        if e.kind == "credit" {
          balance += amt;
        } else if e.kind == "debit" {
          balance -= amt;
        } else {
          throw `Unknown entry kind: ${e.kind}`;
        }
      }

      let expected_closing = as_float(p2.closing_balance);
      let diff = balance - expected_closing;
      if diff < 0.0 { diff = -diff; }
      if diff > 0.001 {
        throw `Balance mismatch: computed ${balance}, expected ${expected_closing}`;
      }

      typed.tx_count = entries.len();
      typed.reconciled_balance = balance;
      typed.audit_passed = true;
```

---

## Layer 8 — Runtime Error Recovery & Atomic Rollback

### Recipe 2.8: Recovering from `as_int` Parse Errors via `on_failure`
- **Status:** `Verified`
- **Difficulty:** `Advanced`
- **Features Combined:** Runtime `EvalAltResult` recovery, `on_failure`, atomic `VuContext` rollback verification (`!("dirty_marker" in typed)`)
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`08_script_error_recovery_and_fallback.yaml`](../../cookbook/recipes/02_rhai/08_script_error_recovery_and_fallback.yaml)

#### Verified eDSL
```yaml
test: cookbook.rhai.error_recovery_fallback
description: "Layer 8: Recover cleanly from a runtime Rhai parse error via on_failure while verifying atomic context rollback"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: seed_corrupt_input
    description: Seed a malformed string input and a safe fallback value
    protocol: script
    script: |
      context.raw_limit = "not-a-valid-integer";
      typed.safe_fallback_limit = 50;

  - name: parse_strict_limit
    description: Attempt strict integer parsing; dirty_marker before failure must NOT leak into recovery
    protocol: script
    script: |
      typed.dirty_marker = "should_not_persist";
      typed.effective_limit = as_int(context.raw_limit);
    on_success: send_with_limit
    on_failure: apply_fallback_limit

  - name: apply_fallback_limit
    description: Verify dirty_marker rolled back atomically and apply safe_fallback_limit
    protocol: script
    script: |
      if "dirty_marker" in typed {
        throw "Atomic rollback violation: dirty_marker leaked after script failure";
      }
      typed.effective_limit = as_int(typed.safe_fallback_limit);
      typed.fallback_applied = true;

  - name: send_with_limit
    description: Proceed downstream using the recovered effective_limit
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      limit: "${effective_limit}"
      fallbackApplied: "${fallback_applied}"
    extract:
      posted_limit: json.json.limit
    validate:
      - response.status == 200
      - json.json.limit == 50
      - json.json.fallbackApplied == true
```

---

## Layer 9 — Loop Aggregator + Dimensional Metrics + Business SLA

### Recipe 2.9: Multi-Region Health Probe Aggregator
- **Status:** `Verified`
- **Difficulty:** `Advanced`
- **Features Combined:** `loop` (`over`/`from`), stateful `mock.responses`, dimensional `track_metric`, Rhai list accumulator, `validation.business_rules` (`_avg`, `_min`)
- **Execution Mode:** `Offline (mock_strategy: required)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`09_multi_region_aggregator_and_sla.yaml`](../../cookbook/recipes/02_rhai/09_multi_region_aggregator_and_sla.yaml)

#### Verified eDSL
```yaml
test: cookbook.rhai.multi_region_sla
description: "Layer 9: Combine Rhai loop aggregator, stateful mocks, dimensional track_metric, and business_rules SLA gates"
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: init_region_probe
    description: Seed target regions and accumulator state in typed context
    protocol: script
    script: |
      typed.regions = ["us-east", "us-west", "eu-central", "ap-south"];
      typed.score_sum = 0;
      typed.min_score = 100;
      typed.degraded_regions = [];

  - name: probe_all_regions
    description: Loop through each region, emit dimensional metric, and aggregate degraded regions in Rhai
    loop:
      over: region
      from: "${$context.regions}"
    do:
      - name: probe_region
        protocol: http
        endpoint: "https://health.internal.example/regions/${region}"
        method: GET
        mock:
          responses:
            - status: 200
              body:
                region: "${region}"
                score: 98
            - status: 200
              body:
                region: "${region}"
                score: 95
            - status: 200
              body:
                region: "${region}"
                score: 82
            - status: 200
              body:
                region: "${region}"
                score: 99
          on_exhausted: repeat_last
        extract:
          last_region: json.region
          last_score: json.score
        validate:
          - response.status == 200 && json.score >= 80
        track_metric:
          name: region_health
          value: "json.score"
          dimensions:
            region: "${region}"

      - name: aggregate_health
        protocol: script
        script: |
          let s = as_int(typed.last_score);
          typed.score_sum = as_int(typed.score_sum) + s;
          if s < as_int(typed.min_score) {
            typed.min_score = s;
          }
          if s < 90 {
            let arr = typed.degraded_regions;
            arr.push(context.last_region);
            typed.degraded_regions = arr;
          }

  - name: finalize_sla_report
    description: Compute average health score and verify degraded region identification
    protocol: script
    script: |
      let avg = as_float(typed.score_sum) / 4.0;
      if typed.degraded_regions.len() != 1 || typed.degraded_regions[0] != "eu-central" {
        throw "Expected exactly eu-central degraded";
      }
      typed.avg_score = avg;
      typed.sla_report_ready = true;

validation:
  business_rules:
    - name: avg_region_health_sla
      operator: ">="
      threshold: 90.0
      actual: "metrics.region_health_avg"
    - name: min_region_health_sla
      operator: ">="
      threshold: 80.0
      actual: "metrics.region_health_min"
```

---

## Layer 10 — Sandbox-Bounded Utility Algorithms

### Recipe 2.10: Batch Chunking & Exponential Backoff Schedule Generators
- **Status:** `Verified`
- **Difficulty:** `Intermediate`
- **Features Combined:** Pure-Rhai reusable utility functions (`chunk_array`, `backoff_schedule`), nested arrays emitted into JSON payloads, sandbox-safe bounds
- **Execution Mode:** `Local httpbin (:8082)`
- **Strict Variables:** `Compatible`
- **Recipe File:** [`10_sandbox_bounded_algorithms.yaml`](../../cookbook/recipes/02_rhai/10_sandbox_bounded_algorithms.yaml)

#### Verified eDSL
```yaml
test: cookbook.rhai.sandbox_bounded_algorithms
description: "Layer 10: Pure-Rhai utility functions (chunking, exponential backoff schedule) bounded cleanly inside sandbox limits"
config:
  mode: realtime
  virtual_users: 1
  timeout: 20s
  strict_variables: true
  trace_mode: full

scenario:
  - name: compute_chunks_and_schedule
    description: Execute bounded chunking and backoff schedule helpers within the 100k-op Rhai sandbox
    protocol: script
    script: |
      fn chunk_array(items, chunk_size) {
        if chunk_size <= 0 {
          throw "chunk_size must be positive";
        }
        let chunks = [];
        let current = [];
        for item in items {
          current.push(item);
          if current.len() == chunk_size {
            chunks.push(current);
            current = [];
          }
        }
        if current.len() > 0 {
          chunks.push(current);
        }
        return chunks;
      }

      fn backoff_schedule(attempts, base_ms) {
        let schedule = [];
        let delay = base_ms;
        for i in 0..attempts {
          schedule.push(delay);
          delay = delay * 2;
        }
        return schedule;
      }

      let ids = ["id-1", "id-2", "id-3", "id-4", "id-5", "id-6", "id-7", "id-8", "id-9", "id-10"];
      let chunks = chunk_array(ids, 3);
      let schedule = backoff_schedule(5, 100);

      typed.chunks = chunks;
      typed.chunk_count = chunks.len();
      typed.backoff_schedule = schedule;

  - name: publish_batch_plan
    description: Send computed chunks and schedule over HTTP POST and verify structure
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      chunks: "${chunks}"
      chunkCount: "${chunk_count}"
      schedule: "${backoff_schedule}"
    extract:
      echo_chunk_count: json.json.chunkCount
    validate:
      - response.status == 200
      - json.json.chunkCount == 4
      - json.json.chunks.0.0 == "id-1"
      - json.json.chunks.3.0 == "id-10"
      - json.json.schedule.4 == 1600
```
