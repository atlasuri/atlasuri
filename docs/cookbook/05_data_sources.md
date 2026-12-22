# Chapter 5 — Data Sources & Referential Integrity

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, local `httpbin` on `:8082` (for live HTTP echo steps; Recipe `5.5` runs 100% offline with `mock_strategy: required`), and local Postgres on `:5442` with the seeded `cookbook_customers` table (for Recipe `5.8`).\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_05_recipes_execute_and_assert`, `cookbook_chapter_05_fail_loud_guardrails`)

---

## Mental Model: Pre-Run Loading, Per-Iteration Seeding & Referential Integrity

`atlasuri` evaluates `data_sources` **once before spawning Virtual Users** and **once per VU iteration** inside the engine:

1. **Startup Pre-Load & Validation (`DataSourceRegistry::load_all_with_strict`)**
   - File sources (`csv`, `json`) and SQL sources (`database`) load into memory **before VU 0 starts**.
   - Environment variable placeholders in `path`, `connection`, or `query` (for example `"${TEST_DATA_DIR}/users.csv"`) are resolved during startup loading — and with `config.strict_variables: true`, unresolved variables abort immediately before any VU launches.
   - Empty datasets, unclosed quotes, empty/duplicate CSV headers, or SQL queries returning `0` rows fail startup cleanly (`RunState::Failed(...)`) with zero partial VU steps.

2. **Ordered Per-Iteration Seeding (`seed_context`)**
   - At the start of each VU iteration (right before Step 0 runs), `DataSourceRegistry::seed_context` draws one row from each declared source **in top-to-bottom declaration order**:
     - **Whole-row binding:** Sets `typed.<source>` / `${<source>}` to the full JSON Object row (great for embedding `"raw_event": ${events}` or deep Rhai inspection `typed.events.nested.region`).
     - **Column bindings:** Sets `typed["<source>.<col>"]` / `${<source>.<col>}` for every top-level field in that row (preserving JSON arrays/maps, booleans, ints, floats, and leading-zero CSV strings such as `"00042"`).
     - **Cross-source correlation (`from_source(...)`):** Any later `generator: faker` source can reference any earlier source's row (`from_source(users.email)`, nested `from_source(events.nested.region)`, or chained `from_source(session_meta.session_id)`) within the exact same VU iteration.

3. **Sampling Modes & Wrap-Around Semantics**
   | Strategy | Behavior Across VUs / Iterations | Behavior Past EOF (Duration Runs) |
   |----------|----------------------------------|-----------------------------------|
   | `sequential` *(default)* | Atomic lock-free round-robin cursor (`0, 1, 2, ... N-1`) shared across VUs | Wraps modulo `N` cleanly (`0, 1, ...`) |
   | `shuffle` | Shared `ShuffleDeck` draws every row once without replacement per full cycle | Reshuffles a fresh permutation automatically at cycle boundary |
   | `random` | Uniform random row index with replacement on each draw | Draws independently forever |

4. **Secret Column Redaction (`SENSITIVE_KEY_FRAGMENTS`)**
   - Any variable or data-source column whose key contains `password`, `secret`, `token`, `authorization`, `api_key`, `api-key`, or `cookie` (case-insensitive — e.g. `accounts.api_key` or `pg_customers.api_secret`) is automatically masked as `"[REDACTED]"` in persisted telemetry (`StepResult.context_before`, `StepResult.context_after`, and Admin UI **Initial VU Variables**), while the **real unmasked value** continues to interpolate into live requests and Rhai assertions.

---

## Supported Data Source Types & Generators

| Kind | YAML Shape | Supported Formats / Types | Notes |
|------|------------|---------------------------|-------|
| **CSV** | `source: csv`, `path`, `sampling` | UTF-8 BOM stripped automatically; RFC-4180 quoted commas, escaped `""`, `\r\n`, multiline values | Every cell is stored as a `String` so IDs like `"00042"` keep leading zeros. |
| **JSON** | `source: json`, `path`, `sampling` | JSON Array (`[{...}, ...]`), single JSON Object (`{...}` → 1-row config), or **NDJSON** (one JSON object per line) | Preserves native JSON types (`int`, `float`, `bool`, nested `Object`/`Array`). |
| **Postgres** | `source: postgres` (or `database`), `connection`, `query`, `sampling` | `TEXT`/`VARCHAR`, `INT2`/`INT4`/`INT8`, `FLOAT4`/`FLOAT8`, `BOOL`, `UUID`, `TIMESTAMPTZ`, `JSON`/`JSONB` | **Tip:** Postgres `NUMERIC` falls back to `null` unless cast in SQL as `::FLOAT8` (numeric) or `::TEXT` (exact decimals). |
| **Faker** | `generator: faker`, `fields` | `uuid`, `username`, `email`, `name`, `iso8601`, `int(min, max)` (native int), `decimal(min, max)` (native float), `from_source(prior.col[.sub])`, or templates `"prefix-${$random.int(1,9)}"` | Must come **after** any source referenced via `from_source(...)`. |

### Full-Dataset Enumeration vs Per-Iteration Sampling
Normally each VU draws **one row** per iteration. When a single VU needs to inspect, filter, aggregate, or loop over **every row** of a tabular (`csv`, `json`, `database`) source deterministically:
- **In YAML `loop` (no script needed):** `loop: { over: ev, from: "${$data_sources.events}" }` iterates over all rows of `events` in order without consuming the per-iteration sampler.
- **In Rhai scripts:** `data_source_len("events")` returns the row count (`i64`) and `data_source_rows("events")` returns the full `Array` of typed row `Map`s. *(Faker sources cannot be enumerated with `data_source_rows` because they are dynamically generated on demand.)*

---

## Shared Fixtures Overview

All CSV and JSON/NDJSON fixtures for Chapter 5 live under [`cookbook/data/`](../../cookbook/data/):
- [`rfc4180_accounts.csv`](../../cookbook/data/rfc4180_accounts.csv) — UTF-8 BOM + quoted commas (`"Acme, Inc."`) + escaped quotes (`"VIP ""Gold"""`) + Unicode (`"Café München"`) + zero-padded codes (`"00042"`) + `api_key`.
- [`events.ndjson`](../../cookbook/data/events.ndjson) — 4 NDJSON lines with nested objects/arrays (`nested.region`, `nested.tags`).
- [`single_config.json`](../../cookbook/data/single_config.json) — 1-row global tenant configuration object.
- [`users.csv`](../../cookbook/data/users.csv) & [`orders.json`](../../cookbook/data/orders.json) — Shared user/order fixtures from Chapter 1.

---

## Layer 1 — RFC-4180 CSV Edge Cases & Secret Redaction

### Recipe 5.1: BOM, Quoted Commas, Escaped Quotes, Unicode, Leading Zeros & `api_key` Masking
- **Status:** `Verified`
- **Recipe File:** [`01_csv_rfc4180_quotes_unicode_redaction.yaml`](../../cookbook/recipes/05_data_sources/01_csv_rfc4180_quotes_unicode_redaction.yaml)

Proves all five RFC-4180 CSV guarantees across 4 VUs (`sequential`): UTF-8 BOM stripped from header `account_code`, `"00042"` preserved as a 5-char string (not coerced to `42`), embedded commas/double-quotes decoded cleanly, Unicode city names preserved verbatim, and `accounts.api_key` redacted in all step traces while still transmitted in the HTTP payload.

> **Best Practice — Structured YAML `body:` Mapping:** When CSV or database values contain double quotes (such as `VIP "Gold"`), define `body:` as a YAML mapping (`account_code: "${accounts.account_code}"`, `tier_label: "${accounts.tier_label}"`) rather than a raw JSON string `body: |`. `atlasuri` automatically JSON-escapes every interpolated string and also populates `${$request.body.*}` for mock templates.

**Run & Inspect Redaction:**
```bash
atlasuri run --plan cookbook/recipes/05_data_sources/01_csv_rfc4180_quotes_unicode_redaction.yaml --strict-vars --format json | jq '{
  state,
  redacted_in_context: .steps[0].context_before["accounts.api_key"],
  wire_echo_key: .steps[1].context_after.echo_key
}'
```

---

## Layer 2 — Single-Object JSON + NDJSON Mixed Types

### Recipe 5.2: Global Single-Object Config + Streaming NDJSON Nested Traversal
- **Status:** `Verified`
- **Recipe File:** [`02_json_single_object_and_ndjson.yaml`](../../cookbook/recipes/05_data_sources/02_json_single_object_and_ndjson.yaml)

Pairs a 1-row configuration file ([`single_config.json`](../../cookbook/data/single_config.json)) with a 4-line NDJSON stream ([`events.ndjson`](../../cookbook/data/events.ndjson)). In Step 1 (`protocol: script`), Rhai inspects native integers (`app_cfg.max_retries == 3`), nested booleans (`typed.app_cfg.feature_flags.beta_checkout`), floats (`events.amount`), and nested tag arrays (`typed.events.nested.tags[0]`). Step 2 interpolates nested expressions directly inside the JSON body (`${events.nested.region}`, `${app_cfg.feature_flags.beta_checkout}`).

**Run:**
```bash
atlasuri run --plan cookbook/recipes/05_data_sources/02_json_single_object_and_ndjson.yaml --format json
```

---

## Layer 3 — Pure Dynamic `generator: faker` Shorthands & Templates

### Recipe 5.3: Exercising Every Faker Shorthand and Numeric Native Bounds
- **Status:** `Verified`
- **Recipe File:** [`03_faker_generator_and_shorthands.yaml`](../../cookbook/recipes/05_data_sources/03_faker_generator_and_shorthands.yaml)

Demonstrates zero-fixture synthetic generation with all built-in shorthands (`uuid`, `username`, `email`, `name`, `iso8601`, `int(10, 50)`, `decimal(100, 500)`) alongside an interpolated template (`"lead-${$random.int(1000, 9999)}"`). Notice that `int(...)` and `decimal(...)` produce native JSON numbers in `typed` (no quotes needed around `${lead.score}` or `${lead.budget}` inside JSON bodies).

---

## Layer 4 — Referential Integrity via `from_source(...)`

### Recipe 5.4: Joining CSV Rows + Nested NDJSON Fields into a Correlated Synthetic Envelope
- **Status:** `Verified`
- **Recipe File:** [`04_referential_integrity_from_source.yaml`](../../cookbook/recipes/05_data_sources/04_referential_integrity_from_source.yaml)

Each VU iteration draws 1 row from `users` (`users.csv`), 1 row from `events` (`events.ndjson`), and then constructs a synthetic `envelope` record referencing parent attributes (`from_source(users.email)`, nested `from_source(events.nested.region)`, native-float `from_source(events.amount)`). This guarantees relational consistency per VU iteration without manually writing merge boilerplate.

---

## Layer 5 — Multi-Source Wrap-Around Under Sustained Duration

### Recipe 5.5: Continuous `sequential` + `shuffle` Recycling Beyond EOF (`mock_strategy: required`)
- **Status:** `Verified`
- **Recipe File:** [`05_multi_source_wraparound_duration.yaml`](../../cookbook/recipes/05_data_sources/05_multi_source_wraparound_duration.yaml)

Runs 2 VUs for `500ms` (producing well over the 4–5 rows present in `users.csv` and `orders.json`) against an offline mocked HTTP endpoint (`15ms` latency). Proves neither `sequential` nor `shuffle` ever exhausts or errors past EOF, while `track_metric` + `validation.business_rules` checks `metrics.wraparound_iteration_ok >= 1.0` and `metrics.p95_latency_ms <= 500.0`.

---

## Layer 6 — Full Dataset Enumeration (`data_source_rows` & `$data_sources.<name>`)

### Recipe 5.6: Rhai Dataset Filtering + Declarative `loop.from` Over Every NDJSON Row
- **Status:** `Verified`
- **Recipe File:** [`06_data_source_full_dataset_rhai_and_direct.yaml`](../../cookbook/recipes/05_data_sources/06_data_source_full_dataset_rhai_and_direct.yaml)

Contrasts the two non-mutating ways to access complete tabular datasets in a single VU:
1. Rhai `data_source_len("events")` + `data_source_rows("events")` / `data_source_rows("orders")` for script-level filtering and checksum totals (`p1_count = 2`, `p1_total = 360.25`).
2. Declarative YAML `loop: { over: ev, from: "${$data_sources.events}" }` iterating deterministically over all 4 NDJSON objects without writing Rhai boilerplate.

---

## Layer 7 — Multi-Hop Chained `faker -> faker` & Whole-Row Binding

### Recipe 5.7: Chaining `events` → `session_meta` → `audit_record` and Embedding `${events}`
- **Status:** `Verified`
- **Recipe File:** [`07_full_row_object_and_chained_faker.yaml`](../../cookbook/recipes/05_data_sources/07_full_row_object_and_chained_faker.yaml)

Illustrates multi-level referential chains (`audit_record.linked_session` copies `session_meta.session_id` generated milliseconds earlier for that same VU iteration, while `session_meta.channel_copy` pulls `events.nested.channel`) AND whole-row JSON embedding (`"raw_event": ${events}` sends the entire NDJSON object in the request payload).

---

## Layer 8 — Live PostgreSQL `database` Data Source + `JSONB` & Shuffle

### Recipe 5.8: Querying `cookbook_customers`, Secret Masking & Relational Faker Join
- **Status:** `Verified`
- **Recipe File:** [`08_postgres_database_data_source.yaml`](../../cookbook/recipes/05_data_sources/08_postgres_database_data_source.yaml)

Connects directly to PostgreSQL at startup, loads typed rows (`INTEGER`, `TEXT`, `DOUBLE PRECISION`, `BOOLEAN`, `JSONB`), shuffles rows across 4 VUs (`sampling: shuffle`), masks `pg_customers.api_secret` as `"[REDACTED]"` in traces while sending the real secret live, and links a dependent `pg_order` faker source via `from_source(pg_customers.metadata.region)` (traversing a Postgres `JSONB` column!).

**Seed Postgres Table Before Running Live:**
```sql
CREATE TABLE IF NOT EXISTS cookbook_customers (
  id INTEGER PRIMARY KEY,
  customer_code TEXT NOT NULL,
  email TEXT NOT NULL,
  tier TEXT NOT NULL,
  credit_limit DOUBLE PRECISION NOT NULL,
  is_active BOOLEAN NOT NULL,
  metadata JSONB NOT NULL,
  api_secret TEXT NOT NULL
);
INSERT INTO cookbook_customers (id, customer_code, email, tier, credit_limit, is_active, metadata, api_secret) VALUES
  (1001, 'C-0001', 'ada@acme.test',    'gold',     2500.50, true,  '{"segment":"enterprise","region":"us-east"}'::jsonb, 'pg-sec-1001'),
  (1002, 'C-0002', 'bob@globex.test',  'silver',   1200.00, true,  '{"segment":"midmarket","region":"eu-west"}'::jsonb,  'pg-sec-1002'),
  (1003, 'C-0003', 'cara@initech.test','platinum', 5000.75, true,  '{"segment":"enterprise","region":"us-west"}'::jsonb, 'pg-sec-1003'),
  (1004, 'C-0004', 'dan@umbrella.test','gold',     3100.25, false, '{"segment":"partner","region":"ap-south"}'::jsonb,   'pg-sec-1004');
```

**CLI Execution:**
```bash
atlasuri run --plan cookbook/recipes/05_data_sources/08_postgres_database_data_source.yaml --strict-vars --format json
```

---

## Layer 9 — Memory-Mapped Deterministic Sampling, `max_uses` & `dataset://`

### Recipe 5.9: `sample_size` + `max_uses` + `lease_batch_size` + `on_exhausted: stop_vu`
- **Status:** `Verified`
- **Recipe File:** [`09_mmap_sampling_max_uses_and_dataset_uri.yaml`](../../cookbook/recipes/05_data_sources/09_mmap_sampling_max_uses_and_dataset_uri.yaml)

Demonstrates zero-copy `MappedDataSource` execution with deterministic `ChaCha8Rng` sampling (`sample_size: 2`), bounded global reuse (`max_uses: 2` → 4 total dispatches across 2 VUs), distributed batch sizing (`lease_batch_size: 2`), and clean VU shutdown (`on_exhausted: stop_vu`).

For uploaded datasets managed via `POST /api/v1/data-sources` or the Admin UI **Data Sources** tab, AI agents follow the MCP discovery workflow (`list_data_sources` → `inspect_data_source` → `suggest_data_feed_config`) and bind directly with `path: "dataset://<name>"`.

---

## Layer 10 — Headerless CSV (`has_header: false`, `columns`, & Positional Keys)

### Recipe 5.10: Ordered Columns, `name -> index` Mapping & Positional `col_0..` Fallback
- **Status:** `Verified`
- **Recipe File:** [`10_headerless_csv_columns_and_positional_keys.yaml`](../../cookbook/recipes/05_data_sources/10_headerless_csv_columns_and_positional_keys.yaml)

Reads headerless [`users_headerless.csv`](../../cookbook/data/users_headerless.csv) across all three headerless forms without skipping row 1: ordered `columns: ["user_id", ...]`, name-to-index map `columns: { uid: 0, tier: 3 }`, and omitted `columns` defaulting to positional keys `col_0`, `col_1`, `...`. Enforces uniform row width across every row of the CSV.

---

## Layer 11 — Single-Pass `config.iterations: until_eof` & `repeat` Controls

### Recipe 5.11: Consume Every Headerless Row Once Across 2 VUs with Lookup Table `repeat: forever`
- **Status:** `Verified`
- **Recipe File:** [`11_iterations_until_eof_and_repeat_once.yaml`](../../cookbook/recipes/05_data_sources/11_iterations_until_eof_and_repeat_once.yaml)

Pairs `config.iterations: until_eof` with `0`-based index-to-name `columns: { 0: user_id, 2: email, 3: tier }` on `batch_users` so 2 concurrent VUs consume all 6 rows exactly once (`rows_consumed_ok_count == 6.0`), while enriching every request from a lookup CSV explicitly marked `repeat: forever`.

---

## Fail-Loud Guardrails & Common Pitfalls

Verified by `cookbook_chapter_05_fail_loud_guardrails` in [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs):

1. **Forward References Rejected at Compile Time:** Calling `from_source(later_source.col)` when `later_source` is declared *after* the `faker` source fails `Compiler::compile` with `"unknown or undeclared prior source"`. Always declare parent sources above dependent `faker` sources.
2. **Missing Files / Empty Datasets Abort Before VU Spawn:** If a CSV/JSON path does not exist or a database query returns 0 rows, `RunManager` marks the run `Failed` before spawning any VU, avoiding noisy mid-flight step errors.
3. **Strict Env Vars in Data Source Configs:** Using `path: "${MISSING_VAR}"` or `connection: "${MISSING_DSN}"` under `strict_variables: true` fails loudly at startup with `"Unresolved variable(s) in strict mode: data_sources.<name>.<field>"`.
4. **Faker Sources Cannot Be Enumerated as Static Arrays:** Calling `data_source_rows("fake_source")` in Rhai throws `"dynamic faker generator and does not have a static row list"` (recoverable cleanly via `on_failure`).
5. **Postgres `NUMERIC` / `DECIMAL` Columns:** `extract_pg_cell` natively maps `INT2/4/8`, `FLOAT4/8`, `BOOL`, `TEXT`, `UUID`, `TIMESTAMPTZ`, and `JSON/JSONB`. Cast SQL `NUMERIC` columns with `col::FLOAT8` (or `col::TEXT` for exact decimal strings).
