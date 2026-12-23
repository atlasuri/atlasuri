# Chapter 6 — Multi-Protocol Orchestration

> **Series:** `atlasuri` eDSL Cookbook\
> **Prerequisites:** `cargo build`, plus local Podman lab services (`atlasuri` Postgres `:5442`, `atlasuri-httpbin` `:8082`, `atlasuri-kafka` `:9092`, `atlasuri-cassandra` `:9042`, `atlasuri-grpcbin` `:9000`, `atlasuri-openldap` `:10389`). Recipe `6.6` (`ldap://noop`) runs offline + `:8082`.\
> **Shared Protobuf Fixture:** [`cookbook/proto/grpcbin.proto`](../../cookbook/proto/grpcbin.proto)\
> **Verification Harness:** [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs) (`cookbook_chapter_06_recipes_execute_and_assert`, `cookbook_chapter_06_protocol_guardrails`)

---

## Protocol Capability Matrix & Status Code Semantics

When orchestrating flows across disparate protocols, two subtle rules prevent almost every integration bug:

1. **Success Status Codes Differ by Protocol Family:**
   - **HTTP (`http` / `https`):** `status < 400` (`200`, `201`, `204`, etc.)
   - **PostgreSQL (`postgres`), Kafka (`kafka`), Cassandra (`cassandra`), Rhai (`script`):** synthetic `response.status == 200`
   - **gRPC (`grpc` / `grpc.server_streaming`) & LDAP (`ldap` / `ldaps`):** **`response.status == 0`** (`OK` / `Success`). Checking `response.status == 200` on gRPC or LDAP will fail!

2. **Structured Response JSON Shapes (`json.*`):**

| Protocol | `response.status` (OK) | `json.*` Response Body Shape | Key YAML Fields |
|----------|------------------------|------------------------------|-----------------|
| **`http`** | `200`–`399` | Parsed JSON or wrapped response text | `endpoint`, `method`, `params`, `headers`, `body`, `expected_status` |
| **`postgres`** | `200` | `{ "row_count": N, "rows": [ { "col": "str" }, ... ] }` | `endpoint` / `connection`, `query` (or string `body`) |
| **`kafka`** | `200` | `null` (`body_text: "Message produced"`) | `endpoint` / `connection`, `topic` (or `headers.topic`), `body` / `message` |
| **`cassandra`** | `200` | `{ "row_count": N, "rows_affected": N, "applied": <bool?>, "rows": [...] }` | `endpoint` / `connection`, `cassandra.{operation, query, params, statements, consistency}` |
| **`grpc`** | `0` | Decoded ProtoJSON (**camelCase** fields e.g. `json.fString`, `json.fInt32`; or error `{ "grpc_code": N, "grpc_status": "...", "message": "...", "details": [...] }`) | `endpoint`, `service: "pkg.Svc/Method"`, `proto` / `descriptor_set`, `message`, `metadata`, `tls` |
| **`grpc.server_streaming`** | `0` | `{ "messages": [ {...}, ... ], "count": N }` | Same as `grpc`, verifies method is actually server-streaming |
| **`ldap` / `ldaps`** | `0` | Search: `{ "entries": [...], "count": N, "result_code": 0 }` · Auth: `{ "authenticated": bool, "user_dn": "...", "result_code": N }` | `endpoint`, `ldap: { operation: search \| authenticate \| ping, filter, base_dn, scope, attributes, user_dn, password, tls }` |

> **Telemetry Redaction Across Protocols:** Both gRPC metadata (`authorization`) and LDAP step/config secrets (`password`, `bind_password`) are automatically masked as `"[REDACTED]"` in persisted `StepResult.request` traces while sending real credentials on the wire.

---

## Local Podman Lab Setup

Run these containers once to back all live Chapter 6 recipes locally:

```bash
podman network create atlasuri-net 2>/dev/null || true

# 1. PostgreSQL (port 5442) — seeded table cookbook_orders
podman exec atlasuri psql "postgres://appuser:appsecret123@localhost:5432/appdb" -c \
  "CREATE TABLE IF NOT EXISTS cookbook_orders (order_id TEXT PRIMARY KEY, customer_email TEXT NOT NULL, amount DOUBLE PRECISION NOT NULL, status TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());"

# 2. Zookeeper + Kafka (port 9092) — topic cookbook.orders.events
podman run -d --name atlasuri-zookeeper --network atlasuri-net -p 2181:2181 \
  -e ZOOKEEPER_CLIENT_PORT=2181 -e ZOOKEEPER_TICK_TIME=2000 \
  docker.io/confluentinc/cp-zookeeper:7.3.0
podman run -d --name atlasuri-kafka --network atlasuri-net -p 9092:9092 \
  -e KAFKA_BROKER_ID=1 -e KAFKA_ZOOKEEPER_CONNECT=atlasuri-zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://atlasuri-kafka:29092,PLAINTEXT_HOST://localhost:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  docker.io/confluentinc/cp-kafka:7.3.0
podman exec atlasuri-kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic cookbook.orders.events --partitions 1 --replication-factor 1

# 3. Cassandra (port 9042) — keyspace cookbook_ks + table order_audit
podman run -d --name atlasuri-cassandra --network atlasuri-net -p 9042:9042 \
  -e CASSANDRA_CLUSTER_NAME=AtlasuriCluster -e MAX_HEAP_SIZE=512M -e HEAP_NEWSIZE=128M \
  docker.io/library/cassandra:latest
podman exec atlasuri-cassandra cqlsh -e \
  "CREATE KEYSPACE IF NOT EXISTS cookbook_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}; CREATE TABLE IF NOT EXISTS cookbook_ks.order_audit (order_id text PRIMARY KEY, status text, amount double);"

# 4. gRPCBin (port 9000) & OpenLDAP (port 10389)
podman run -d --name atlasuri-grpcbin --network atlasuri-net -p 9000:9000 docker.io/kong/grpcbin:latest
podman run -d --name atlasuri-openldap --network atlasuri-net -p 10389:10389 docker.io/rroemhild/test-openldap:latest
```

---

## Layer 1 — HTTP → PostgreSQL CRUD Pipeline

### Recipe 6.1: HTTP Intake to PostgreSQL `INSERT`, `SELECT`, and `UPDATE`
- **Status:** `Verified`
- **Recipe File:** [`01_http_to_postgres_crud_pipeline.yaml`](../../cookbook/recipes/06_multi_protocol/01_http_to_postgres_crud_pipeline.yaml)

Mints a correlation `order_id` via HTTP `POST`, inserts a `PENDING` row into `cookbook_orders` using `RETURNING order_id, status`, selects it back by primary key, and transitions it to `CONFIRMED`, validating `json.row_count == 1` and `json.rows.0.status == "CONFIRMED"` at each step.

---

## Layer 2 — HTTP → PostgreSQL → Kafka Event Pipeline

### Recipe 6.2: Persisting Database State & Producing a Domain Event
- **Status:** `Verified`
- **Recipe File:** [`02_http_postgres_kafka_event_pipeline.yaml`](../../cookbook/recipes/06_multi_protocol/02_http_postgres_kafka_event_pipeline.yaml)

Demonstrates reliable state progression across HTTP intake, PostgreSQL insert (`PENDING`), Kafka event production to `cookbook.orders.events` (using a structured YAML `body:` serialized as JSON with W3C `traceparent` headers), and PostgreSQL confirmation (`PUBLISHED`).

**Verify the Kafka Event After Running:**
```bash
podman exec atlasuri-kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic cookbook.orders.events --from-beginning --timeout-ms 3000
```

---

## Layer 3 — gRPC Unary Calls, Metadata Merging & `expected_status`

### Recipe 6.3: Dynamic Proto Compilation, `authorization` Redaction & `NotFound` (`5`)
- **Status:** `Verified`
- **Recipe File:** [`03_grpc_unary_metadata_and_expected_errors.yaml`](../../cookbook/recipes/06_multi_protocol/03_grpc_unary_metadata_and_expected_errors.yaml)

Compiles [`cookbook/proto/grpcbin.proto`](../../cookbook/proto/grpcbin.proto) dynamically via `protox` at runtime, merges `config.grpc.metadata` (`authorization` + `x-client-suite`) with step-level `metadata` (`x-step-id`) on `HeadersUnary`, verifies `[REDACTED]` masking of `authorization` in telemetry traces, and asserts an expected `SpecificError` (`code: 5` → `json.grpc_status == "NotFound"`) via `expected_status: [5]`.

The unary step requires a reply with `expect_response: true`.
Its metric uses `response.ok` to record success.
The error step asserts `!response.ok` alongside gRPC status 5.

---

## Layer 4 — gRPC Server-Streaming & `DescriptorPool` Cache Reuse

### Recipe 6.4: Streaming Responses (`grpc.server_streaming`) Across Iterations
- **Status:** `Verified`
- **Recipe File:** [`04_grpc_server_streaming_and_descriptor_cache.yaml`](../../cookbook/recipes/06_multi_protocol/04_grpc_server_streaming_and_descriptor_cache.yaml)

Executes `grpcbin.GRPCBin/DummyServerStream` inside a 2-iteration `loop`, verifying `DescriptorPool` compilation cache reuse, collecting frames into `json.messages` + `json.count`, and asserting typed counts in a follow-up Rhai script step.

---

## Layer 5 — Pooled LDAP Search, Isolated Bind Auth & Error `49`

### Recipe 6.5: Directory Search, Direct-DN / Filter Auth & Pool Health Isolation
- **Status:** `Verified`
- **Recipe File:** [`05_ldap_search_authenticate_and_error_codes.yaml`](../../cookbook/recipes/06_multi_protocol/05_ldap_search_authenticate_and_error_codes.yaml)

Uses a pooled admin connection (`config.ldap`) to search `(uid=fry)`, checks `0`-match searches (`json.count == 0` still has `response.status == 0`), performs both direct-DN and filter-lookup `authenticate` operations on isolated ephemeral connections (never rebinding the admin pool!), validates `InvalidCredentials` (`49`) via `expected_status: [49]`, confirms the admin pool still searches cleanly afterward, and masks `password` / `bind_password` as `[REDACTED]` in traces.

---

## Layer 6 — Offline CI Mode: `ldap://noop` → HTTP Enrichment

### Recipe 6.6: Deterministic Offline Directory Checks
- **Status:** `Verified`
- **Recipe File:** [`06_ldap_noop_and_http_identity_enrichment.yaml`](../../cookbook/recipes/06_multi_protocol/06_ldap_noop_and_http_identity_enrichment.yaml)

Exercises `ldap://noop` for CI pipelines without a live directory server (`ping`, `search`, and `authenticate` all succeed locally with `json.noop == true`), passing the synthetic `noop_user_dn` downstream into HTTP payload enrichment.

---

## Layer 7 — HTTP → Cassandra CQL Write & Bounded `poll` Convergence

### Recipe 6.7: Verifying Cassandra Eventual Consistency Within a Temporal SLA
- **Status:** `Verified`
- **Recipe File:** [`07_http_to_cassandra_eventual_consistency.yaml`](../../cookbook/recipes/06_multi_protocol/07_http_to_cassandra_eventual_consistency.yaml)

Writes an audit record into Cassandra `cookbook_ks.order_audit` via CQL and polls `SELECT ... WHERE order_id = '${order_id}'` with `poll.until: ["json.row_count == 1"]` bounded by an end-to-end `within: { duration: 10s, since: create_order_http }` SLA gate.

---

## Layer 8 — 6-Protocol Enterprise Orchestration Capstone

### Recipe 6.8: LDAP + HTTP + PostgreSQL + Parallel Kafka & Cassandra + gRPC + Business SLA
- **Status:** `Verified`
- **Recipe File:** [`08_five_protocol_enterprise_orchestration.yaml`](../../cookbook/recipes/06_multi_protocol/08_five_protocol_enterprise_orchestration.yaml)

Chains every live network backend in one scenario:
1. `ldap` searches & authenticates `uid=fry`.
2. `http` intake mints `${order_id}`.
3. `postgres` inserts `PENDING` order.
4. `parallel` fans out simultaneously to `kafka` (`cookbook.orders.events`) and `cassandra` (`cookbook_ks.order_audit`).
5. `grpc` verifies fulfillment via `DummyUnary`.
6. `postgres` transitions order status to `COMPLETED`, emitting `track_metric: multi_protocol_tx_ok` gated by `validation.business_rules` (`multi_protocol_tx_rate >= 1.0`).

---

## Layer 9 — OLAP Arrow Flight & FlightSQL

### Recipe 6.9: Arrow Flight / FlightSQL `sql_info` and `noop` Validation
- **Status:** `Verified`
- **Recipe File:** [`09_arrow_flight_olap.yaml`](../../cookbook/recipes/06_multi_protocol/09_arrow_flight_olap.yaml)

Demonstrates `config.arrow_flight` defaults (`endpoint: flight://noop`, `max_bytes: 10485760`) with both `protocol: arrow_flight` (`operation: sql_info`) and the `protocol: flight_sql` alias (`operation: noop`). For live FlightSQL servers (such as DuckDB/GizmoSQL), point `endpoint` or `connection` at the gRPC endpoint and use `operation: query`, `update`, `ingest`, `do_get`, or `do_put`.

---

## Layer 10 — Azure Cosmos DB NoSQL

### Recipe 6.10: Cosmos DB NoSQL CRUD, Patch, Query, and Transactional Batch
- **Status:** `Verified`
- **Recipe File:** [`10_cosmos_nosql_crud_and_query.yaml`](../../cookbook/recipes/06_multi_protocol/10_cosmos_nosql_crud_and_query.yaml)

Demonstrates `config.cosmos` defaults (`endpoint: cosmos://noop`, `database`, `container`, `max_bytes`) and `create_item`, `read_item`, `patch_item` (`patch_strategy: auto`), parameterized `query_items`, `transactional_batch`, and `delete_item`.

### Recipe 6.11: Cosmos DB NoSQL File Feed and Faker Synthetic Writes
- **Status:** `Verified`
- **Recipe File:** [`11_cosmos_nosql_file_feed_and_faker.yaml`](../../cookbook/recipes/06_multi_protocol/11_cosmos_nosql_file_feed_and_faker.yaml)

Demonstrates pairing a finite JSON input file (`tests/fixtures/cosmos_input_data.json`) with a `faker` synthetic generator under `iterations: until_eof` to insert typed documents into Cosmos DB NoSQL.

---

## Layer 11 — Apache Solr & SolrCloud

### Recipe 6.12: Apache Solr Search, Facets, and `cursorMark`
- **Status:** `Verified`
- **Recipe File:** [`12_solr_search_and_facets.yaml`](../../cookbook/recipes/06_multi_protocol/12_solr_search_and_facets.yaml)

Demonstrates `config.solr` defaults (`endpoint: solr://noop`, `collection`, `max_bytes`), `ping`, `/select` with `q`, `fq`, `fl`, `sort`, classic faceting (`facet_fields`, `facet_mincount`), `json_facet`, and `cursorMark` deep paging.

### Recipe 6.13: Apache Solr File Feed, Faker, Atomic Updates, and XML Delete
- **Status:** `Verified`
- **Recipe File:** [`13_solr_writes_atomic_and_feed.yaml`](../../cookbook/recipes/06_multi_protocol/13_solr_writes_atomic_and_feed.yaml)

Demonstrates pairing `tests/fixtures/solr_input_data.json` with a `faker` synthetic generator under `iterations: until_eof` to index documents (`soft_commit`), apply atomic field updates (`set`, `add`, `inc`), and send raw XML `/update` deletes with explicit `commit: true`.

### Recipe 6.14: LDAP Core CRUD (`add`, `modify`, `delete`) & Uniform Aliases
- **Status:** `Verified`
- **Recipe File:** [`14_ldap_crud_and_tls.yaml`](../../cookbook/recipes/06_multi_protocol/14_ldap_crud_and_tls.yaml)

Demonstrates `create`/`add`, `search`, `modify`/`update`, and leaf `delete` with `rows`/`row_count`/`rows_affected` response aliases, leading-zero/Unicode attributes, and automatic `userPassword` redaction.

### Recipe 6.15: PostgreSQL Parameterized Writes & Atomic Transactions
- **Status:** `Verified`
- **Recipe File:** [`15_postgres_writes_and_transactions.yaml`](../../cookbook/recipes/06_multi_protocol/15_postgres_writes_and_transactions.yaml)

Demonstrates `config.postgres` defaults (`postgres://noop`), positional `$1` parameter binding (`params`), atomic multi-statement `transaction` blocks, and uniform `row_count`/`rows_affected`/`rows` responses.

### Recipe 6.16: Cassandra Parameterized Writes, LWT & Batch
- **Status:** `Verified`
- **Recipe File:** [`16_cassandra_writes_lwt_and_batch.yaml`](../../cookbook/recipes/06_multi_protocol/16_cassandra_writes_lwt_and_batch.yaml)

Demonstrates `config.cassandra` defaults (`cassandra://noop`), positional `?` parameter binding (`params`), lightweight transactions (`IF NOT EXISTS` / `applied`), `LOGGED` `BATCH` mutations, and configurable consistency levels.

---

## Fail-Loud Protocol Guardrails & Pitfalls

Verified by `cookbook_chapter_06_protocol_guardrails` in [`tests/cookbook_test.rs`](../../tests/cookbook_test.rs):

1. **LDAP Writes Require Explicit Target DN:** `add`/`create`, `modify`/`update`, and `delete` fail explicitly (`"requires 'ldap.dn'"` or `"requires 'ldap.entry'"`) if required fields are omitted.
2. **gRPC Non-Zero Codes Fail by Default:** Receiving `NotFound` (`5`) or any non-zero status fails immediately unless `expected_status: [5]` is declared.
3. **Server-Streaming Protocol Check:** Setting `protocol: grpc.server_streaming` on a unary RPC fails immediately (`"is not a server-streaming RPC"`), and client-streaming/bidi RPCs fail with `"Client-streaming and bidirectional gRPC RPCs are not yet supported"`.
4. **Kafka Requires `topic` (or `headers.topic`):** Omitting `topic` fails step validation cleanly before network dispatch.
5. **Cassandra Typed Rows & LWT Projection:** `CassandraExecutor` decodes typed CQL rows into `json.rows` (preserving leading-zero strings like `"00123"`), exposes `json.row_count` / `json.rows_affected`, and surfaces LWT `[applied]` as `json.applied`.

### Cassandra TLS and Cosmos DB

Use a Cassandra connection profile with a TLS profile.
Set `nodes` to the server host and port.
For Azure Cosmos DB, use its Cassandra endpoint and port 10350.
Set `auth_profile` to a credentials profile.
Use `env://` references for the username and password.
Set `tls_profile.domain_name` to the certificate name.
The connection uses the system CA certificates by default.
Add `ca_cert_path` for a private CA.
Set both `client_cert_path` and `client_key_path` for mutual TLS.

1. Create the connection profile and TLS profile shown in [the cookbook](../../COOKBOOK.md#cassandra-and-cosmos-db-tls).
2. Use the connection name in a Cassandra step.
3. Run the plan with `--profiles` and the profiles file path.


The live Cosmos DB regression reads `test.id` and does not change data.
Set `ATLASURI_TEST_CASSANDRA_TLS_NODE`, `ATLASURI_TEST_CASSANDRA_TLS_NAME`, and the TLS username and password environment variables.
Run `cargo test --test profiles_integration_test cosmos_cassandra_run_manager_tls_table_read -- --ignored`.

### LDAP with a private CA

1. Create a TLS profile with `ca_cert_path` or `ca_cert_pem`.
2. Reference the TLS profile from the LDAP connection.
3. Use an `ldaps://` endpoint, or set `starttls: true` in the TLS profile.
4. Run the LDAP step and check its result.

The server certificate must match the endpoint hostname or the configured `domain_name`.
For mutual TLS, add `client_cert_path` and `client_key_path` to the TLS profile.
Service account searches and isolated user binds use the same client identity.
The system CA certificates remain trusted.
Do not enable `insecure_skip_verify` in production.

### Event Hubs workload identity

1. Configure an `eventhub` connection with `azure_entra: { credential: workload_identity }`.
2. Supply `namespace` in the connection.
3. Configure the AKS workload identity environment variables and projected token file.
4. Grant the identity the required Event Hubs role.
5. Run the Event Hubs step.

The variables are `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, and `AZURE_FEDERATED_TOKEN_FILE`.
Profile values `client_id`, `tenant_id`, and `token_file_path` override the environment.
Atlasuri acquires the token before it connects to Event Hubs.
