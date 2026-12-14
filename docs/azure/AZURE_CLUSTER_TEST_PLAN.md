# Evento Azure Cluster Test Plan

## 1. Scope and Decisions

1. Test `evento` in cluster mode on Azure Kubernetes Service (AKS).
2. Use 2 Managers and up to 10 Workers.
3. Validate every adapter: `http`/`https`, `postgres` (`database`), `cassandra`, `kafka`, `ldap`/`ldaps`, `grpc`, `grpc.server_streaming`, `script`, `delay`, `poll`.
4. Validate every data source: `faker`, `csv`, `json`, `database`.
5. Bring up the mocked external services one at a time. Bring up a service only in the phase that needs it.
6. Run every phase in the same order: Prebuild data → Prebuild infrastructure → Functional test → Performance test → Observe → Record notes → Next phase.
7. Use the USE method (Utilization, Saturation, Errors) for every resource.
8. Start with the smallest resources. Increase the load in steps until a resource saturates.
9. Target 5,000 concurrent Virtual Users (VUs) on 10 Workers and 10,000 requests per second (req/s).
10. Do not stop at 10,000 req/s. Continue until the infrastructure cannot take more load. Record the limit of each resource profile.
11. Record the cost of every test window and of the full campaign.
12. Use the lowest tier of every product. Use Dev/Test options where Azure offers them.
13. Delete all resources at closeout.

## 2. Where the Mocked External Services Run

| Service | Hosting | Product and Tier | Reason |
|---|---|---|---|
| Evento storage database | Azure PaaS | Azure Database for PostgreSQL Flexible Server, Burstable `B1ms`, 32 GiB, server `evento-store-pg` | Managed, lowest tier. |
| SUT database (test data) | Azure PaaS | Second Flexible Server `B1ms`, server `evento-sut-pg` | Separate server gives clean USE data. The SUT load does not affect the evento storage. |
| HTTP SUT, high rate | AKS pod | `nginx:alpine` + `nginx-prometheus-exporter` (namespace `sut`) | Static responses. It must not be the bottleneck in capacity tests. |
| HTTP SUT, edge cases | AKS pod | `mccutchen/go-httpbin` (namespace `sut`) | Gives `/delay`, `/status`, `/xml`, `/html`, `/bytes`, `/anything`, `204`. |
| HTTP SUT, PaaS | Azure Functions | Flex Consumption plan, 512 MB instance memory, max instance count 40, Node.js HTTP triggers | Realistic serverless SUT. Also gives an OAuth2 token mock. |
| Kafka | Azure PaaS | Azure Event Hubs, Standard tier (Kafka endpoint `:9093`, SASL/PLAIN + TLS) | Approved by gate G-1. |
| Cassandra | Azure PaaS | Azure Cosmos DB for Apache Cassandra, Serverless (port `10350`, auth + TLS) | Approved by gate G-2. |
| LDAP / LDAPS | Open-source IaaS | `bitnami/openldap` on `evento-mocks-vm` | Microsoft Entra Domain Services costs too much. |
| gRPC | Open-source IaaS | `moul/grpcbin` on `evento-mocks-vm` | Azure Functions does not support gRPC. |

NOTE: `evento-mocks-vm` is Ubuntu 24.04, `Standard_B2s` or `Standard_B1ms` (private IP only, Docker Compose) for OpenLDAP and grpcbin only. It also runs `node-exporter` and `cadvisor` for Prometheus.

## 3. Azure Infrastructure Profile

1. Use region `centralus` for all resources. This prevents cross-region egress cost and latency.
2. Use one resource group: `rg-evento-perf`.
3. Put these tags on the resource group and on every resource: `project=evento`, `env=perf`, `owner=georgeatluri`, `campaign=azperf-2026-12`.
4. Use one VNet `vnet-evento-perf` (10.40.0.0/16) with these subnets:
   1. `snet-aks` 10.40.0.0/20 (AKS nodes).
   2. `snet-mocks` 10.40.16.0/24 (`evento-mocks-vm`).
   3. `snet-pg` 10.40.17.0/24 (delegated to PostgreSQL Flexible Server, private access).
5. Use Azure Container Registry, Basic tier: `acrevento<suffix>`. Attach it to AKS.
6. Use AKS, Free tier (no SLA, Dev/Test). Use Azure CNI Overlay. Use Kubernetes RBAC with local accounts for the test.
7. Create these node pools:

| Pool | VM SKU | Count | Use |
|---|---|---|---|
| `sys` | `Standard_D2alds_v6` (2 vCPU, 4 GiB, On-Demand) | 1 | System pods and observability stack. |
| `mgr` | `Standard_D2alds_v6` (2 vCPU, 4 GiB, On-Demand) | 1 | 2 Manager pods. |
| `wrk` | `Standard_D2alds_v6` (2 vCPU, 4 GiB, Spot ~$0.02/hr) | 1, autoscale to 6 | Worker pods (2 per node). Approved by gate G-4. |
| `sut` | `Standard_D2alds_v6` (2 vCPU, 4 GiB, Spot ~$0.02/hr) | 1, autoscale to 2 | nginx and go-httpbin. |

8. Do not use burstable (B-series) VMs for Workers or for the HTTP SUT. CPU credits run out under load and give false results.
9. Do not enable Container Insights or Log Analytics. Ingestion cost is high. Use the self-hosted observability stack (section 5).
10. Build the container images in ACR with `az acr build --platform linux/amd64`.

CAUTION: The Mac builds `arm64` images by default. AKS `D2as_v5` nodes are `amd64`. A local image will not start on AKS.

11. Use a new Kustomize overlay `k8s/overlays/aks`. It must set these values:
    1. The image: `acrevento<suffix>.azurecr.io/evento:<git-sha>` and `imagePullPolicy: IfNotPresent`.
    2. `DATABASE_URL` points to `evento-store-pg` with `sslmode=require`.
    3. New values for `EVENTO_MASTER_KEY` and `EVENTO_WORKER_TOKEN`. Do not use the dev values in `k8s/base/secrets.yaml`.
    4. Manager args add `--max-active-vus 6000` and `--max-concurrent-runs 10`.
    5. Manager resources: requests 500m/1Gi, limits 1500m/2Gi.
    6. Worker args `--max-vus` per worker profile (section 16.3).
    7. Node affinity: Managers on `mgr`, Workers on `wrk`, SUT on `sut`.
    8. Pod anti-affinity: 2 Managers never on the same node when `mgr` has 2 nodes.

## 4. Capacity Pre-Checks

1. Check the regional vCPU quota with the Azure MCP `quota` tool before Phase 1.
2. Current `centralus` quota check: `Standard_D2alds_v6` = 10 vCPUs (5 nodes), `Standard_D2as_v5` = 0 vCPUs, `Standard_B1ms` = 10 vCPUs.
3. Peak 10-worker test needs: `Daldsv6` family ≥ 20 vCPUs (10 nodes across `sys`, `mgr`, `wrk`, `sut`). Check Spot (low-priority) vCPU quota too.
4. Request a quota increase for `Standard_Daldsv6` (or cap early phases at 5 nodes = 10 vCPUs until approved).

WARNING: PostgreSQL Flexible `B1ms` has `max_connections` = 50. 2 Managers with large pools can use all connections. Set the Manager pool size so that 2 × pool size ≤ 40.

## 5. Observability and Profiling Stack

### 5.1 Metrics

1. Install `kube-prometheus-stack` (Helm) on the `sys` pool. It gives Prometheus, Grafana, node-exporter, kube-state-metrics and cAdvisor metrics.
2. Set Prometheus retention to 7 days. Set scrape interval to 15 s. Use 5 s for the Manager `/metrics` during load phases.
3. Scrape these targets:
   1. Manager `GET /metrics` on port 8080 (all `evento_*` metrics).
   2. nginx SUT through `nginx-prometheus-exporter`.
   3. `evento-mocks-vm` node-exporter, cadvisor and kafka-exporter over the private IP.
4. Collect Azure platform metrics with Grafana's Azure Monitor data source (no ingestion cost):
   1. PostgreSQL: CPU %, memory %, IOPS, active connections, CPU credits remaining.
   2. Load balancer: SNAT connection count, allocated SNAT ports, used SNAT ports.
   3. VM: CPU credits remaining.
   4. Functions: execution count, instance count, HTTP 429 and 5xx.
5. Import `deploy/grafana/evento-dashboard.json` (includes the **"Data Feeds & Worker Cache"** row for `evento_data_feed_rows_leased_total`, `evento_data_feed_cache_requests_total`, `evento_data_feed_lease_duration_seconds`, and `evento_data_feed_stream_bytes_total`) and apply `deploy/grafana/evento-alerts.yaml`.
6. **Multi-Manager HA Data Feeds (`EVENTO_FEED_STORE_URL` / RWX PVC):**
   1. Set `EVENTO_FEED_STORE_URL=az://<container>/<prefix>` (backed by Azure Blob Storage via Managed/Workload Identity) or mount an Azure Files ReadWriteMany (RWX) PVC at `EVENTO_FEEDS_DIR=/var/lib/evento/feeds` on Managers (and optional ReadOnlyMany `EVENTO_SHARED_FEEDS_DIR` on Workers to eliminate `StreamDataSource` gRPC egress).
   2. Set `EVENTO_MAX_FEED_BYTES` (default `2147483648`, 2 GiB) for large uploaded datasets via `POST /api/v1/data-sources`.

NOTE: Workers have no HTTP port. Worker step metrics (and `evento_data_feed_cache_requests_total` / `evento_data_feed_stream_bytes_total{direction="rx"}` counters) reach the Manager through heartbeats. Worker CPU and memory come from cAdvisor and kube-state-metrics.

### 5.2 Profiling

1. Build a second image `evento:<git-sha>-prof` with debug symbols and frame pointers (gate G-3 approves this change):
   1. Add a Cargo profile `[profile.profiling]` with `inherits = "release"`, `debug = "line-tables-only"`, `strip = false`.
   2. Add `ARG CARGO_PROFILE=release` and `ARG RUSTFLAGS` to the `Dockerfile`. Build with `RUSTFLAGS="-C force-frame-pointers=yes"`.
2. Continuous eBPF profiling (no code change in evento):
   1. Install Grafana Pyroscope (single binary) on `sys`.
   2. Install Grafana Alloy as a DaemonSet with the `pyroscope.ebpf` component. It needs privileged pods. AKS Ubuntu nodes have kernel 5.15 or later with BTF.
   3. Filter targets to namespaces `evento` and `sut`.
   4. Use the `-prof` image for Managers and Workers in profiling runs. Without symbols, the flame graphs show only addresses.
3. On-demand `perf` flame graphs:
   1. Build a small image `perf-tools` (Debian + `linux-perf` + `inferno`). Push it to ACR.
   2. Attach it: `kubectl debug -it <pod> -n evento --image=<acr>/perf-tools --target=evento-worker --profile=sysadmin`.
   3. Record: `perf record -F 99 -g -p 1 -- sleep 60`.
   4. Convert: `perf script | inferno-collapse-perf | inferno-flamegraph > <pod>-<test-id>.svg`.
   5. Copy the SVG out with `kubectl cp`.
4. `cargo flamegraph` (local, single process):
   1. Use it in Phase 0 to get a single-process baseline: `cargo flamegraph --profile profiling --bin evento -- run -f <scenario>.yaml`.
   2. Run it against the local `docker-compose.yaml` services.
   3. On macOS it uses DTrace and needs `sudo`. If System Integrity Protection blocks DTrace, run it on a Linux host instead.
5. In-process profiling `[PLANNED / NOT YET IMPLEMENTED]` (gate G-5):
   1. `tokio-console` through `console-subscriber` behind a cargo feature and `--cfg tokio_unstable`.
   2. A `pprof` CPU and heap endpoint on the Manager admin port.
   3. A `--debug-port` on the Worker for `/metrics` and `pprof`.
   4. This is an evento feature. It needs tests in `tests/`, a `DSL_SPECIFICATION.md` update, and the user's answers on edge cases before work starts.

### 5.3 Cost Tracking

1. Create an Azure budget on `rg-evento-perf`: 20 USD per run target (campaign cap 20 USD per session, alerts at 50 %, 80 % and 100 %). Approved by gate G-6.
2. Stop/deallocate AKS (`az aks stop`), `evento-mocks-vm`, and PostgreSQL Flexible Servers between test sessions so idle charges stay near zero.
2. Install OpenCost (Helm) on `sys`. It gives live cost per namespace, pod and node from Azure list prices.
3. Write `scripts/azure/cost_window.py`. Inputs: start time, end time, test id. Steps:
   1. List resources in `rg-evento-perf` with `az resource list`.
   2. Get unit prices from the Azure Retail Prices API (`https://prices.azure.com/api/retail/prices`, no auth) or the Azure MCP `pricing` tool.
   3. Get node counts over the window from Prometheus (`kube_node_info`).
   4. Get Functions execution count and GB-seconds from Azure Monitor.
   5. Write `cost.json` with cost per resource, total cost, cost per hour, cost per million requests and cost per 1,000 VU-hours.
4. Run `cost_window.py` at the end of every test. Put the result in the test notes.
5. Reconcile with Azure Cost Management (Azure MCP or `az costmanagement query`, group by resource and meter) after each test day and 48 hours after closeout. Cost Management data has 8 to 24 hours of delay.
6. Record the difference between the estimate and the actual cost.

NOTE: If the subscription is an Azure Dev/Test offer, the prices are lower. Record the offer type in the campaign log.

## 6. USE Checklist (Every Test)

| Resource | Utilization | Saturation | Errors |
|---|---|---|---|
| Worker CPU | `container_cpu_usage_seconds_total` ÷ limit | CFS throttled periods ÷ total periods; evento worker overload flag (85 % CPU) | Pod restarts |
| Worker memory | working set ÷ limit | major page faults; overload flag (85 % memory) | `OOMKilled` |
| Manager CPU/memory | same as Worker; `evento_process_cpu_percent`, `evento_process_memory_used_bytes` | `evento_queued_runs`, `evento_queued_vus`, heartbeat RPC latency | `evento_lost_shards_total`, HTTP 5xx on `evento_http_requests_total` |
| Cluster VU capacity | `evento_cluster_active_vus` ÷ `evento_cluster_vu_capacity` | `evento_queued_vus` > 0 | runs in `Failed` state |
| Node network | bytes/s ÷ SKU bandwidth | TCP retransmits; SNAT ports used ÷ allocated | connection reset/refused errors in step results |
| Node CPU/memory | node-exporter CPU and memory | load average ÷ vCPU | kernel OOM events |
| Evento storage PG | CPU %, memory %, IOPS | active connections ÷ 50; CPU credits | connection refused, query timeouts in Manager logs |
| SUT PG | same | same | same |
| nginx SUT | CPU ÷ limit | `nginx_connections_waiting` | 5xx |
| Azure Functions | instance count ÷ 40 | HTTP 429 | 5xx |
| `evento-mocks-vm` | CPU, memory, disk IOPS | CPU credits remaining; Kafka request queue; Cassandra pending tasks | broker/CQL/LDAP errors |
| Evento client view | `rate(evento_steps_total[30s])` | p99 of `evento_step_duration_seconds` | `evento_steps_total{status="failed"}` ÷ total |

## 7. Test Record Format

1. Put notes in `docs/azure/results/<phase>/<test-id>/notes.md`. Commit the notes.
2. Put large files (flame graph SVGs, Prometheus snapshots, run JSON) in `perf-results/<phase>/<test-id>/`. Add `perf-results/` to `.gitignore`.
3. Use these fields in every `notes.md`:
   1. Date and time (UTC), git SHA, image digest.
   2. Infrastructure profile (node pools, counts, SKUs, pod limits, Worker `--max-vus`).
   3. Script file name, VUs, ramp-up, pacing (`delay`), duration.
   4. Functional result: pass/fail per check, `run_id`, shard count, distinct Workers.
   5. Performance result: req/s, p50, p95, p99, error %.
   6. USE table (section 6) with values.
   7. Bottleneck: the first resource that saturated, with the proof.
   8. Flame graph links.
   9. Cost: `cost.json` total and cost per million requests.
   10. Observations and defects (link GitHub issues).
   11. Decision: go to the next test, or repeat.

## 8. Phase Flow

```mermaid
flowchart LR
  P0["P0 Preflight"] --> P1["P1 Core platform"]
  P1 --> P2["P2 HTTP in AKS"]
  P2 --> P3["P3 HTTP on Functions + auth/TLS"]
  P3 --> P4["P4 Postgres + data sources"]
  P4 --> P5["P5 Kafka"]
  P5 --> P6["P6 Cassandra"]
  P6 --> P7["P7 LDAP/LDAPS"]
  P7 --> P8["P8 gRPC"]
  P8 --> P9["P9 Multi-protocol + DSL sweep"]
  P9 --> P10["P10 Resilience and chaos"]
  P10 --> P11["P11 Single-Worker profiles"]
  P11 --> P12["P12 Scale-out and saturation"]
  P12 --> P13["P13 Protocol load, soak, Manager stress"]
  P13 --> P14["P14 Closeout"]
```

## 9. Phase 0 — Preflight and Guardrails

1. Prebuild data:
   1. Create `tests/azure/data/customers.csv` (10,000 rows). Include leading-zero IDs (`"00123"`), Unicode names and special URL/JSON characters.
   2. Create `tests/azure/data/products.json` (1,000 objects) and `orders.ndjson` (1,000 lines).
   3. Create `tests/azure/sql/sut_seed.sql`: tables `customers` (100,000 rows), `orders`, `inventory`.
   4. Create `tests/azure/cql/seed.cql`, `tests/azure/ldif/users.ldif` (1,000 users, 20 groups).
2. Prebuild infrastructure:
   1. Install `az`, `kubectl`, `kubelogin`, `helm`, `kustomize`.
   2. Do the quota check (section 4).
   3. Create the resource group with tags and the budget (section 5.3).
3. Functional test:
   1. Run `cargo test` locally. All tests must pass.
   2. Run `./scripts/kind-smoke.sh` on the local kind cluster. All checks must pass.
4. Performance test: run `cargo flamegraph` on a single-process HTTP scenario (500 VUs, `delay: 450ms`) against local `httpbin`.
5. Observe: record single-process req/s and the top 5 frames of the flame graph.
6. Notes: write `docs/azure/results/p0/baseline/notes.md`.
7. Exit criteria: tests green, quota approved, budget active.

## 10. Phase 1 — Core Platform

1. Prebuild data: none.
2. Prebuild infrastructure:
   1. Create the VNet, ACR Basic, `evento-store-pg` (private access, database `evento`).
   2. Create AKS with pools `sys`, `mgr`, `wrk` (1 node). Do not create `sut` yet.
   3. Install kube-prometheus-stack, Pyroscope, Alloy, OpenCost.
   4. Build and push `evento:<sha>`, `evento:<sha>-prof` and `perf-tools`.
   5. Apply `k8s/overlays/aks` with 2 Managers and 3 Workers (`--max-vus 100`).
3. Functional test:
   1. Copy `scripts/kind-smoke.sh` to `scripts/azure/aks-smoke.sh`. Change only the cluster context and the SUT URL.
   2. Run the topology checks: 2 Managers online, exactly 1 scheduler leader, 3 Workers online.
   3. Run a 12-VU live run (`mock_strategy: disabled`) against an in-cluster target. The run must use ≥ 2 shards on ≥ 2 Workers.
   4. Open the Admin UI with `kubectl port-forward svc/evento-manager 8080:8080`. Check the Cluster tab.
4. Performance test: idle for 30 minutes.
5. Observe: idle CPU and memory of Managers and Workers; idle storage PG connections; idle cost per hour from OpenCost and `cost_window.py`.
6. Notes: idle baseline and platform cost per hour.
7. Exit criteria: smoke green, metrics visible in Grafana, flame graphs visible in Pyroscope.

## 11. Phase 2 — HTTP Adapter (In-Cluster SUT)

1. Prebuild infrastructure: add the `sut` pool. Deploy nginx (routes `/ok`, `/health`, `/fail`, `/large` 1 MB, `/xml`, `/html502`, `/empty204`, `stub_status`) and go-httpbin.
2. Prebuild data: `customers.csv` in a ConfigMap mounted on the Managers.

CAUTION: A ConfigMap is limited to 1 MiB. Evento uploads CSV/JSON data sources up to 25 MiB. For files larger than 1 MiB, use an init container that downloads the file to an `emptyDir` on the Manager.

3. Functional test (distributed, `mock_strategy: disabled`):
   1. Run cookbook chapters 01 (HTTP), 02 (Rhai), 03 (control flow), 08 (modularity), 09 (negative and guardrails) against the in-cluster SUT.
   2. Test methods GET/POST/PUT/PATCH/DELETE, `params`, headers, `expected_status`, `fail_on_http_error`, redirects, `step_timeout`.
   3. Test payloads: JSON, XML, HTML 502, plaintext, `204` empty body, 1 MB body.
   4. Test multi-VU `VuContext` isolation across shards (cookies, extracted variables).
   5. Test secret redaction in stored traces.
   6. Test that failures are loud: unresolved loop source, bad expression, misspelled key.
4. Performance test: 100 VUs, `delay: 450ms`, 3 minutes, on 3 Workers.
5. Observe: USE table; Worker flame graph from Pyroscope.
6. Notes and exit: all checks pass; req/s ≈ VUs ÷ (latency + 0.45 s).

## 12. Phase 3 — HTTP on Azure Functions, Auth and TLS Profiles

1. Prebuild infrastructure:
   1. Create a Storage account (Standard LRS) and a Function App (Flex Consumption, 512 MB, max 40 instances).
   2. Deploy Node.js functions: `/ok`, `POST /orders` (echo with id), `/slow?ms=`, `/fail?rate=`, `/xml`, `POST /oauth/token` (client credentials mock).
2. Prebuild data: environment `azperf` with an HTTP connection profile, an `oauth2_client_credentials` auth profile, a TLS profile, and scoped global variables.
3. Functional test:
   1. Run cookbook chapters 10 (profiles, auth, TLS) and 11 (global variables) against the Function App.
   2. Check single-flight token caching and 401 refresh.
   3. Check HTTPS with the public CA.
4. Performance test: 50 → 100 → 200 VUs, `delay: 450ms`.
5. Observe: Function instance count, cold-start latency in p99, HTTP 429, SNAT ports on the AKS outbound load balancer.

WARNING: All requests to the Function App leave AKS through the outbound load balancer. Many new connections can use all SNAT ports. Watch "used SNAT ports". Keep HTTP keep-alive on.

6. Notes and exit: record the Functions req/s at first 429 and the Functions cost per million requests.

## 13. Phases 4 to 8 — Adapters on PaaS and IaaS

### 13.1 Phase 4 — Postgres Adapter and Data Sources

1. Prebuild infrastructure: create `evento-sut-pg` (`B1ms`, private access, database `sut`).
2. Prebuild data: load `sut_seed.sql`.
3. Functional test:
   1. `protocol: database` SELECT, INSERT, UPDATE with `${$context.*}` values.
   2. `data_sources` of type `database` (Postgres), `csv`, `json` (array, object, NDJSON), `faker` with `from_source(...)`.
   3. `sampling` `sequential`, `random`, `shuffle`; wrap-around on exhaustion.
   4. `${$data_sources.<name>}` in `loop.from`; `data_source_rows()` in Rhai.
   5. Negative: unreachable database and missing file must fail the run before VUs start.
   6. Verify how a `database` data source behaves in distributed mode. The Manager uploads only CSV/JSON. Record which component opens the connection.
4. Performance test: 20 → 40 → 80 VUs, simple indexed SELECT.
5. Observe: SUT PG CPU, connections ÷ 50, CPU credits.
6. Notes and exit: record SUT PG req/s at saturation for `B1ms`.

### 13.2 Phase 5 — Kafka (Azure Event Hubs, SASL/TLS)

1. Prebuild infrastructure:
   1. Create an Azure Event Hubs Namespace (Standard tier, 1 Throughput Unit, Kafka enabled) in `centralus`.
   2. Create Event Hubs (topics) `orders.new` (6 partitions) and `payments.events` (3 partitions).
   3. Create a shared access policy (Send + Listen) and store the connection string as an encrypted `auth_profile` (`credentials` with username `$ConnectionString` and password = connection string) plus a `kafka` connection profile (`brokers: ["<ns>.servicebus.windows.net:9093"]`, `tls: {}`).
2. Functional test:
   1. Produce JSON messages with `${$context.*}` and `faker` values over SASL_SSL (`:9093`).
   2. Verify incoming message counts in Azure Event Hubs metrics.
   3. Negative: invalid SASL password, missing TLS, and unknown topic must fail loudly.
   4. `mode: observe` is `[PLANNED / NOT YET IMPLEMENTED for live Kafka]`. Test it only with step mocks.
3. Performance test: 50 → 100 → 200 VUs, small messages, no `delay`.
4. Observe: Event Hubs incoming messages/s, throttled requests, and TU utilization.
5. Notes and exit: messages per second at 1 TU saturation.

### 13.3 Phase 6 — Cassandra (Azure Cosmos DB for Apache Cassandra, Auth + TLS)

1. Prebuild infrastructure:
   1. Create an Azure Cosmos DB account with Apache Cassandra API in Serverless capacity mode in `centralus`.
   2. Configure a `cassandra` connection profile (`nodes: ["<account>.cassandra.cosmos.azure.com:10350"]`, `keyspace: "evento_sut"`, `auth_profile` with Cosmos DB username/primary password, `tls: {}`).
2. Prebuild data: load `seed.cql` (keyspace `evento_sut`, table `orders`).
3. Functional test: CQL INSERT and SELECT over TLS + auth; negative wrong password, negative closed port; Unicode values.
4. Performance test: 20 → 40 → 80 VUs.
5. Observe: Cosmos DB RU/s consumption, HTTP 429 / CQL overloaded errors, and client p99 latency.
6. Notes and exit: CQL operations per second and RU cost per million operations.

### 13.4 Phase 7 — LDAP and LDAPS

1. Prebuild infrastructure:
   1. Create `evento-mocks-vm` (`Standard_B1ms`, private IP only) in `snet-mocks` with NSG allowing only `snet-aks` to ports 389, 636, 9000, 9001, and exporter ports.
   2. Start OpenLDAP with a self-signed CA for LDAPS on port 636.
2. Prebuild data: load `users.ldif`. Create a TLS profile with the CA.
3. Functional test: bind, search (scopes, filters, attributes), LDAPS with the TLS profile, wrong password, wrong CA. Check that `bind_password` is redacted.
4. Performance test: 20 → 40 → 80 VUs, search only.
5. Notes and exit: LDAP searches per second at saturation.

### 13.5 Phase 8 — gRPC

1. Prebuild infrastructure: start `moul/grpcbin` (plaintext 9000, TLS 9001).
2. Prebuild data: copy the grpcbin `.proto` files to `tests/azure/proto/`.
3. Functional test:
   1. Unary call with Server Reflection.
   2. Unary call with `proto:` file and with `descriptor_set`.
   3. `grpc.server_streaming`; check `json.count`.
   4. TLS on 9001; non-zero status codes; `metadata` redaction.
   5. Client and bidirectional streaming must fail with the documented error.
4. Performance test: 50 → 100 → 200 VUs, unary.
5. Notes and exit: gRPC calls per second at saturation.

NOTE: If grpcbin does not support Server Reflection, use the `proto:` file mode only and record it.

## 14. Phase 9 — Multi-Protocol Orchestration and DSL Sweep

1. Prebuild data: all data from Phases 4 to 8.
2. Functional test:
   1. Run cookbook chapters 04 (mocking and chaos), 05 (data sources), 06 (multi-protocol), 07 (load metrics and SLA) in distributed mode.
   2. Run an e-commerce flow: HTTP order (Functions) → Postgres insert → Kafka publish → Cassandra write → LDAP lookup → gRPC call → `poll` on order status.
   3. Use `parallel`, nested `loop`, `retry` with backoff, `async` and `wait_for`, `within`, `track_metric` with dimensions.
   4. Check `RunSummary.custom_metrics` and per-step percentiles.
3. Performance test: 200 VUs for 10 minutes, `delay: 1s`.
4. Observe: which component reaches saturation first in a mixed flow.
5. Notes and exit: all flows pass on all Workers.

## 15. Phase 10 — Resilience and Chaos

Do each drill during a 9-VU, 45 s live run. Record the run state and the logs.

1. Kill 1 Worker pod. Expected: run `Failed` or `Cancelled`, `evento_lost_shards_total` increases, Worker comes back.
2. Scale Workers 3 → 5 → 3. Expected: available Workers match.
3. Rolling restart of Managers. Expected: exactly 1 new leader, API continues.
4. Scale Managers to 0 for 36 s. Expected: Worker log contains "manager dead-man's switch triggered".
5. Stop `evento-store-pg` for 2 minutes. Expected (gate G-7): abandon the run and deallocate worker shards cleanly; Manager fails loudly and recovers after restart. Record the behavior.
6. Stop the Kafka container mid-run. Expected: Kafka steps fail with explicit errors.
7. Block `snet-mocks` with an NSG deny rule mid-run. Expected: timeouts recorded as failures, not success.
8. If Spot is used: simulate eviction with `az vmss simulate-eviction`. Expected: same as drill 1.

## 16. Phases 11 to 13 — Capacity and Saturation (USE Method)

### 16.1 Load Model

1. Evento uses a closed model. Each VU loops the scenario.
2. Use a `delay` step for pacing. Rate per VU ≈ 1 ÷ (latency + delay).
3. With `delay: 450ms` and ~50 ms latency, 5,000 VUs give ~10,000 req/s.
4. Generate each step's YAML with a runner script `scripts/azure/load_step.py`. Inputs: VUs, delay, duration, target. Use `trace_mode: off` and `mock_strategy: disabled`.
5. Each load step: `ramp_up: 60s`, `duration: 3m`. Measure only the last 2 minutes.
6. Increase load by × 1.5 per step. Near the knee, use + 10 % steps.

### 16.2 Stop Rules per Step

Stop a series and record the knee when any one is true:

1. Error rate > 1 % for 60 s.
2. p99 latency > 3 × the Phase 2 baseline.
3. Throughput rises < 5 % when load rises 25 %.
4. A pod restarts or is `OOMKilled`.
5. The Worker overload flag (85 % CPU or memory) stops shard placement.
6. The running cost reaches 80 % of the budget.

After a stop, add one notch of the saturated resource (one more node, larger limit, or larger tier). Repeat the series. Stop after 5 repeats or at the budget.

### 16.3 Phase 11 — Single-Worker Profiles

1. Use 1 Worker on 1 `wrk` node. Target: nginx `/ok`.
2. Test these profiles:

| Profile | CPU request/limit | Memory request/limit | `--max-vus` |
|---|---|---|---|
| W-S | 500m / 500m | 512Mi / 512Mi | 250 |
| W-M | 750m / 1000m | 1Gi / 1Gi | 500 |
| W-L | 1700m / 1800m | 2Gi / 2Gi | 1000 |

3. For each profile, step VUs 50 → 75 → 112 → … with `delay: 450ms`. Then repeat with `delay: 0` to find the raw CPU limit.
4. Record: max req/s, max VUs, req/s per vCPU, memory per VU, p99 at the knee.
5. Take a `perf` flame graph at the knee for each profile.
6. Choose the profile for Phase 12. The default is W-M (2 Workers per `D2as_v5` node).

### 16.4 Phase 12 — Scale-Out to 5,000 VUs and Beyond 10,000 req/s

1. Use the chosen profile. Step Workers 1 → 2 → 4 → 6 → 8 → 10. Scale `wrk` nodes with the autoscaler.
2. At each Worker count, run 500 VUs per Worker with `delay: 450ms`.
3. Check linear scaling: req/s per Worker must stay within 10 %.
4. At 10 Workers, run 5,000 VUs. Target ≈ 10,000 req/s.
5. Then reduce `delay` (450 → 300 → 200 → 100 → 50 → 0 ms) until a stop rule triggers.
6. Find the bottleneck with the USE table. Candidates: Worker CPU, Manager heartbeat ingestion, storage PG writes, nginx SUT, node network, SNAT.
7. Take flame graphs of 1 Manager and 2 Workers at the knee.
8. Record the "profile limit": max req/s, VUs, bottleneck, cost per hour, cost per million requests.

### 16.5 Phase 13 — Protocol Load, Soak and Manager Stress

1. Protocol load: repeat the Phase 12 method for `database`, `kafka`, `grpc` and Functions HTTP. The PaaS/IaaS service is the expected bottleneck. Record the limit of each tier.
2. Resize `evento-mocks-vm` to `Standard_D4as_v5` for Kafka and Cassandra load. B-series CPU credits give false results. Resize it back after.
3. Soak: 60 minutes at 70 % of the Phase 12 knee. Check that Manager and Worker RSS do not grow, connections do not leak, and req/s does not drop.
4. Manager stress:
   1. 10 concurrent runs of 500 VUs.
   2. 200 small runs submitted in 60 s.
   3. `trace_mode: failures_only` against `full` (where allowed) at 1,000 VUs. Record the storage PG write load.

## 17. Phase 14 — Closeout

1. Export Grafana dashboards and snapshots to `perf-results/`.
2. Export run summaries with `GET /api/v1/tests/runs/<id>/summary` for every test id.
3. Run `cost_window.py` for the full campaign.
4. Write `docs/azure/results/SUMMARY.md`: profile limits, bottlenecks, defects, cost per profile, recommendations.
5. Delete the resource group: `az group delete -n rg-evento-perf --yes`.
6. Check that the AKS node resource group (`MC_*`) is gone.
7. Check that no disks, public IPs or network watchers from the campaign remain (Azure MCP `group_resource_list`).
8. Delete the budget.
9. After 48 hours, reconcile actual cost in Cost Management. Record the final cost in `SUMMARY.md`.

CAUTION: `az group delete` removes all data. Export all results before step 5.

## 18. Known Gaps Found During Planning

1. Kafka executor has no SASL/TLS. The `eventhub` protocol alias cannot connect to Azure Event Hubs.
2. Kafka `mode: observe` is not live.
3. Cassandra auth and TLS support is not verified. Cosmos DB Cassandra API needs both.
4. Workers expose no `/metrics` or debug port.
5. The behavior of `database` data sources in distributed mode is not documented.
6. Base Worker `--max-vus 100` and Manager memory limit 512Mi are too small for 5,000 VUs.
7. The release image has no debug symbols. eBPF and `perf` flame graphs need the profiling image.

## 19. Decision Gates (Resolved)

1. G-1: **Resolved** — Add SASL/TLS to the Kafka executor and use Azure Event Hubs (Standard tier).
2. G-2: **Resolved** — Add auth/TLS to the Cassandra executor and use Azure Cosmos DB for Apache Cassandra (Serverless).
3. G-3: **Resolved** — Approved `[profile.profiling]` in `Cargo.toml` and build args in `Dockerfile`.
4. G-4: **Resolved** — Use Spot VMs `Standard_D2alds_v6` (2 vCPUs, 4 GiB) for worker/SUT pools.
5. G-5: **Resolved** — Deferred to `BACKLOG.md` item 25 for both Manager and Worker.
6. G-6: **Resolved** — Keep cost as low as possible: target < 20 USD per run; stop/deallocate between sessions.
7. G-7: **Resolved** — Abandon the run and deallocate when the storage database goes offline mid-run.
