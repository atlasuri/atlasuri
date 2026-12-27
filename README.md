<div align="center">
<h1>
  <img src="./atlasuri-asset-library/assets/icons/adaptive/atlasuri-mark.svg" alt="atlas-uri logo" /> atlas-uri
</h1>
</div>
<div class="title-block" style="text-align:center;" align="center">

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**[Cookbook](./COOKBOOK.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[eDSL Spec](./DSL_SPECIFICATION.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Architecture](./ARCHITECTURE.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Wiki](./wiki/Home.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Website](https://atlasuri.dev)**

</div>

**atlas-uri** (pronounced *"atlas U-R-I"*) is an open-source, AI-native integration, chaos, and performance testing platform for distributed systems. Model complex workflows in declarative YAML, virtualize dependencies, and execute tests via CLI, Admin UI, or AI agents (MCP) from a single high-throughput binary.

## Why atlas-uri?

**Consolidate your testing stack and ship distributed systems faster.** Enterprise architectures span microservices, event streams, and specialized data stores, yet validation remains fragmented across brittle scripts, standalone mock servers, and heavy load generators. **atlas-uri** replaces that tool sprawl with one unified engine:

- **Eliminate dependency bottlenecks:** Shift validation left by simulating unbuilt or degraded services with step-level mocks, realistic synthetic data, and controlled fault injection—removing cross-team blockers before deployment.

- **Verify end-to-end transactions across 10+ protocols:** Validate business workflows spanning HTTP, gRPC, Kafka, PostgreSQL, Cassandra, Cosmos DB, LDAP, Solr, and Arrow Flight within a single stateful scenario.
- **Accelerate coverage with AI coding agents:** Built-in Model Context Protocol (MCP) support lets AI agents author, validate, and execute test plans autonomously—expanding test coverage.
- **Scale from local CI/CD to elastic clusters:** Deploy with zero external dependencies using embedded SQLite, or scale horizontally across stateless workers with PostgreSQL and Prometheus observability.

## Quickstart

### Install

Use `atlasuri` or `atl` with the same commands and options.

#### Homebrew (macOS / Linux)

```bash
brew tap atlasuri/atlasuri https://github.com/atlasuri/atlasuri
brew trust --formula atlasuri/atlasuri/atlasuri
brew install atlasuri/atlasuri/atlasuri
```

#### Docker / Podman (Recommended)

Pull and run the official container image (~110 MB) with zero local dependencies:

```bash
docker pull pgudali/atlasuri:latest
docker run --rm pgudali/atlasuri:latest --version
```

### Run Your First Test

Create a self-contained test plan with an embedded step-level mock and run it with zero external dependencies:
<details open>

```bash
cat << 'EOF' > first-test.yaml
test: quickstart.http.create_session
description: "Offline mock test: create a user session and validate the response"

config:
  mock_strategy: required
  virtual_users: 1
  timeout: 10s
  strict_variables: true
  trace_mode: full

scenario:
  - name: create_session_mock
    protocol: http
    endpoint: https://internal.example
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
      - json.sessionToken exists
EOF

```

</details>

```

atlasuri run --plan first-test.yaml

```

*(For 100+ multi-protocol examples, clone the repository and explore [`cookbook/recipes/`](./cookbook).)*

### Check live connections

Static validation remains the default. The optional probe checks connectivity and authentication before a run.
It supports HTTP, gRPC, PostgreSQL, Cassandra, Kafka, and LDAP.

```bash
atlasuri validate --plan plan.yaml --profiles profiles.yaml --probe --probe-timeout 5s
```

MCP `validate_dsl` accepts `probe: true` and `probe_timeout: "5s"`.
See [the live probe recipe](./COOKBOOK.md#check-live-connections-before-a-run).

### Start the Admin UI & MCP Server

```bash
atlasuri server --port 8080 --mcp-port 8090
```

Open the Admin UI at `http://localhost:8080` to inspect runs, manage test cases, upload CSV/JSON datasets, and compare results.

#### `atlasuri server` Options

| Flag | Default | Env Override | Purpose |
|---|---|---|---|
| `--host <ADDR>` | `0.0.0.0` | — | Bind address for Admin UI and REST API |
| `--port <PORT>` (`-p`) | `8080` | — | REST API and Admin UI port (Simulator runs on `port + 1`) |
| `--mcp-port <PORT>` | `8090` | — | Embedded MCP HTTP server port |
| `--no-mcp` | `false` | — | Disable the embedded MCP HTTP server |
| `--database-url <URL>` | SQLite | `DATABASE_URL` | PostgreSQL or SQLite connection URL (alias `--postgres-url`) |
| `--db-max-connections <N>` | `20` | `ATLASURI_DB_MAX_CONNECTIONS` | PostgreSQL pool size per Manager (`1..=1000`) |
| `--data-dir <DIR>` | `~/.atlasuri/data` | — | Persistent data directory (SQLite DB and master key) |
| `--max-concurrent-runs <N>` | — | — | Maximum concurrent test runs |
| `--max-active-vus <N>` | — | — | Maximum concurrent active Virtual Users |
| `--profiles <FILE>` | — | — | YAML profiles file to seed on startup |
| `--auth-token <TOKEN>` | — | `ATLASURI_AUTH_TOKEN` | Opt-in Bearer token(s), comma-separated for rotation |
| `--oidc-issuer <URL>` | — | `ATLASURI_OIDC_ISSUER` | OIDC issuer base URL for RS256/ES256 JWT validation |
| `--oidc-audience <AUD>` | — | `ATLASURI_OIDC_AUDIENCE` | Expected OIDC JWT audience claim |
| `--retention-ttl <DURATION>` | — | `ATLASURI_RETENTION_TTL` | Run retention TTL (e.g. `30d`, `72h`, or `0` to disable) |
| `--retention-max-runs <COUNT>` | — | `ATLASURI_RETENTION_MAX_RUNS` | Maximum completed runs kept |
| `--retention-sweep-interval <DURATION>` | — | `ATLASURI_RETENTION_SWEEP_INTERVAL` | Background retention sweep interval (e.g. `10m`) |
| `--live-stats-interval <INTERVAL>` | `1m` | `ATLASURI_LIVE_STATS_INTERVAL` | Live telemetry snapshot interval (`1m`, `5m`, or `10m`) |
| `--manager-only` | `false` | — | Run as stateless API/gRPC control-plane Manager without an embedded VU worker pool |
| `--grpc-port <PORT>` | `50051` | — | gRPC cluster service port for worker registration and shard streaming |
| `--worker-token <TOKEN>` | — | `ATLASURI_WORKER_TOKEN` | Shared bearer token required on Worker gRPC RPCs |
| `--manager-id <ID>` | `<host>-<uuid>` | `ATLASURI_MANAGER_ID` | Explicit Manager node identifier |

#### `atlasuri worker` Options

Run stateless distributed VU Workers that register with a Manager over gRPC:

```bash
atlasuri worker --manager http://atlasuri-manager:50051 --max-vus 100
```

| Flag | Default | Env Override | Purpose |
|---|---|---|---|
| `--manager <URL>` | — | `ATLASURI_MANAGER_URL` | Manager gRPC endpoint URL (e.g. `http://atlasuri-manager:50051`) |
| `--max-vus <N>` | — | `ATLASURI_WORKER_MAX_VUS` | Maximum concurrent Virtual Users this worker will execute |
| `--worker-token <TOKEN>` | — | `ATLASURI_WORKER_TOKEN` | Shared bearer token matching the Manager `--worker-token` |
| `--worker-id <ID>` | `<host>-worker-<uuid>` | `ATLASURI_WORKER_ID` | Explicit Worker node identifier |
| `--debug-port <PORT>` | — | `ATLASURI_WORKER_DEBUG_PORT` | Opt-in HTTP port exposing `/health`, `/metrics`, and `/debug/pprof/*` |
| `--debug-host <HOST>` | `127.0.0.1` | `ATLASURI_WORKER_DEBUG_HOST` | Bind host for `--debug-port` listener |
| `--tags <KEY=VALUE>` | — | `ATLASURI_WORKER_TAGS` | Repeatable worker capability/pool tags (e.g. `--tags pool=functional` or `--tags pool=load`; comma-separated in env) |

#### Elastic Worker Autoscaling (`atlasuri provisioner`, KEDA & Scale Webhook)

Managers expose Prometheus demand gauges (`atlasuri_cluster_desired_workers{pool="..."}`, `atlasuri_cluster_adaptive_headroom_vus`, `atlasuri_cluster_vu_demand_ratio`, `atlasuri_scale_webhook_requests_total{outcome="ok|error|throttled"}`) for KEDA ([`deploy/keda/worker-scaledobject.yaml`](./deploy/keda/worker-scaledobject.yaml)) and optionally emit HMAC-SHA256 signed scale webhooks without embedding cloud SDKs:

- `ATLASURI_UNIT_WORKER_VUS` — Capacity per worker used to compute `desired_workers` (default: embedded worker max VUs).
- `ATLASURI_MIN_WORKERS` / `ATLASURI_MAX_WORKERS` — Provisioning bounds (defaults: `1` / `10`, clamped to `RunLimiter.max_active_vus`).
- `ATLASURI_SCALE_WEBHOOK_URL` / `ATLASURI_SCALE_WEBHOOK_SECRET` — Optional webhook endpoint and HMAC-SHA256 signing secret (`X-Atlasuri-Signature: sha256=<hex>`).
- `ATLASURI_SCALE_UP_COOLDOWN_SECS` / `ATLASURI_SCALE_DOWN_COOLDOWN_SECS` — Webhook cooldowns (defaults: `15` / `60`).

Run the built-in provisioner locally with child processes or Podman containers:

```bash
# Local subprocess provisioner
atlasuri provisioner local \
  --listen 127.0.0.1:8095 \
  --manager http://127.0.0.1:50051 \
  --worker-max-vus 40 \
  --min-workers 1 --max-workers 6 \
  --webhook-secret "$ATLASURI_SCALE_WEBHOOK_SECRET"

# Podman container provisioner
atlasuri provisioner podman \
  --listen 127.0.0.1:8095 \
  --image localhost/atlasuri/atlasuri:0.1.1 \
  --network atlasuri-auto-net \
  --manager http://atlasuri-manager:50051 \
  --worker-max-vus 40 \
  --min-workers 1 --max-workers 6 \
  --webhook-secret "$ATLASURI_SCALE_WEBHOOK_SECRET"
```

#### Managing Server & Workers

- **Cluster Topology:** `GET /api/v1/cluster/topology` lists active Managers and Workers (`status`, `max_vus`, `active_vus`, `cpu_pct`, `mem_pct`).
- **Run Shards:** `GET /api/v1/tests/runs/{run_id}/shards` inspects how VUs are split across Workers.
- **Runtime Concurrency Limits:** `GET` / `PUT /api/v1/admin/settings/concurrency` (or MCP `get_concurrency_limits` / `update_concurrency_limits`) updates `max_concurrent_runs` and `max_active_vus` without restarting.

Connect an MCP client to Streamable HTTP:

```json
{
  "mcpServers": {
    "atlasuri": { "url": "http://127.0.0.1:8090/mcp" }
  }
}
```

For stdio, configure the client to start atlas-uri as a child process:

```json
{
  "mcpServers": {
    "atlasuri": {
      "command": "/absolute/path/to/atlasuri",
      "args": ["mcp", "--transport", "stdio", "--server", "http://127.0.0.1:8080"]
    }
  }
}
```

Start the Admin server first when you use `--server`. Omit `--server` to use embedded storage. Client configuration file names and schemas differ. Codex uses `[mcp_servers.atlasuri]` with `url`, or `command` and `args`, in its configuration file.

For Codex, use one of these entries in the Codex configuration file:

```toml
# Streamable HTTP
[mcp_servers.atlasuri]
url = "http://127.0.0.1:8090/mcp"
```

```toml
# stdio (use this entry instead of the HTTP entry)
[mcp_servers.atlasuri]
command = "/absolute/path/to/atlasuri"
args = ["mcp", "--transport", "stdio", "--server", "http://127.0.0.1:8080"]
```

`atlasuri mcp --transport streamable-http --host 127.0.0.1 --port 8090` also serves `/mcp`. The older `/sse` endpoint remains available. The `sse` transport option is a compatibility alias. Both HTTP modes serve both endpoints. The HTTP transport uses JSON responses, does not assign session IDs, and does not provide a standalone SSE stream at `/mcp`. atlas-uri negotiates MCP version `2025-03-26`. For `/mcp`, browser origins are restricted to the matching loopback host and port. Requests without an Origin header are supported. Configure authentication before exposing the server beyond localhost.

## Supported Protocols

| Protocol | Capabilities |
| --- | --- |
| `http` / `https` | REST requests, cookies, query params, status & body assertions, retries |
| `grpc` / `grpc.server_streaming` | Dynamic unary & server-streaming via `.proto` or Server Reflection, TLS/mTLS |
| `ldap` / `ldaps` | Pooled directory search, bind authentication, StartTLS |
| `postgres` | Parameterized SQL queries and row extraction |
| `cassandra` | CQL execution and row-count telemetry |
| `arrow_flight` / `flight_sql` | Pure-Rust OLAP FlightSQL reads/writes, bulk ingest, lossless types, streaming `data_sources` |
| `cosmos` / `cosmos_nosql` | Pure-Rust Azure Cosmos DB NoSQL CRUD, `patch_item`, `transactional_batch`, parameterized queries, Entra ID, emulator TLS, streaming `data_sources` |
| `solr` / `solrcloud` | Pure-Rust Apache Solr / SolrCloud `/select`, facets, `cursorMark`, JSON/XML `/update`, atomic updates, multi-node failover, streaming `data_sources` |
| `kafka` / `eventhub` | Event production and topic observation |
| `script` (Rhai) | Sandboxed scripting for dynamic payloads and state machines |
| Step-level `mock` | Static/sequence responses, `$faker.*`, chaos latency & error injection |

## Learn More

- **[COOKBOOK.md](./COOKBOOK.md)** — 101 runnable recipes across 12 chapters
- **[DSL_SPECIFICATION.md](./DSL_SPECIFICATION.md)** — Complete YAML `eDSL` reference
- **[ARCHITECTURE.md](./ARCHITECTURE.md)** — Storage, distributed workers, and observability
- **[wiki/Home.md](./wiki/Home.md)** — CLI, MCP tools, and Kubernetes deployment guides

## License

Licensed under the [Apache License, Version 2.0](LICENSE).


gRPC, Arrow Flight, LDAPS, and LDAP STARTTLS support private CAs and mutual TLS.
PostgreSQL separates pools by credential and pool settings.
Event Hubs workload identity uses AKS projected token environment variables.
See [the multi-protocol cookbook](./docs/cookbook/06_multi_protocol_orchestration.md).


The Admin UI groups test pages under Test, configuration pages under Profile, and cluster pages under Operations.
The Cluster page shows manager and worker resource values with clear labels.
