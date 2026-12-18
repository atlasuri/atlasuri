<div align="center">
<h1>
  <img src="./evento-asset-library/assets/icons/adaptive/evento-mark.svg" alt="evento logo" /> evento
</h1>
</div>
<div class="title-block" style="text-align:center;" align="center">

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**[Cookbook](./COOKBOOK.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[eDSL Spec](./DSL_SPECIFICATION.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Architecture](./ARCHITECTURE.md) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Wiki](./wiki/Home.md)**

</div>

`evento` is an open-source, AI-first integration, chaos, and load testing platform built in Rust. Model multi-protocol workflows in declarative YAML, simulate unbuilt services with step-level mocks, and run tests from your CLI, Admin UI, or AI agent via MCP — all from a single binary.

## Why evento?

Purpose-built for modern distributed systems, `evento` replaces fragmented test scripts, mock servers, and load generators with one unified tool.

- **[Pre-implementation & chaos testing](./COOKBOOK.md):** Simulate unbuilt or flaky dependencies using step-level `mock` responses, `$faker.*` data, latency distributions, and `error_rate` chaos injection.
- **[Multi-protocol orchestration](./DSL_SPECIFICATION.md):** Combine HTTP/HTTPS, gRPC, LDAP, PostgreSQL, Cassandra, Kafka, and embedded Rhai scripts in one scenario with branching, loops, retries, and polling.
- **[AI-agent native (MCP)](./wiki/Home.md):** Built-in Model Context Protocol (`stdio` and `sse`) lets AI coding agents read the `eDSL` spec, validate YAML, run tests, and diagnose failures natively.
- **[Zero-dependency local to clustered scale](./ARCHITECTURE.md):** Runs locally with embedded SQLite out of the box, or scales horizontally with PostgreSQL, stateless workers, Prometheus `/metrics`, and an embedded Admin UI.

## Quickstart

### Install

#### Homebrew (macOS / Linux)

```bash
brew tap gratluri/evento https://github.com/gratluri/evento
brew install evento
```

#### Docker Compose

```bash
docker compose up -d --build evento postgres
```

#### From Source (Cargo + Node.js 20+)

```bash
npm --prefix ui ci && npm --prefix ui run build
cargo install --path .
```

### Run Your First Test

Run an offline scenario with zero external dependencies:

```bash
evento run --plan cookbook/recipes/01_http/07_http_offline_mocking.yaml
```

### Start the Admin UI & MCP Server

```bash
evento server --port 8080 --mcp-port 8090
```

Open the Admin UI at `http://localhost:8080` to inspect runs, manage test cases, upload CSV/JSON datasets, and compare results.

Connect an AI agent (Claude Code, Cursor, Antigravity) over `stdio` or `sse`:

```json
{
  "mcpServers": {
    "evento": {
      "url": "http://localhost:8090/sse"
    }
  }
}
```

## Supported Protocols

| Protocol | Capabilities |
| --- | --- |
| `http` / `https` | REST requests, cookies, query params, status & body assertions, retries |
| `grpc` / `grpc.server_streaming` | Dynamic unary & server-streaming via `.proto` or Server Reflection, TLS/mTLS |
| `ldap` / `ldaps` | Pooled directory search, bind authentication, StartTLS |
| `postgres` | Parameterized SQL queries and row extraction |
| `cassandra` | CQL execution and row-count telemetry |
| `kafka` / `eventhub` | Event production and topic observation |
| `script` (Rhai) | Sandboxed scripting for dynamic payloads and state machines |
| Step-level `mock` | Static/sequence responses, `$faker.*`, chaos latency & error injection |

## Learn More

- **[COOKBOOK.md](./COOKBOOK.md)** — 80 runnable recipes across 9 chapters
- **[DSL_SPECIFICATION.md](./DSL_SPECIFICATION.md)** — Complete YAML `eDSL` reference
- **[ARCHITECTURE.md](./ARCHITECTURE.md)** — Storage, distributed workers, and observability
- **[wiki/Home.md](./wiki/Home.md)** — CLI, MCP tools, and Kubernetes deployment guides

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
