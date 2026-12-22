# <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/atlasuri-mark.svg" width="28" height="28" alt="atlasuri" /> atlasuri Wiki

Welcome to the **atlasuri** documentation wiki — an AI-first, multi-protocol integration, chaos, and load testing platform built in Rust.

Use `atlasuri` or its built-in `atl` alias on the command line. Visit the [Atlasuri website](https://atlasuri.dev).

## Core Capabilities

| Capability | Icon | Summary |
| :--- | :---: | :--- |
| **Declarative eDSL** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/yaml-dsl.svg" width="22" height="22" alt="YAML DSL" /> | YAML 1.2 scenarios with strict key validation, variable interpolation, and anchors |
| **Multi-Protocol Orchestration** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/protocol-http.svg" width="22" height="22" alt="Protocols" /> | HTTP/HTTPS, gRPC, LDAP/LDAPS, PostgreSQL, Cassandra, Kafka/EventHub, and Rhai scripts |
| **Pre-Implementation Mocking & Chaos** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/chaos-injection.svg" width="22" height="22" alt="Chaos" /> | Stateful mock responses, `$faker.*` generators, probabilistic errors, and jittered latency |
| **Air-Gapped Admin UI & Run Replay** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/admin-api.svg" width="22" height="22" alt="Admin UI" /> | Embedded `shadcn/ui` dashboard with single/batch Run Replay, step timelines, and lineage |
| **MCP AI Agent Control Plane** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/mcp-tooling.svg" width="22" height="22" alt="MCP" /> | Streamable HTTP, legacy SSE, and stdio MCP server for autonomous test authoring and failure diagnostics |

## Wiki Pages

- [[Architecture]]
- [[Admin UI and Run Replay|Admin-UI-and-Run-Replay]]
- [[Icon and Visual Asset Index|Icon-and-Visual-Asset-Index]]


## Live validation

`atlasuri validate --plan plan.yaml --probe` checks live connections after static validation.
MCP `validate_dsl` accepts `probe: true`. The default timeout is five seconds per target.
See [the cookbook](https://github.com/atlasuri/atlasuri/blob/master/COOKBOOK.md#check-live-connections-before-a-run).
