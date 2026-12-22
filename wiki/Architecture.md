# <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/control-flow-dag.svg" width="26" height="26" alt="Architecture" /> System Architecture

| Subsystem | Icon | Implementation |
| :--- | :---: | :--- |
| **eDSL Parser & Strict Schema Validator** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/yaml-dsl.svg" width="20" height="20" alt="YAML DSL" /> | `src/dsl/dsl_parser.rs`, `src/dsl/schema_check.rs` |
| **Execution Compiler** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/execution-compiler.svg" width="20" height="20" alt="Compiler" /> | `src/engine/compiler.rs` |
| **Run Manager & VU Pool** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/run-manager.svg" width="20" height="20" alt="Run Manager" /> | `src/engine/manager.rs`, `src/engine/worker.rs` |
| **Sled Embedded Store** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/sled-storage.svg" width="20" height="20" alt="Sled" /> | `src/engine/storage/sled_store.rs` |
| **Optional Postgres Analytics** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/protocol-postgres.svg" width="20" height="20" alt="Postgres" /> | `src/engine/storage/postgres_store.rs` |
| **Admin UI & REST API (:8080)** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/admin-api.svg" width="20" height="20" alt="Admin API" /> | `src/admin/server.rs`, `src/admin/api.rs`, `ui/` |
| **Mock Simulator (:8081)** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/mock-simulator.svg" width="20" height="20" alt="Simulator" /> | `src/simulator/server.rs` |
| **MCP Server (:8090 / stdio)** | <img src="https://raw.githubusercontent.com/atlasuri/atlasuri/master/atlasuri-asset-library/assets/icons/adaptive/mcp-tooling.svg" width="20" height="20" alt="MCP" /> | `src/mcp/server.rs` |

See [`ARCHITECTURE.md`](https://github.com/atlasuri/atlasuri/blob/master/ARCHITECTURE.md) in the main repository for full C1 diagrams and data flows.


## Connection checks

The CLI, REST API, and MCP use one validation pipeline.
Optional probes use temporary pools and the same connection profiles as a run.
gRPC and LDAP share TLS configuration. PostgreSQL isolates credentials and pool limits.
See [the connector architecture](https://github.com/atlasuri/atlasuri/blob/master/ARCHITECTURE.md#live-connection-probes).
