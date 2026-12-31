Network Working Group
Request for Comments: XXXX
Category: Standards Track

# <img src="./atlasuri-asset-library/assets/icons/adaptive/yaml-dsl.svg" width="26" height="26" alt="eDSL" /> Title: The atlasuri Domain-Specific Language (eDSL) Specification

## Abstract

The atlasuri Domain-Specific Language (eDSL) provides a declarative, extensible, and protocol-agnostic framework for defining test scenarios, load simulations, and operational validations for distributed enterprise systems. Designed for both human operators and autonomous AI agents, eDSL combines the simplicity of YAML-based configuration with the power of embedded scripting, rich data generation, and context-aware flow control. This document specifies the syntax, semantics, and execution model of eDSL.

---

## Table of Contents

> **Status Legend:** `Implemented` = supported by the current `atlasuri` compiler and runtime; `Partial` = core subset implemented with planned extensions noted inline; `Planned` = RFC specification only, not yet implemented.

- [Cassandra TLS profiles](#cassandra-tls-profiles)
- [1. Introduction](#1-introduction)
  - [1.1 Requirements Language](#11-requirements-language)
  - [1.2 Terminology and Core Concepts](#12-terminology-and-core-concepts)
  - [1.3 Scope of the Specification](#13-scope-of-the-specification)
- [2. DSL Document Structure](#2-dsl-document-structure) *(Implemented)*
  - [2.1 File Format](#21-file-format)
  - [2.2 Top-Level Elements](#22-top-level-elements)
  - [2.3 Metadata, Strict Schema Keys, and Extensions](#23-metadata-strict-schema-keys-and-extensions)
- [3. Test Configuration](#3-test-configuration) *(Partial)*
  - [3.1 Execution Modes](#31-execution-modes) *(Planned)*
  - [3.2 Concurrency and Virtual Users](#32-concurrency-and-virtual-users) *(Implemented)*
  - [3.3 Timeouts and Limits](#33-timeouts-and-limits) *(Implemented)*
  - [3.4 Mock Resolution Strategy](#34-mock-resolution-strategy) *(Implemented; `record` planned)*
  - [3.5 HTTP Error Handling, Variable Strictness & Tracing Controls](#35-http-error-handling-variable-strictness--tracing-controls) *(Implemented)*
  - [3.6 gRPC Defaults (`config.grpc`)](#36-grpc-defaults-configgrpc) *(Implemented)*
  - [3.7 LDAP Defaults (`config.ldap`)](#37-ldap-defaults-configldap) *(Implemented)*
  - [3.8 Environment-Namespaced Auth, TLS & Connection Profiles](#38-environment-namespaced-auth-tls--connection-profiles) *(Implemented)*
  - [3.9 Namespaced Scoped Global Variables](#39-namespaced-scoped-global-variables) *(Implemented)*
    - [Managed test case inputs](#managed-test-case-inputs)
    - [Replay per-step request overrides](#replay-per-step-request-overrides)
  - [3.10 Live connection probes](#310-live-connection-probes)
  - [3.11 Distributed Failover and Rebalancing (`config.resilience`)](#311-distributed-failover-and-rebalancing-configresilience) *(Implemented)*
- [4. Data Sources and Generation](#4-data-sources-and-generation) *(Implemented)*
  - [4.1 The Faker Integration (`$faker.*`)](#41-the-faker-integration-faker)
  - [4.2 Database and External File Feeds](#42-database-and-external-file-feeds)
  - [4.3 Referential Integrity across Data Sources](#43-referential-integrity-across-data-sources)
- [5. Execution Graph and Control Flow](#5-execution-graph-and-control-flow) *(Implemented)*
  - [5.1 Linear Execution](#51-linear-execution)
  - [5.2 Conditional Branching](#52-conditional-branching)
  - [5.3 Parallel Execution](#53-parallel-execution)
  - [5.4 Loops and Iterations](#54-loops-and-iterations)
  - [5.5 Synchronization, Wait States, and Fire-and-Forget](#55-synchronization-wait-states-and-fire-and-forget)
  - [5.6 Retries and Backoff Strategies](#56-retries-and-backoff-strategies)
  - [5.7 Non-Blocking Delay Steps (`delay`)](#57-non-blocking-delay-steps-delay)
  - [5.8 Conditional Polling (`poll` / `until`)](#58-conditional-polling-poll--until)
- [6. State and Context Management](#6-state-and-context-management) *(Partial)*
  - [6.1 The `context` Object](#61-the-context-object)
  - [6.2 Data Extraction and Variable Assignment](#62-data-extraction-and-variable-assignment)
  - [6.3 Type System and Expression Interpolation](#63-type-system-and-expression-interpolation)
- [7. Protocol Integrations](#7-protocol-integrations) *(Partial)*
  - [7.1 HTTP/HTTPS](#71-httphttps) *(Implemented)*
  - [7.2 Kafka (Publishing and Observing)](#72-kafka-publishing-and-observing) *(Implemented: publish & live `mode: observe`; Avro/Protobuf Schema Registry planned)*
  - [7.3 gRPC (Dynamic Unary & Server-Streaming Protobuf Client)](#73-grpc-dynamic-unary--server-streaming-protobuf-client) *(Implemented; client/bidi streaming planned)*
  - [7.4 Databases (SQL/NoSQL)](#74-databases-sqlnosql) *(Implemented: Postgres, Cassandra)*
  - [7.5 Generic and Custom Protocols](#75-generic-and-custom-protocols) *(Planned)*
  - [7.6 Step-Level Mocking](#76-step-level-mocking) *(Implemented)*
    - [7.6.1 Mock Definition](#761-mock-definition)
    - [7.6.2 Dynamic Response Generation](#762-dynamic-response-generation)
    - [7.6.3 Stateful Mock Sequences](#763-stateful-mock-sequences)
    - [7.6.4 Failure Injection](#764-failure-injection)
    - [7.6.5 Protocol-Specific Mocks](#765-protocol-specific-mocks)
    - [7.6.6 Request and Response Contracts](#766-request-and-response-contracts)
  - [7.7 LDAP / LDAPS (`protocol: ldap` / `ldaps`)](#77-ldap--ldaps-protocol-ldap--ldaps) *(Implemented: search & bind; directory writes planned)*
  - [7.8 Apache Arrow Flight & FlightSQL (`protocol: arrow_flight` / `flight_sql`)](#78-apache-arrow-flight--flightsql-protocol-arrow_flight--flight_sql) *(Implemented)*
    - [Configuration (`config.arrow_flight` / alias `flight_sql`)](#configuration-configarrow_flight--alias-flight_sql)
    - [Step Block (`flight:`)](#step-block-flight)
    - [Uniform Response Shape & `noop` Mode](#uniform-response-shape--noop-mode)
    - [Lossless Arrow-to-JSON Mapping](#lossless-arrow-to-json-mapping)
    - [Streaming Data Sources (`source: arrow_flight` / `flight_sql`)](#streaming-data-sources-source-arrow_flight--flight_sql)
    - [Connection Profiles, Pooling, Auth, Circuit Breaking & Redaction](#connection-profiles-pooling-auth-circuit-breaking--redaction)
  - [7.9 Azure Cosmos DB NoSQL (`protocol: cosmos` / `cosmos_nosql` / `cosmosdb.nosql`)](#79-azure-cosmos-db-nosql-protocol-cosmos--cosmos_nosql--cosmosdbnosql) *(Implemented)*
    - [Configuration (`config.cosmos` / alias `cosmos_nosql`)](#configuration-configcosmos--alias-cosmos_nosql)
    - [Step Operations (`cosmos:` block)](#step-operations-cosmos-block)
    - [Uniform Response Contract](#uniform-response-contract)
    - [Streaming Data Sources (`source: cosmos` / `cosmos_nosql`)](#streaming-data-sources-source-cosmos--cosmos_nosql)
    - [Auth Profiles (`azure_entra`), Pooling, `429` Throttling & Circuit Breaking](#auth-profiles-azure_entra-pooling-429-throttling--circuit-breaking)
  - [7.10 Apache Solr (`protocol: solr` / `solrcloud` / `apache_solr`)](#710-apache-solr-protocol-solr--solrcloud--apache_solr) *(Implemented)*
    - [Configuration (`config.solr` / alias `solrcloud`)](#configuration-configsolr--alias-solrcloud)
    - [Step Operations (`solr:` block)](#step-operations-solr-block)
    - [Uniform Solr Response Contract](#uniform-solr-response-contract)
    - [Streaming Data Sources (`source: solr` / `solrcloud`)](#streaming-data-sources-source-solr--solrcloud)
    - [Multi-Node Routing, Commit Modes & Circuit Breaking](#multi-node-routing-commit-modes--circuit-breaking)
- [8. Validation and Assertions](#8-validation-and-assertions) *(Implemented)*
  - [8.1 Protocol-Level Validation](#81-protocol-level-validation)
  - [8.2 Business Rule Validation](#82-business-rule-validation)
  - [8.3 Temporal Assertions](#83-temporal-assertions)
- [9. Extensibility and Scripting](#9-extensibility-and-scripting) *(Partial)*
  - [9.1 Inline Scripts (Embedded Rhai; Python/Wasm Planned)](#91-inline-scripts-embedded-rhai-pythonwasm-planned) *(Implemented: Rhai)*
  - [9.2 Custom Functions and Transformers `[PLANNED / NOT YET IMPLEMENTED]`](#92-custom-functions-and-transformers-planned--not-yet-implemented) *(Planned)*
  - [9.3 The Plugin Architecture](#93-the-plugin-architecture) *(Planned)*
- [10. Observability and Metrics](#10-observability-and-metrics) *(Implemented)*
  - [10.1 Built-in Metrics](#101-built-in-metrics)
  - [10.2 Custom Business Metrics (`track_metric`)](#102-custom-business-metrics-track_metric) *(Implemented)*
  - [10.3 Metric Exporting](#103-metric-exporting) *(Planned)*
  - [10.4 Live In-Run Telemetry, Run Progress, and In-Process Profiling](#104-live-in-run-telemetry-run-progress-and-in-process-profiling) *(Implemented)*
  - [10.5 Standardized Run, Test Case & Suite Comparison and AI Provider Settings](#105-standardized-run-test-case--suite-comparison-and-ai-provider-settings) *(Implemented)*
- [11. Modularity and Composition](#11-modularity-and-composition) *(Partial)*
  - [11.1 Imports and Subflows](#111-imports-and-subflows)
  - [11.2 Inheritance (`extends`, `base`)](#112-inheritance-extends-base)
- [12. AI Agent Integration](#12-ai-agent-integration) *(Implemented)*
  - [12.1 Machine-Readable Outputs and Formats](#121-machine-readable-outputs-and-formats)
  - [12.2 Structure of Failure Analysis and Insights](#122-structure-of-failure-analysis-and-insights)
  - [12.3 MCP Server Tools](#123-mcp-server-tools) *(Implemented)*
- [13. Security Considerations](#13-security-considerations)
  - [13.1 Secrets Management](#131-secrets-management)
  - [13.2 Injection and Execution Risks](#132-injection-and-execution-risks)
- [14. Examples](#14-examples)
  - [Category 1: Basic Scenarios (Examples 1–5)](#category-1-basic-scenarios-examples-15)
  - [Category 2: Multi-Step Linear Flows (Examples 6–10)](#category-2-multi-step-linear-flows-examples-610)
  - [Category 3: Configuration Variations (Examples 11–15)](#category-3-configuration-variations-examples-1115)
  - [Category 4: Data Sources (Examples 16–20)](#category-4-data-sources-examples-1620)
  - [Category 5: Branching and Validation (Examples 21–25)](#category-5-branching-and-validation-examples-2125)
  - [Category 6: Parallel Execution (Examples 26–30)](#category-6-parallel-execution-examples-2630)
  - [Category 7: Loops and Iterations (Examples 31–35)](#category-7-loops-and-iterations-examples-3135)
  - [Category 8: Context and Extraction (Examples 36–40)](#category-8-context-and-extraction-examples-3640)
  - [Category 9: Retries and Synchronization (Examples 41–45)](#category-9-retries-and-synchronization-examples-4145)
  - [Category 10: Complex Integration Scenarios (Examples 46–50)](#category-10-complex-integration-scenarios-examples-4650)
  - [Category 11: Step-Level Mocking (Examples 51–55)](#category-11-step-level-mocking-examples-5155)
- [15. References](#15-references)

---

## 1. Introduction

Enterprise software systems increasingly rely on complex, asynchronous, and multi-protocol interactions spanning monolithic and microservice architectures. Traditional testing tools often restrict users to specific protocols (e.g., HTTP) and require procedural scripting for data generation and state management. The `atlasuri` project addresses these limitations by offering a unified integration testing platform where tests are modeled as directed graphs of stateful steps.

The atlasuri DSL (eDSL) is the configuration language used to define these tests. Its primary goals are:
1. **Protocol Abstraction:** To provide a single vocabulary for interacting with HTTP, Kafka, gRPC, databases, and custom enterprise protocols.
2. **AI-First Design:** To enable autonomous agents to easily parse, generate, and reason about tests and their results.
3. **Data Integrity:** To support relational, stateful data generation combining synthetic (faked) data with real production samples.
4. **Extensibility:** To seamlessly integrate with compiled (Rust) or interpreted (Python, WebAssembly) scripts when declarative boundaries are reached.

### 1.1 Requirements Language

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD", "SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this document are to be interpreted as described in RFC 2119.

### 1.2 Terminology and Core Concepts

* **Test:** The top-level definition of a validation suite, encompassing configurations, data sources, and the scenario graph.
* **Scenario:** A collection of steps (nodes) defining the execution flow.
* **Step:** A single unit of work within a scenario (e.g., an HTTP request, a Kafka message, a database query, or a script execution). Each step MUST have a `name` and MAY include a `description` for documentation purposes.
* **Manager:** The central orchestrator node responsible for parsing eDSL, managing state, and distributing work.
* **Worker:** A distributed execution node that runs steps assigned by the Manager.
* **Context:** A localized state dictionary containing extracted variables, test data, and outputs from previous steps, securely passed between the Manager and Workers.
* **AI Agent:** A machine client utilizing the platform to autogenerate tests, analyze failure semantics, and perform iterative system improvements.

### 1.3 Scope of the Specification

This specification covers the syntax of eDSL files, the parsing rules for the core compiler, the runtime behavior of the control flow graph, and the built-in protocol and validation semantics. It does not dictate the implementation details of the underlying test executor or database schemas used by `atlasuri`, except where they directly impact the execution of eDSL constructs.

---

## 2. DSL Document Structure

The eDSL uses YAML 1.2 syntax as its primary serialization format due to its readability and widespread adoption. JSON is technically compatible but NOT RECOMMENDED for direct human authorship. 

### 2.1 File Format

All eDSL documents MUST be valid YAML. Documents SHOULD use the `.yaml` or `.yml` extension. Parsing behavior MUST conform strictly to the YAML 1.2 specification, supporting standard YAML features such as anchors (`&`) and aliases (`*`).

### 2.2 Top-Level Elements

An eDSL document is structured around several distinct top-level keys. A complete test definition MUST contain either a `test` identifier and a `scenario` definition, or an `imports` instruction that pulls in a scenario.

*   `test` (string, REQUIRED): The unique identifier for the test suite. It MUST follow a dot-separated namespace convention (e.g., `sales.buyflow.add-a-line`). The execution engine uses this to auto-derive a hierarchical namespace (e.g., `sales/buyflow/add-a-line`) for organizing results and metrics.
*   `description` (string, OPTIONAL): A human-readable summary of the test.
*   `imports` (list of strings, OPTIONAL): References to external modules, subflows, or scripts.
*   `config` (object, OPTIONAL): Execution configuration (see Section 3).
*   `data_sources` (list of objects, OPTIONAL): External data definitions (see Section 4).
*   `scenario` (object or list, REQUIRED): The execution graph containing test steps (see Section 5).
*   `validation` (object, OPTIONAL): Global business rule assertions evaluated at the end of the scenario.
*   `outputs` (list of objects, OPTIONAL): Result formatting and export destinations.

### 2.3 Metadata, Strict Schema Keys, and Extensions

Metadata provides contextual information without affecting the execution semantics.

*   `author`: The human or agent creator.
*   `created`: An ISO-8601 timestamp.
*   `tags`: A list of strings used for filtering test executions.

**Strict Schema Key Validation & Extension Keys:**

1. All eDSL schema objects (`TestPlan`, `config`, `ramp_up`, `metadata`, `data_sources`, `functions`, `scenario` steps, `do`, `parallel`, `loop`, `retry`, `within`, `track_metric`, `transform`, `grpc`, `tls`, `ldap`, `mock`, `validation`, `outputs`, and `ModuleDefinition`) MUST reject unrecognized schema keys with spelling suggestions (`did you mean '...'?`) during `validate`, `validate_dsl`, `TestPlan::from_yaml_str`, and execution entrypoints (`atlasuri run`, `POST /api/v1/tests/run`, `run_test`).
2. Custom extension keys prefixed with `x-` (e.g., `x-owner`, `x-jira`, `x-common-headers`) and YAML merge keys (`<<: *anchor`) are allowed at any schema object level and ignored by schema key validation (though merged anchors are still validated where merged into schema objects).
3. Application data maps accept arbitrary keys without restriction: `headers`, `params`/`query_params`, `body`, `message`, `expect`, `extract`, `with`, `metadata` on steps and `config.grpc.metadata`, `data_sources[].fields`, `track_metric.dimensions`, `transform[].params`, `mock.response.{headers,body,message,rows}`, `mock.request_schema`, and `mock.response_schema`.

CLI, REST, and MCP validation use the same checks for schema keys, global variables, and profile references.
Validation reports accepted but unimplemented fields in `warnings` with code `unimplemented_field`.
The compiler checks nested steps as well. These warnings do not make the plan invalid.
Run configuration is compiled for each run. Step timeout and retry settings are not hot-reloaded into active runs.

---

## 3. Test Configuration

The `config` block dictates how the underlying execution engine (the Manager) orchestrates the scenario.

### 3.1 Execution Modes

`[PLANNED / NOT YET IMPLEMENTED]`

The `config.mode`, `config.source`, `config.speed`, and `config.cron` fields do not control execution yet.
Atlasuri warns when these fields are present. Runs execute immediately using the implemented configuration.

*   `realtime` (default): Executes the scenario immediately. This is standard for functional and load testing.
*   `replay`: Executes based on a captured log of traffic. In this mode, the `source` parameter MUST point to a valid traffic log file, and an optional `speed` multiplier MAY be provided.
*   `scheduled`: Defers execution to a CRON scheduler. When used, a `cron` expression MUST be provided.

### 3.2 Concurrency and Virtual Users

For load and stress testing, the framework spawns isolated execution contexts known as Virtual Users (VUs).

*   `virtual_users` (integer, default: 1, must be `>= 1`): The maximum number of concurrent executions.
*   `ramp_up` (object or duration string): The strategy for staggering VU startup before steady-state load.
    *   If specified as a string (e.g., `"30s"`), a default `linear` strategy is used over that duration.
    *   If specified as an object `{ strategy, duration, steps? }`, supported strategies are:
        *   `linear`: Evenly spaces VU launches across `[0, ramp_up.duration]` (`vu_0` starts at `t=0`, last VU at `ramp_up.duration`).
        *   `step`: Groups VUs into `steps` batches (default `min(virtual_users, 5)`) evenly spaced across `[0, ramp_up.duration]`.
        *   `normal_distribution`: Spaces VU launches densely around the midpoint of `ramp_up.duration` using symmetric inverse-normal quantiles across `[0, ramp_up.duration]`.
        *   Custom plugin strategies: `[PLANNED / NOT YET IMPLEMENTED]`.
*   `duration` (duration string): Steady-state load duration starting *after* `ramp_up` completes (`steady_state_deadline = t0 + ramp_up + duration`).
    *   If neither `duration` nor `iterations` is set, each VU executes the scenario once (`iteration: 0`) and exits.
    *   If set, each VU loops the scenario until `steady_state_deadline` expires (or stops earlier if `iterations` is also set and completes/exhausts first), stopping immediately at `steady_state_deadline` even if an iteration is in progress (cancelling any in-flight step and pending async tasks cleanly and marking the VU `Completed`), and resets `VuContext.variables`, HTTP cookies, and per-VU mock call counters between iterations while keeping HTTP/gRPC/DB/Kafka connection pools warm.
    *   During a multi-iteration run (`duration` or `iterations`), an unrecovered step failure (no `on_failure` transition after retries) records the failure, aborts the current iteration, resets context, and continues looping until the stop bound unless tripped by `circuit_breaker`; the VU and run are marked `Failed` at completion if any unrecovered failures occurred.
*   `iterations` (integer `>= 1` or string `"until_eof"`): Fixed per-VU iteration count or finite-feed exhaustion bound.
    *   When set to an integer *N* (`>= 1`), each VU runs at most *N* iterations (or stops earlier if `duration` expires first or a `repeat: once` / finite `on_exhausted: stop_vu` source runs out of rows).
    *   When set to `"until_eof"`, VUs loop across iterations until every single-pass finite source reaches EOF and exhausts cleanly with `StopVu` (stopping earlier if `duration` is also set and expires first).
    *   **Compile-Time Guardrail:** `iterations: until_eof` requires at least one finite file/DB data source (`csv`, `json`, `database`, `postgres`, `arrow_flight`, `flight_sql`, `cosmos`, `cosmos_nosql`, `solr`, or `solrcloud`; not `faker` alone or empty `data_sources`), and cannot leave all finite sources forced to `repeat: forever`. Finite sources without an explicit `repeat` or `on_exhausted` automatically default to single-pass exhaustion (`StopVu`) under `iterations: until_eof`.

```yaml
config:
  duration: 5m
  virtual_users: 100
  ramp_up:
    strategy: step
    duration: 30s
    steps: 5
```

*   `adaptive` (object): Closed-loop adaptive load controller that dynamically modulates active Virtual Users (`target_vus`) at iteration boundaries using windowed `HDRHistogram` latency, unrecovered error rate, and worker CPU utilization. Mutually exclusive with `ramp_up`.
    *   `strategy` (enum, default: `"breakpoint"`): Control objective.
        *   `breakpoint`: AIMD ramp with binary-search narrowing to locate and confirm the SUT capacity ceiling (`breakpoint_vus`).
        *   `target_p99`: `[PLANNED / NOT YET IMPLEMENTED]` (rejected at compile time).
        *   `target_rps`: `[PLANNED / NOT YET IMPLEMENTED]` (rejected at compile time).
    *   `initial_vus` (integer, default: `min(10, virtual_users)`, must be in `1..=virtual_users`): Starting active VUs.
    *   `step_vus` (integer, default: `min(15, virtual_users)`, must be `>= 1`): Initial additive VU increment per healthy window.
    *   `min_step_vus` (integer, default: `min(2, step_vus)`, must be in `1..=step_vus`): Minimum binary-narrowing step resolution.
    *   `backoff_factor` (float, default: `0.5`, must be in `0.1..=0.9`): Multiplicative VU reduction factor on SLO breach.
    *   `evaluation_interval` (duration string, default: `"5s"`, must be in `1s..=60s`): Control-loop evaluation cadence.
    *   `settle_window` (duration string, default: `"0s"`): Optional post-scale-up cooldown before evaluating SLO (for autoscaler warm-up).
    *   `min_window_samples` (integer, default: `20`, must be `>= 1`): Minimum completed steps in a window before evaluating SLO (prevents noisy transitions).
    *   `confirm_breaches` (integer, default: `2`, must be `>= 1`): Consecutive breaches at the same narrowed ceiling required to lock `breakpoint_vus`.
    *   `stop_on_breakpoint` (boolean, default: `true`): Gracefully stop all VUs at iteration boundaries once `breakpoint_vus` is locked.
    *   `slo` (object, **required**):
        *   `max_p99_ms` (float, optional, must be finite and `> 0.0`): Window P99 latency ceiling in milliseconds.
        *   `max_error_rate` (float, optional, must be finite and in `0.0..=1.0`): Window unrecovered error-rate ceiling.
        *   `max_client_cpu` (float, default: `0.85`, must be finite and in `0.1..=0.98`): Hard client CPU self-bottleneck cap; holds `target_vus` and sets status `"client_resource_capped"` when reached.
    *   **Compile-Time Guardrails:** Rejects `adaptive` + `ramp_up` together, `initial_vus > virtual_users`, `min_step_vus > step_vus`, omitting both `slo.max_p99_ms` and `slo.max_error_rate`, out-of-range numeric/interval values, unimplemented strategies, and `iterations: until_eof` with `stop_on_breakpoint: false` when `duration` is omitted.
    *   **Telemetry (`RunSummary.adaptive_load`):** Reports `status` (`"probing" | "breakpoint_found" | "client_resource_capped" | "max_vus_reached" | "completed"`), `strategy`, `breakpoint_vus`, `peak_healthy_vus`, `peak_achieved_rps`, `stop_reason`, `slo`, and `timeline[]` (`elapsed_ms`, `target_vus`, `active_vus`, `window_samples`, `achieved_rps`, `p99_ms`, `error_rate`, `client_cpu`, `action`: `"increase" | "hold" | "backoff" | "converged"`, `reason`). Live snapshots stream `adaptive_load` without resetting cumulative `HDRHistogram` metrics.
    *   **Global Variables:** `config.adaptive.*` and `config.adaptive.slo.*` participate in typed `{{var}}` parameterization and `strict_variables` checks.
    *   **Scope:** Both single-node `RunManager` runs and distributed gRPC multi-worker clusters execute the closed-loop adaptive controller (clamped to `min(config.virtual_users, RunLimiter.max_active_vus())`). The Manager aggregates windowed `HDRHistogram` buckets and worker `sysinfo` CPU telemetry across heartbeats and splits `target_vus` proportionally across active worker shards via `ShardCommand.target_active_vus` / `HeartbeatAndReportResponse.target_active_vus`.
    *   **MCP & Run Comparison:** MCP `get_run_results` returns `adaptive_load` (`breakpoint_vus`, `peak_achieved_rps`, `stop_reason`, `timeline`) at top level and inside `summary`. `RunComparisonReport` includes `adaptive_load` deltas (`breakpoint_vus`, `peak_healthy_vus`, `peak_achieved_rps`), deterministic breakpoint regression/improvement inferences, and a Markdown comparison table.
    *   **Circuit Breaker Interaction:** `SystemFailureCircuitBreaker` remains active and unmodified; catastrophic `5xx` outages still trip and abort immediately.

```yaml
config:
  virtual_users: 200
  duration: 10m
  adaptive:
    strategy: breakpoint
    initial_vus: 10
    step_vus: 15
    min_step_vus: 2
    backoff_factor: 0.5
    evaluation_interval: 5s
    settle_window: 0s
    min_window_samples: 20
    confirm_breaches: 2
    stop_on_breakpoint: true
    slo:
      max_p99_ms: 250.0
      max_error_rate: 0.02
      max_client_cpu: 0.85
```

### 3.3 Timeouts and Limits

Global safety rails MUST be defined to prevent runaway processes.

*   `timeout` (duration string): The hard wall-clock ceiling for the run (`default: "1m"` for single-shot runs).
    *   When `duration` or `ramp_up` is configured and `timeout` is omitted, `timeout` auto-extends to `ramp_up + duration + max(2 * step_timeout, 30s)` so the steady-state window runs cleanly inside the safety ceiling.
    *   If an explicit `timeout` is shorter than `ramp_up + duration`, compilation rejects the plan loudly.
    *   If a VU exceeds `timeout` (either during ramp-up wait or mid-iteration), the Manager terminates that VU and marks it `TimedOut` (`RunState::Failed`).
*   `step_timeout` (duration string, default: "10s"): The default timeout for individual steps if not explicitly defined within the step itself.
    Set `timeout` on a step to override this default. `step_timeout` is not a valid step key.
    For example, `config: {step_timeout: 5s}` sets the default, and `timeout: 150ms` on a step overrides it.
*   `think_time` (duration string, optional): Wait after each leaf step without adding a step result or step latency.
    A step can override the default with its own `think_time`. Set `0ms` to disable the wait for that step.
    Use a fixed duration such as `50ms` or `1s`. Runtime `${...}` interpolation is not supported for this field.
    Explicit pacing on a loop or parallel step occurs after that step. Default pacing applies to its leaf steps.
    Async steps pace the VU after dispatch. Cancellation, circuit-breaker trips, and run deadlines interrupt waits.
    Parallel group latency excludes branch pacing using the longest non-pacing branch time.
    The wait contributes to elapsed run time and therefore affects measured throughput.

### 3.4 Mock Resolution Strategy

When steps define `mock` blocks (see Section 7.6), the `mock_strategy` config field determines globally how the engine resolves step execution:

*   `mock_strategy` (enum, default: `auto`): Controls mock activation.
    *   `auto`: Steps with a `mock` block use their mock response. Steps without `mock` call real services.
    *   `disabled`: All `mock` blocks are ignored. Every step executes against real services.
    *   `required`: Every step MUST define a `mock` block. Steps without one fail immediately. Used for fully offline testing.

```yaml
config:
  mock_strategy: auto
  timeout: 5m
```

> **Future Extension:** A `record` strategy is planned for a future release, which would execute against real services while capturing request/response pairs for automatic mock generation.

### 3.5 HTTP Error Handling, Variable Strictness & Tracing Controls

*   `fail_on_http_error` (boolean, default: `true`): When `true`, HTTP status codes `>= 400` fail the step unless the step defines `expected_status`, `fail_on_http_error: false`, or a response status rule in `validate`.
*   `isolated_client` (boolean, default: `false`): By default, all HTTP/HTTPS steps share a worker-level `reqwest::Client` connection pool keyed by `(tls_profile, proxy_env, pool, timeout, cookie_mode)` even when `connection:` is omitted, while keeping cookies strictly isolated per Virtual User via a task-local cookie jar. Set `config.isolated_client: true` (or step-level `isolated_client: true`) to opt into a dedicated per-VU `reqwest::Client` and connection pool.
*   `strict_variables` (boolean, default: `false`): When `true`, fails steps cleanly before any wire request is sent (and fails `data_sources` loading prior to VU launch) if any `${...}` interpolation expression remains unresolved, cannot evaluate its generator, or is empty (`${}`).
    *   Can also be enabled or overridden per execution via CLI (`atlasuri run --strict-vars`), REST `POST /api/v1/tests/run` (`strict_variables: true`/`false`), or MCP `run_test` (`strict_variables: true`/`false`).
    *   Validates request/protocol fields (`endpoint`, `method`, `connection`, `topic`, `service`, `query`, `params` keys and values, `headers`, `metadata`, `body`, `message`, `proto`, `proto_includes`, `descriptor_set`, `tls`, `ldap`), inherited `config.grpc`/`config.ldap` defaults, `mock` latency/headers/body/message/rows, `loop.from`/`loop.count`, `data_sources`, and post-extraction `validate` and `track_metric` expressions. Raw Rhai `script` blocks are excluded because Rhai uses `${...}` natively inside backtick strings.
    *   Use `$${literal}` to emit a literal `${literal}` string without triggering an unresolved-variable error.
    *   Defined context variables or JSON fields whose value is `""` (empty string) or `null` count as resolved and do not trigger an error.
    *   Strict unresolved-variable step failures fail fast without consuming `retry` attempts while still honoring `on_failure` branching.
*   `trace_mode` (enum): Controls per-step trace persistence and `request`/`response` payload capture in results. All modes (`full`, `failures_only`, and `off`, both local and distributed across Worker shards) use a streaming `HDRHistogram` collector and `FailureGroupAggregator` (`src/metrics/failure_summary.rs`) so full step counts, latency percentiles (`min`/`avg`/`p50`/`p95`/`p99`/`max`), `vu_stats`, `custom_metrics`, `validation.business_rules`, and deduplicated `failure_groups` are merged into `RunSummary` without holding raw step vectors in RAM.
    *   `full` (default when `virtual_users <= 5`, `config.duration` is omitted, and `config.iterations` is omitted or `1`): Persists full `StepResult` rows including redacted request/response headers and bodies (masking sensitive JSON keys as `"[REDACTED]"`), up to a safety cap of `10,000` stored rows per run (`ATLASURI_MAX_STORED_TRACES_PER_RUN`), setting `step_traces_truncated: true` if exceeded while continuing metric aggregation.
    *   `failures_only` (default when `virtual_users > 5`, `config.duration` is set, `config.iterations > 1`, or `config.iterations: until_eof`): Persists zero passing `StepResult` rows and stores up to `5` sampled failure traces (with request/response payloads) per `(step_name, error_signature)`, bounded by the `10,000`-row per-run cap (`step_traces_truncated: true` if exceeded).
    *   `off`: Persists zero `StepResult` rows (`results` is empty), skips `context_before`/`context_after`/`context_diff` snapshotting on non-traced steps, and retains the streaming `HDRHistogram` run summary, operational metadata, and deduplicated `failure_groups` (counts, affected VUs, sample VU IDs, and first/last seen timestamps).
*   `circuit_breaker` (object): Moving-window **System vs Business Failure Circuit Breaker** preventing wasted iterations when the System Under Test suffers a transport or server outage, while letting expected business errors (`4xx`, validation mismatches, script errors, or recovered `retry`/`on_failure` steps) continue across remaining iterations.
    *   Defaults to `enabled: true` on multi-iteration live runs (`config.duration` set, `config.iterations: until_eof`, or `config.iterations > 1` when `mock_strategy` is `auto` or `disabled`), and `enabled: false` on single-iteration runs or offline mock-only runs (`mock_strategy: required`) unless explicitly configured via `config.circuit_breaker`.
    *   **Fields:**
        *   `enabled` (boolean): Explicitly enable or disable the circuit breaker.
        *   `window` (duration string, default `"30s"`): Sliding lookback horizon for failure-rate calculation.
        *   `min_samples` (integer `>= 1`, default `10`): Minimum non-recovered steps inside the active window before evaluating `failure_rate_threshold`.
        *   `failure_rate_threshold` (float in `(0.0, 1.0]`, default `0.50`): Trip if `(system_failures_in_window / samples_in_window) >= failure_rate_threshold` once `samples_in_window >= min_samples`.
        *   `consecutive_failures` (optional integer `>= 1`, default `5`; set `0` or omit only if using rate-only or default behavior — validated `>= 1` when specified): Trip immediately after this many consecutive **system** failures even before `min_samples` is reached.
    *   **Classification:** Unrecovered transport/connection/timeout errors, HTTP `>= 500`, gRPC status codes `DEADLINE_EXCEEDED (4)`, `RESOURCE_EXHAUSTED (8)`, `INTERNAL (13)`, `UNAVAILABLE (14)`, `UNKNOWN (2)`, and LDAP server-outage codes classify as `FailureClass::System`. Unrecovered HTTP `4xx`, assertion/validation mismatches, `strict_variables` errors, and script failures classify as `FailureClass::Business`. Steps recovered by `retry` or `on_failure` count as healthy successes against consecutive system failure streaks.
    *   **Trip Behavior:** Cancels all VUs immediately, marks the run `Failed("Circuit breaker tripped: ...")`, increments the Prometheus counter `atlasuri_circuit_breaker_trips_total`, records `"Skipped (CB)"` (zero steps executed) or `"Aborted (CB)"` (stopped mid-run) on affected `vu_stats` entries, and populates `RunSummary.circuit_breaker` (`tripped`, `tripped_at`, `reason`, `tripped_vu_id`, `threshold_config`, `skipped_vu_count`, `aborted_vu_count`).

### 3.6 gRPC Defaults (`config.grpc`)

Shared defaults MAY be declared once under `config.grpc` and inherited by every `grpc` / `grpc.server_streaming` step unless overridden on the step itself:

```yaml
config:
  grpc:
    endpoint: "https://api.example.com:443"
    proto: protos/service.proto
    proto_includes:
      - protos
    descriptor_set: target/service.bin # Optional alternative to proto / reflection
    preserve_proto_field_names: true   # Optional (default: false -> camelCase)
    metadata:
      authorization: "Bearer ${$context.token}"
    tls:
      ca_cert: certs/ca.pem
      client_cert: certs/client.pem
      client_key: certs/client.key
      domain_name: api.example.com
```

*   **Precedence:** Step-level `endpoint`, `proto`, `proto_includes`, `descriptor_set`, and `tls` override `config.grpc.*`.
*   **Metadata Merge:** `config.grpc.metadata` and step-level `metadata` (or `headers`) are merged per key; step-level values overwrite `config.grpc.metadata` on key collision.
*   **Response Field Naming (`preserve_proto_field_names`):** By default (`false` / omitted), Protobuf responses and decoded `grpc-status-details-bin` details serialize to canonical Protobuf JSON `camelCase` (`json.fString`). Set `preserve_proto_field_names: true` to serialize responses (unary, nested, repeated, server-streaming, and decoded error details) using exact `.proto` field names (`json.f_string`) so inputs and assertions share consistent naming.

### 3.7 LDAP Defaults (`config.ldap`)

Shared defaults MAY be declared once under `config.ldap` and inherited by every `ldap` / `ldaps` step unless overridden on the step itself:

```yaml
config:
  ldap:
    endpoint: "ldap://localhost:389" # Use "ldap://noop" for local non-failing validation
    bind_dn: "cn=readonly,dc=example,dc=com"
    bind_password: "${LDAP_BIND_PASSWORD}"
    base_dn: "dc=example,dc=com"
    pool_size: 8
    timeout: "10s"
    no_tls_verify: false
    starttls: false
```

CAUTION: Never enable `no_tls_verify: true` outside isolated local proxy or container testing, because it disables TLS certificate verification.

*   **Precedence & Env Fallbacks:** Resolution order per step is step (`endpoint` / `connection` / `ldap.*`) -> `config.ldap.*` -> environment variables (`LDAP_URL`, `LDAP_BIND_DN`, `LDAP_BIND_PASSWORD`, `LDAP_BASE_DN`, `LDAP_POOL_SIZE`, `LDAP_TIMEOUT_SECS`, `LDAP_TLS_NO_VERIFY`, `LDAP_STARTTLS`).
*   **No-op Target:** Setting `endpoint` to `noop`, `ldap://noop`, `ldaps://noop`, or `noop://ldap` executes the LDAP step locally without opening a socket, returning `status_code: 0`.

### 3.8 Environment-Namespaced Auth, TLS & Connection Profiles

Reusable credentials, TLS/mTLS certificates, and protocol connection pools MAY be defined centrally in `~/.atlasuri/profiles.yaml`, `--profiles <file>`, persistent storage (`atlasuri profiles ...` backed by SQLite or PostgreSQL), REST API (`/api/v1/environments/...`), MCP tools, or the Admin UI under named **Environment** namespaces (`default`, `dev`, `stage`, `prod`, etc.). Resolution checks `(env, name)` first and falls back to `("default", name)`. In distributed runs, the Manager decrypts and bundles only run-scoped profiles and compressed `data_sources` artifacts to claiming Workers over gRPC without granting Workers direct database or `ATLASURI_MASTER_KEY` access.

*   **Plan-Level Controls (`config`):**
    *   `env` (optional string, default `"default"`): Active environment namespace; overridable via CLI `--env <name>`, REST `POST /api/v1/tests/run` (`env`), Replay (`config.env`), and MCP `run_test`/`validate_dsl`.
    *   `connection` (optional string): Default named connection profile applied to steps unless overridden.
    *   `auth_profile` (optional string): Default named auth profile applied to steps unless overridden.
    *   `tls_profile` (optional string): Default named TLS profile applied to steps unless overridden.
*   **Step-Level Controls:**
    *   `connection` (optional string): Named connection profile (or raw inline URI for legacy plans).
    *   `path` (optional string): Relative HTTP path joined onto `connection.base_url`.
    *   `auth_profile` (optional string): Named auth profile override for this step.
    *   `tls_profile` (optional string): Named TLS profile override for this step.
*   **Override Precedence:** `Step inline > Step profile ref > Connection inline/ref > Plan config default`.
*   **Mutual Exclusion:** A `connection` MUST NOT specify both `auth_profile` and inline `auth`, nor both `tls_profile` and inline `tls`. A `tls_profile` MUST NOT specify both `*_path` and `*_pem` for the same certificate/key slot, nor partial mTLS (`client_cert` without `client_key`).
*   **Auth Profile Types (`auth_profiles`):** `bearer`, `basic`, `api_key` (`header` XOR `query_param`, optional `prefix`), `credentials`, `oauth2_client_credentials` (`client_secret_basic` | `client_secret_post`, proactive refresh, optional `tls_profile`, `retry_on_401`), and generic `token_endpoint` (custom HTTP login + `token_json_path`). Dynamic token issuers share a worker-wide single-flight `OAuthTokenCache` across all VUs.
*   **Kafka & Azure Event Hubs Security Profiles:** `kafka` / `eventhub` connections support `security_protocol` (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`), `tls_profile` or `pkcs12_path`/`pkcs12_password`, `sasl` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER`, and optional `GSSAPI` with the `kafka-gssapi` Cargo feature) with `token_provider` (`static`, `oidc_client_credentials`, `azure_entra`, `aws_msk_iam`), and AEH shortcuts (`namespace`, `connection_string`, `azure_entra`).
*   **Event Hubs workload identity:** Set `azure_entra.credential: workload_identity`. The Azure SDK uses `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, and `AZURE_FEDERATED_TOKEN_FILE` when profile values are absent. Atlasuri acquires the token before Kafka connects. Token acquisition errors fail the step.
*   **Worker-Shared Pooling (`PoolManager`):** HTTP steps default to a worker-shared `reqwest::Client` pool keyed by `(tls_profile, proxy_env, pool, timeout, cookie_mode)` even when `connection:` is omitted, preserving per-VU cookie isolation via `TaskLocalCookieStore` unless `isolated_client: true` is set. Named protocol clients also share run-scoped pools (`max_connections`, `acquire_timeout`, `idle_timeout`, `max_idle_per_host`, HTTP `cookie_mode: per_vu | none`, gRPC `channels`) with protocol-specific keys. PostgreSQL isolates different credentials, TLS material, endpoints, and pool settings.
*   **gRPC and LDAP TLS** — Both accept a CA bundle, a client certificate chain, and a matching private key. Use `*_path` or `*_pem` in a TLS profile. gRPC uses `domain_name` for SNI and certificate verification. LDAP uses it for certificate verification. LDAP requires `ldaps://` or `starttls: true` with a TLS profile. gRPC requires HTTPS or a bare host and port with a TLS profile.
*   **gRPC timeouts** — The step timeout overrides the connection timeout. The channel request timeout defaults to 30 seconds. Connection establishment uses `pool.acquire_timeout`, then the configured request timeout, then 10 seconds. The worker still enforces its step deadline.
*   **gRPC OAuth** — `retry_on_401` defaults to true for dynamic token profiles. On `UNAUTHENTICATED`, concurrent calls share one token refresh. Atlasuri retries once before any streamed messages arrive. An explicit step authorization header disables this refresh.
*   **Kafka production** — The Kafka client selects partitions for unkeyed records. Do not assume a fixed partition or cross-partition ordering.
*   **PostgreSQL TLS** — A TLS profile requires encryption and certificate name verification by default.

CAUTION — `insecure_skip_verify: true` disables server certificate verification. Use it only in isolated development tests.

The Admin UI can remove an empty environment. Delete its profiles and variables first.
The default environment remains available. Existing plans retain their configured environment names.

*   **Strict Pre-Run Validation:** Unknown `connection`, `auth_profile`, or `tls_profile` references fail loudly before launching VUs.

```yaml
test: orders.profile_driven
config:
  env: dev
  connection: orders_api
  virtual_users: 20
scenario:
  - name: list_orders
    protocol: https
    path: /v1/orders
    method: GET
    validate:
      - response.status == 200
```

### 3.9 Namespaced Scoped Global Variables

Global variables MAY be stored per environment and dotted test namespace scope (`*` for environment-global, or prefix such as `payments` / `payments.checkout`) under `ProfileKind::Variables` in SQLite/PostgreSQL storage, `profiles.yaml` (`variables:`), REST (`/api/v1/environments/{env}/variables`), CLI (`atlasuri profiles ... --kind variables`), MCP (`list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`, or `list_profiles`/`create_profile`/`update_profile`/`delete_profile` with `kind: "variables"`), or the Admin UI **Variables** tab. Each variable carries a typed `VariableValue` (`string`, `integer`, `float`, `bool`), optional `secret: true` (AES-256-GCM encrypted at rest and masked as `"[REDACTED]"`), and optional `description`.

*   **Two-Dimensional Resolution Order (`env` × `test_namespace`):** For a run with environment `env` and dotted test identifier `test: payments.checkout.smoke`, resolution walks most-specific to least-specific scope in `env`, then falls back to the same scope chain in `"default"`:
    `(env, payments.checkout.smoke) -> (env, payments.checkout) -> (env, payments) -> (env, *) -> (default, payments.checkout.smoke) -> (default, payments.checkout) -> (default, payments) -> (default, *)`.
*   **Three-Stage Substitution Pipeline:**
    1.  *Variable Graph & Secret Resolution:* Expands `${ENV}`/`env://` URIs via `SecretResolver` and resolves `{{other_var}}` references with DFS cycle detection and a max nesting depth of `8`.
    2.  *Cross-Profile Interpolation:* Expands `{{var}}` / `{{global.var}}` in memory across non-secret fields of `connections` (`base_url`, `endpoint`, `brokers`, `nodes`, `keyspace`, `topic`, `bind_dn`, `base_dn`, `url`, `host`, `database`, `headers`, `metadata`) and `auth_profiles` (`token_url`, `scope`, `audience`, `header`, `query_param`, `prefix`).
    3.  *Config-Time AST Parameterization & VU Seeding:* Parses YAML to `serde_yaml::Value` (never raw text replacement, preventing YAML injection) and substitutes exact `"{{var}}"` scalars losslessly as native `integer`/`float`/`bool`/`string` values across `config` and `data_sources` (plus embedded string interpolation), while leaving `scenario`, `functions`, and `validation` for per-VU runtime resolution (`{{var}}`, `{{global.var}}`, `${var}`).
*   **HTTP protocol alias:** Connection profiles accept `protocol: https` as an alias for `http`. Atlasuri stores and returns the canonical name `http`. The `base_url` scheme selects HTTP or HTTPS.

*   **Precedence Chain:** `VU runtime (extract / set / loop / data_source) > Replay override > Plan config.variables > Profile global variables`. Using `{{global.var}}` or `${global.var}` reads the unshadowed profile global value directly even when `<var>` is shadowed locally.
*   **Guardrails & Auditing:**
    *   `config.env` MUST NOT contain `{{...}}` placeholders (because `config.env` selects which environment's variables to load).
    *   With `config.strict_variables: true`, unresolved `{{missing}}` placeholders in `config`, `data_sources`, `connections`, or `scenario` fail loudly before wire dispatch.
    *   Type mismatches (for example supplying a string variable to `config.virtual_users`) fail compilation with field diagnostics.
    *   `RunOperationalStats` and `RunSummary` record non-secret `resolved_global_variables` alongside `secret_variable_names` (never secret values), while `run:<id>:yaml` keeps raw `{{var}}` placeholders intact for cross-environment Replay.

### 3.10 Azure Key Vault Dynamic Secret & Configuration Resolution

Profile fields (`auth_profiles`, `connections`, `tls_profiles`, headers, URLs) and global `VariableProfile` entries (both `secret: true` and `secret: false`) MAY fetch values dynamically from Azure Key Vault via the `azure-kv://` scheme using Azure Key Vault REST API URLs (`?api-version=7.4`).

*   **Supported Formats:**
    *   **Shorthand (latest):** `azure-kv://<vault-name>/<secret-name>`
    *   **Shorthand (version-pinned):** `azure-kv://<vault-name>/<secret-name>/<version>`
    *   **Explicit Key Vault API URL:** `azure-kv://https://<vault-name>.vault.azure.net/secrets/<secret-name>[/<version>]` (also allows `.vault.usgovcloudapi.net`, `.vault.azure.cn`, and `.vault.microsoftazure.de`; all other hosts are rejected for SSRF protection).
    *   **Embedded Interpolation:** `AccountEndpoint=https://acct.documents.azure.com:443/;AccountKey=${azure-kv://<vault-name>/cosmos-master-key};`
*   **Entra ID Authentication (`ATLASURI_AZURE_KV_AUTH_MODE`):**
    *   `default` (tries `client_secret`/`client_certificate` env vars -> AKS `workload_identity` -> ACA/VM `managed_identity` -> local `developer_tools` / `az login`).
    *   Explicit modes: `managed_identity` (supports System-Assigned MI when `AZURE_CLIENT_ID` is unset, or User-Assigned MI when `AZURE_CLIENT_ID` is set), `workload_identity`, `client_secret`, `client_certificate`, `azure_cli`, `developer_tools`.
    *   Grant the runtime identity the **`Key Vault Secrets User`** RBAC role on the vault.
*   **Hybrid Caching, Revalidation & Stale-on-Outage:**
    *   `ATLASURI_AZURE_KV_CACHE_TTL_SECS` (default `900` = 15m; set to `0` to disable caching or `infinite` for process-lifetime caching).
    *   `ATLASURI_AZURE_KV_IMMUTABLE_TTL_SECS` (default `3600` = 1h for version-pinned immutable secrets).
    *   `ATLASURI_AZURE_KV_CACHE_MAX_ENTRIES` (default `1024`, LRU eviction with `SecretString` zeroization).
    *   `ATLASURI_AZURE_KV_REFRESH_COOLDOWN_SECS` (default `15` for reactive rotation refreshes).
    *   `ATLASURI_AZURE_KV_API_VERSION` (default `7.4`), `ATLASURI_AZURE_KV_TIMEOUT_SECS` (default `10`), `ATLASURI_AZURE_KV_MAX_RETRIES` (default `3`).
    *   Concurrent cold lookups coalesce via singleflight so high-VU runs issue **1** Key Vault HTTP request per secret.
    *   During transient Key Vault outages (`5xx`, `429`, DNS/connect/timeout), Atlasuri keeps serving the last known good cached value indefinitely and logs a `WARN`. Cold-cache errors and explicit revocations (`401`, `403`, `404`, disabled secrets) fail loudly and evict revoked entries.
*   **Redaction Policy:** `AuthProfile` credentials and bearer tokens are always redacted via `SecretString`. For `VariableProfile`, values fetched from Key Vault are redacted as `[REDACTED]` only when `secret: true`.
*   **Admin & Metrics:**
    *   `GET /api/v1/secrets/cache/stats` returns non-sensitive cache counters and key names.
    *   `POST /api/v1/secrets/cache/invalidate` flushes all cached entries or a single `{"ref": "azure-kv://..."}` key.
    *   Prometheus `/metrics` exposes `atlasuri_secret_cache_hits_total`, `atlasuri_secret_cache_misses_total`, `atlasuri_secret_revalidations_total`, `atlasuri_secret_fetch_errors_total`, and `atlasuri_secret_cache_entries`.

#### Managed test case inputs

The Admin UI prompts for HTTP template values and configured request parameters.
During launch, `variables` seed the VU context and override values from `config.variables`.
The launch API accepts `requests` keyed by unique HTTP step name.
Use `endpoint` or `path` to replace the target. Use `params` and `headers` to merge fields.
Header names match case-insensitively.
The overrides apply to the current run and do not change the test case version.

#### Replay per-step request overrides

A single run replay (`POST /api/v1/tests/runs/{run_id}/replay`) accepts `requests` keyed by unique HTTP step name, in addition to `request_bodies`.
Each step entry in `requests` supports:
- `endpoint` or `path`: replace the step target URL or path (mutually exclusive).
- `params` and `remove_params`: merge query parameters or remove existing keys before merging.
- `headers` and `remove_headers`: merge HTTP headers or remove existing headers case-insensitively before merging.
- `auth_profile` or `clear_auth_profile`: override or clear the step's named authentication profile (mutually exclusive).
- `body` or `clear_body`: override (`format: json` or `format: raw`) or remove the step's request body (mutually exclusive).
JSON bodies set `Content-Type: application/json`. Raw bodies keep the configured headers.
Replay applies all overrides before compilation and scrubs sensitive headers before storing the replayed run plan. The original run and its YAML stay intact.

### 3.10 Live connection probes

Validation defaults to static checks. A live probe requires a CLI flag or API argument.
The plan YAML does not enable probes.

CAUTION — Live probes contact the configured services and may request tokens or generate authentication logs.

1. Run `atlasuri validate --plan plan.yaml --profiles profiles.yaml`.
2. Run `atlasuri validate --plan plan.yaml --profiles profiles.yaml --probe --probe-timeout 5s`.
3. Check `valid`, `errors`, and each entry in `probes`.

MCP `validate_dsl` and REST `POST /api/v1/tests/validate` accept the same JSON fields.

```json
{
  "yaml_content": "test: orders.check\nconfig: {mock_strategy: disabled}\nscenario:\n  - {name: orders, protocol: http, connection: orders_api, path: /v1/orders}\n",
  "env": "dev",
  "probe": true,
  "probe_timeout": "3s"
}
```

The default timeout is five seconds per target, including authentication.
A timeout requires a probe and a positive duration, such as `500ms` or `3s`.
The caller checks connections from the CLI host or the server that handles validation.
A successful probe does not guarantee access from every distributed worker.

| Protocol | Live operation | Success condition |
|---|---|---|
| HTTP and HTTPS | Authenticated HEAD without a body or redirect follow-up | HTTP 200–399 |
| gRPC | Health `Check` for the service, then reflection if health returns `UNIMPLEMENTED` | `SERVING` or the requested method exists in reflection v1 or v1alpha |
| PostgreSQL and database feeds | `SELECT 1` | The server returns 1 |
| Cassandra and Cosmos DB Cassandra API | Open a session with the configured keyspace | The driver establishes the session |
| Cosmos DB NoSQL (`cosmos` / `cosmos_nosql` / `cosmosdb.nosql`) | Account-key signed HTTPS `GET /dbs` or SDK database/container probe | HTTP 200 or container metadata read succeeds |
| Apache Solr (`solr` / `solrcloud` / `apache_solr`) | `GET /{collection}/admin/ping?wt=json` (or `GET /admin/info/system?wt=json` when no collection is set) | HTTP 2xx across at least one healthy node |
| Kafka and Event Hubs | Read topic metadata with automatic topic creation disabled | The topic and selected partitions exist |
| LDAP and LDAPS | Acquire a connection with the service account | The bind succeeds |
| Arrow Flight and FlightSQL (`arrow_flight` / `flight_sql`) | `GetSqlInfo` (fallback: `GetFlightInfo`) | The server responds with metadata |

Atlasuri checks nested loops and parallel branches once per distinct configuration.
It skips mocked steps, scripts, and local LDAP no-op steps.
It does not run scenario SQL, CQL, business RPCs, user binds, or Kafka writes.
A target that requires a value from a script, feed row, or earlier response can fail resolution.
Provide a fixed target or a profile variable for that check.

For NoSQL, use a validation-only step with an HTTPS account root URL and a bearer profile containing the Base64 account key.
Use an environment secret reference for the key. The probe requires certificate verification and does not follow redirects.
See [the NoSQL cookbook example](./COOKBOOK.md#live-cosmos-db-tls-validation).

Static errors prevent network checks. A failed probe sets `valid` to `false` and the CLI exits with code 1.
Successful static validation with probes enabled returns an empty `probes` array when no live targets exist.
Each report identifies the first matching step and its connection profile or host.
The report omits URL credentials, paths, queries, headers, and response bodies.

```json
{"step":"orders","protocol":"http","target":"orders_api","ok":true,"latency_ms":24,"detail":"HTTP HEAD returned 200"}
```

### 3.11 Distributed Failover and Rebalancing (`config.resilience`)

Optional configuration governing worker crash failover, graceful `SIGTERM` handoff, `shard_epoch` fencing, and mid-run elastic worker rebalancing for functional (`iterations`), `duration`, and `adaptive` distributed runs:

```yaml
config:
  virtual_users: 240
  resilience:
    failover_enabled: true                # Reassign lost/draining shards (default: true)
    max_shard_reassignments: 2            # Max infra failovers per shard (0..=5, default: 2)
    requeue_grace_timeout: 30s            # Max wait when zero healthy workers remain (5s..=300s)
    functional_retry_policy: safe_replay  # "safe_replay" (default) | "fail_fast"
    rebalance_on_worker_join: true        # Attach elastic shards on adaptive/duration runs (default: true)
    rebalance_cooldown: 10s               # Minimum interval between elastic rebalances (5s..=120s)
    drain_timeout: 15s                    # Max wait for in-flight iterations on SIGTERM (1s..=60s)
    worker_pool: load                     # Worker pool tag affinity (pool=<value>); omit/"auto" for any worker
    priority: normal                      # Scheduling lane: "high" | "normal" | "low"
```

*   **Compile-Time Guardrails:** `max_shard_reassignments` must be `0..=5` (`failover_enabled: false` sets it to `0`); `requeue_grace_timeout` must be `5s..=300s`; `rebalance_cooldown` must be `5s..=120s`; `drain_timeout` must be `1s..=60s`; `functional_retry_policy` must be `"safe_replay"` or `"fail_fast"`; `worker_pool` must not be empty or contain whitespace/`=` (`"auto"` normalizes to any worker); `priority` must be `"high"`, `"normal"`, or `"low"` (defaults to `"high"` for single-iteration functional runs and `"normal"` otherwise).
*   **Worker Pool Affinity & Priority Lanes:** Workers register capability tags via `--tags pool=<value>` (or `ATLASURI_WORKER_TAGS`). The cluster dispatcher sorts queued runs by `(priority DESC, fifo_order ASC)` and tracks blocked `(priority, worker_pool)` lanes independently so blocked `normal`-priority load runs never starve `high`-priority functional runs or other pools. Elastic rebalancing only attaches workers matching `worker_pool`.
*   **Infra-Only Failover:** Failover triggers only on worker lease expiry or `DeregisterWorker(draining: true, draining_shard_ids)`. HTTP `4xx`/`5xx`, assertion mismatches, script errors, and `SystemFailureCircuitBreaker` trips never trigger shard failover.
*   **Epoch Fencing & Winning-Epoch Aggregation:** Every reassignment increments `run_shards.shard_epoch`. Late/zombie worker `HeartbeatAndReport` or `CompleteShard` payloads with a stale `shard_epoch` are rejected (`should_cancel: true`, `atlasuri_stale_epoch_rejections_total`), and `try_finalize_run` aggregates only buckets and traces belonging to each shard's winning `shard_epoch`.
*   **Elastic Rebalancing & Adaptive Hold:** When `rebalance_on_worker_join: true`, newly online workers joining an active `adaptive` or `duration` run receive elastic shards (`is_elastic: true`) after `rebalance_cooldown`. Any failover or elastic join triggers a one-window `Hold("worker_rebalance")` in `AdaptiveController`.
*   **Telemetry:** Recorded in `RunSummary.rebalance` (`failover_count`, `elastic_scale_events`, `stale_epoch_rejections`, `events`), exposed in MCP `get_run_results`, and exported via `atlasuri_shard_failovers_total`, `atlasuri_shard_rebalances_total`, and `atlasuri_stale_epoch_rejections_total`.

## 4. Data Sources and Generation

Robust enterprise testing requires realistic data distributions, spanning synthetic mock data and genuine subsets of production data. 

### 4.1 The Faker Integration (`$faker.*`)

eDSL integrates deeply with a faker library for generating synthetic data. In any templated context string, expressions starting with a `$` variable reference MUST be evaluated by the execution engine at runtime by calling appropriate functions on the respective data source or utility.

*   **Faker Methods:** Supports standard faker categories such as `uuid`, `name`, `address`, `internet`, and `commerce`. (e.g., `${$faker.username()}`).
*   **Random Utility:** For explicit ranges and selections (e.g., `${$random.decimal(10, 1000)}`, `${$cycle(['USD', 'EUR', 'GBP'])}`).

### 4.2 Database and External File Feeds

eDSL supports loading data feeds from Postgres databases, RFC-4180 CSV files, and JSON files (JSON arrays of objects, single objects, or NDJSON) prior to VU launch. File-backed feeds (`csv`, `json`) are indexed via memory-mapped `MappedDataSource` **Elias-Fano quasi-succinct byte-offset indices** (`2 + ceil(log2(U/n))` bits/row; `CsvContiguousStarts` for contiguous CSV and `InterleavedStartEnd` for JSON/NDJSON or gapped CSV) without loading rows or `16`-byte `RowSpan` tables into heap RAM, and can reference either a local file path or a registered dataset URI (`path: "dataset://<id_or_name>"`) uploaded via `POST /api/v1/data-sources`. Uploaded datasets also generate a checksummed, little-endian `<sha256>.ef.v1` sidecar index (`0444`, replicated in `FeedBlobStore` and streamed via `StreamDataSource`); Managers and Workers load `<sha256>.ef.v1` directly to skip full-file scans, falling back gracefully (with single-pass rebuild, self-healing on writable Manager caches, and `atlasuri_data_feed_sidecar_total` / `atlasuri_data_feed_index_*` Prometheus metrics) if the sidecar is missing, corrupt, or version-mismatched. `GET /api/v1/data-sources` and `inspect_data_source` report `index_format` (`"elias_fano"`) and `index_byte_size`. If any file/dataset is missing/empty or a database is unreachable, the run fails loudly (`RunState::Failed`) before spawning VUs.

```yaml
data_sources:
  - name: customers
    source: csv
    path: "dataset://users_prod" # Local filesystem path or registered dataset://<id_or_name>
    sampling: shuffle            # 'sequential' (default), 'random', or 'shuffle'
    sample_size: 1000000         # Optional deterministic unique subset size (>= 1)
    max_uses: 3                  # Optional max global dispatches per sampled row (>= 1)
    lease_batch_size: 5000       # Distributed DB lease batch size (default: 5000)
    on_exhausted: stop_vu        # 'stop_vu' (default for duration runs) or 'fail' (default for single-iteration runs)
```

*   `source` (enum): Specifies the feed type (`postgres`, `database`, `csv`, or `json`). `postgres` and `database` use the same PostgreSQL loader.
*   `connection`: URI string pointing to the Postgres data source (supports `${ENV_VAR}` interpolation) OR the name of a `postgres` connection profile in the active environment (§3.8).
*   `query` or `path`: SQL query string, local file path (supports `${ENV_VAR}` interpolation), or `dataset://<id_or_name>` URI pointing to a dataset registered in `data_sources`.
*   `sampling`: Determines how records are handed out per VU iteration (`sequential` default, `random`, or `shuffle`). Deterministic zero-memory cycle-walking Feistel schedules (`FeistelSchedule`) ensure identical sampling and permutations across Primary and Secondary Managers during HA failover without allocating index arrays.
    *   `sequential` without `sample_size` dispatches rows in exact file/query order. `sequential` with `sample_size` dispatches the deterministically sampled subset in Feistel slot order (`f_K(0), f_K(1), ...`) rather than sorted file order.
    *   > **Statistical & Versioning Note:** `FeistelSchedule` uses a keyed pseudorandom permutation family (not a uniform draw over all `N!` permutations), designed for load-test data feeds rather than statistical or cryptographic applications. An explicit `seed` guarantees identical row selection only within the same Atlasuri version.
*   `sample_size` (optional integer >= `1`): Deterministically samples `sample_size` unique rows without replacement via a keyed Feistel bijection (clamped to total rows when `sample_size > total_rows`).
*   `max_uses` (optional integer >= `1`): Caps total global dispatches per sampled row across all VUs and distributed workers. When `max_uses` is combined with `random` or `shuffle`, the engine evaluates a cycle-walking Feistel bijection over `[0, k * max_uses)` modulo `k` in `O(1)` space so persisted `next_cursor` alone guarantees zero-duplicate HA failover.
*   `lease_batch_size` (optional integer >= `1`, default `5000`): Number of row spans leased atomically per Manager `LeaseDataBatch` gRPC call in distributed runs.
*   `has_header` (optional boolean, default `true`, CSV-only): Controls whether row 1 of a `source: csv` feed is parsed as column names (`true`) or treated directly as data row `0` (`false`). Rejects `has_header` on non-CSV sources (`json`, `database`, `postgres`, `faker`).
*   `columns` (optional ordered list `["col_a", "col_b"]`, name-to-index map `{ user_id: 0, tier: 2 }`, or index-to-name map `{ 0: "user_id", 2: "tier" }`, valid only when `source: csv` and `has_header: false`): Explicit column names for headerless CSV files.
    *   When `has_header: false` and `columns` is omitted, Atlasuri assigns zero-based positional keys `col_0`, `col_1`, ..., `col_{W-1}` inferred from row 1's column count `W`.
    *   Both `MappedDataSource` and `FeedStore` enforce uniform row width across all rows of a headerless CSV file (`columns.len()` for an ordered list, or the max declared index + 1 when sparse index mapping is used) and reject empty, duplicate, whitespace-only, or out-of-bounds column declarations at schema/compile time.
*   `repeat` (optional enum: `forever` | `once`, default `forever` unless `config.iterations: until_eof` applies): Controls whether a finite feed (`csv`, `json`, `database`, `postgres`) wraps around after reaching EOF (`forever`) or stops cleanly after consuming every row once (`once`, defaulting `on_exhausted` to `stop_vu` unless `on_exhausted: fail` is explicitly specified). `repeat: once` cannot be used with `source: faker`.
*   `on_exhausted` (optional enum: `stop_vu` | `fail`): Action when `max_uses`, `repeat: once`, or `until_eof` exhaustion is reached (`stop_vu` finishes the VU cleanly; `fail` marks the run failed). Defaults to `stop_vu` when `config.duration` is set, `config.iterations: until_eof` is set, or `repeat: once` is set; defaults to `fail` otherwise.
*   `seed` (optional `u64`): Explicit deterministic schedule seed override for reproducible sampling and shuffling within the same Atlasuri version.
*   **Namespaced Variable Seeding & Redaction:** Each VU draws a fresh row on iteration `0` and at every subsequent iteration boundary into namespaced context variables `<name>.<column>` and `<name>` (full JSON row string). Both namespaced sensitive keys (e.g., `customers.password` or headerless `users_ordered.api_secret`) and nested sensitive JSON keys inside `<name>` are automatically redacted as `"[REDACTED]"` in traces and `context_before`/`context_after` snapshots (which power the Admin UI `Initial VU Variables` panel).
*   **Full-Dataset Access (`$data_sources.<name>` / Rhai Helpers):** Tabular data sources (`csv`, `json`, `database`, `postgres`) can also be accessed via `${$data_sources.<name>}` or inside Rhai scripts via `data_source_len("<name>")` (O(1)) and `data_source_rows("<name>")` (capped at `10,000` rows on `MappedDataSource` feeds, failing loudly above that cap).

### 4.3 Referential Integrity across Data Sources

To simulate accurate transactional behavior, synthetic `faker` sources MAY reference previously declared data sources to maintain referential integrity within the same VU iteration.

```yaml
data_sources:
  - name: fake_orders
    generator: faker
    fields:
      orderId: uuid
      customerEmail: from_source(customers.email)
      amount: decimal(10, 1000)
```
In the example above, `fake_orders.customerEmail` draws directly from the `email` field sampled for `customers` in that iteration (`${$fake_orders.customerEmail}`). Shorthand generators (`uuid`, `username`, `email`, `name`, `iso8601`, `int(min, max)`, `decimal(min, max)`) and `${$faker.*}` / `${$random.*}` expressions are supported.

---

## 5. Execution Graph and Control Flow

An eDSL test is modeled not merely as an array of steps, but as a directed graph. The `scenario` element encapsulates this graph. 

### 5.1 Linear Execution

The most basic scenario is an array of steps. Unless directed otherwise, the Manager MUST execute them sequentially.

```yaml
scenario:
  - name: step_one
    protocol: https
    # ...
  - name: step_two
    protocol: https
    # ...
```

### 5.2 Conditional Branching

Steps MAY use a `validate` block alongside `on_success` and `on_failure` directives to control the path of execution.

```yaml
- name: validate_order
  validate:
    - context.order.amount > 0
  on_success: charge_payment
  on_failure: reject_order
```

If `validate` evaluates to true, the step specified by `on_success` is queued. If false, `on_failure` is queued. 

### 5.3 Parallel Execution

The `parallel` block instructs the Manager to execute multiple distinct sub-graphs or steps concurrently.

```yaml
parallel:
  - name: track_analytics
    protocol: kafka
    # ...
  - name: notify_warehouse
    protocol: grpc
    # ...
```
The execution engine MUST wait for all branches of a `parallel` block to complete before advancing past the block, unless an explicit early termination condition is met.

### 5.4 Loops and Iterations

Loops allow repeated execution of steps, either numerically or over collections.

*   `count`: Execute exactly *N* times.
*   `over` and `from`: Iterate over a collection (e.g., an array from a `data_source` or `context`).
*   `continue_on_failure` (optional boolean, default `false`): When `false`, the first unrecovered failure inside an iteration stops the loop immediately. When `true`, failed iterations record their `StepResult` entries and the loop continues through all remaining iterations; once every iteration completes, if any iteration failed, the outer loop step finishes with `StepStatus::Failed("Loop '<name>' recorded X/Y failed iteration(s); last: ...")`, triggering the outer loop step's `on_failure` handler if configured or failing the run cleanly.
*   **Sibling `on_failure` / `on_success` inside `do:` Blocks:** Steps inside a `do:` array support sibling `on_failure` and `on_success` transitions referencing other named steps within that same `do:` block (validated at compile time for uniqueness, non-empty loops, and dangling targets). Like top-level scenario steps, explicit `on_success`/`on_failure` jumps redirect control flow to the named sibling step (otherwise a succeeding step advances sequentially to the next `do` step, so branches should converge via `on_success` onto a terminal step), recovering errors per iteration before `continue_on_failure` or loop abort logic evaluates.

```yaml
- name: add_to_cart
  loop:
    count: "${$random.int(1, 5)}"
    over: selected_product
    from: "${$context.products}"
  do:
    protocol: https
    endpoint: /api/cart/items
    body:
      productId: "${$selected_product.id}"
```

### 5.5 Synchronization, Wait States, and Fire-and-Forget

To enforce convergence points in complex graphs, eDSL uses the `wait_for` primitive.

*   `wait_for` (list of step names): Execution MUST block until the listed nodes have successfully completed.
*   `timeout`: Bound the wait duration.
*   `on_timeout` / `on_success`: Branching directives post-wait.

Conversely, steps can be designated as **fire-and-forget** by specifying `async: true`. In this case, the execution graph proceeds immediately to the next steps without blocking on the completion of the asynchronous step.

```yaml
- name: send_telemetry
  protocol: kafka
  async: true
  # ...
```

### 5.6 Retries and Backoff Strategies

To handle transient failures inherent to distributed systems, steps MAY define a `retry` block.

```yaml
retry:
  max_attempts: 3
  backoff: exponential # Can be 'linear', 'exponential', or 'constant'
  delay: 2s # Initial delay
  retry_on: [429, 502, 503, 504] # Optional HTTP status codes eligible for retry
```

*   `retry_on` (list of integers, OPTIONAL): Restricts status-code retries (HTTP, gRPC, LDAP, Kafka) to the specified codes while retryable `ConnectorError` failures (`transport`, `timeout`, `rate_limited`, and refreshable `auth`) remain eligible for retry. When omitted, any retryable failed attempt is retried up to `max_attempts`.
*   **Fail-Fast Non-Retryable Errors:** Deterministic failures (`config`, `tls`, non-refreshable `auth`, `business` script errors, `cancelled`, strict unresolved variables, unknown HTTP methods, missing `mock` under `mock_strategy: required`, and missing `protocol`) fail immediately on attempt 1 without retrying and do not trip the `system` failure circuit breaker.
*   **Cancellable Backoff:** Retry backoff delays honor run cancellation tokens, circuit-breaker trips, and `config.duration` deadlines promptly.
*   **Failure Classification Telemetry (`failure_class` & `error_kind`):** Failed `StepResult` and `FailureDetail` records include `failure_class` (`"system"` or `"business"`) and `error_kind` (`"transport"`, `"timeout"`, `"rate_limited"`, `"auth"`, `"tls"`, `"config"`, `"protocol"`, `"business"`, or `"cancelled"`), surfaced in the Admin UI Step Timeline and Recorded Failures table.

### 5.7 Non-Blocking Delay Steps (`delay`)

Steps MAY pause non-blockingly using Tokio async timers (`tokio::time::sleep`) without occupying OS threads.

*   **Fixed / Templated String:** `delay: 250ms` or `delay: "${wait_ms}"`.
*   **Structured Range / Jitter:** Specify either `duration` OR `min` and `max` (uniformly sampled), with optional additive `jitter` (`0.0` to `1.0`).

Set a fixed delay to `0ms` or `0s` to continue without waiting.
This also works for a fixed `delay.duration` and for variables that resolve to zero.
The step completes successfully with zero recorded latency. Jitter leaves a zero duration at zero.
Both `delay.min` and `delay.max` must be greater than zero.

```yaml
- name: skip_pause
  delay: 0ms
```

```yaml
- name: pause_before_check
  delay:
    min: 100ms
    max: 250ms
    jitter: 0.25
```

### 5.8 Conditional Polling (`poll` / `until`)

For asynchronous state-machine workflows (such as waiting for a Temporal workflow state transition before sending a signal), steps MAY define a bounded `poll` block. Polling executes non-blocking async sleeps between attempts and evaluates `poll.until` expressions after extraction.

> **CAUTION:** `poll` enforces a mandatory `interval >= 100ms` floor, a non-zero `within` ceiling, and a `max_attempts >= 1` hard cap so stalled workflows cannot exhaust database storage, target connections, or `RunLimiter` VU permits.

```yaml
- name: wait_for_payment_completed
  poll:
    interval: 150ms        # Required, >= 100ms floor
    within: 30s            # Required hard time ceiling
    max_attempts: 40       # Required hard attempt cap
    backoff: exponential   # Optional: 'constant' (default), 'linear', or 'exponential'
    max_interval: 2s       # Optional backoff cap (default: 30s)
    jitter: 0.2            # Optional additive jitter factor (0.0 ..= 1.0)
    until:
      - response.status == 200 && json.status == "PAYMENT_COMPLETED"
  protocol: http
  endpoint: "http://localhost:8081/api/orders/${$context.workflowId}/status"
  method: GET
  extract:
    paymentTxId: json.txId
```

*   **Transient Poll Continuation:** Non-2xx HTTP statuses and transient transport errors continue polling until `poll.until` is satisfied or `within` / `max_attempts` expires. Deterministic strict-variable or `poll.until` expression/regex errors fail fast immediately.
*   **Final-Result-Only Storage Persistence:** Only the final `StepResult` (either the winning satisfied attempt or the exhausted final attempt, with `retry_attempt` set to the total attempts executed and `latency_ms` equal to total elapsed poll duration) is persisted to SQLite/PostgreSQL storage (subject to `trace_mode` and the per-run trace cap). Both `poll` and `delay` honor cancellation and `config.duration` deadlines promptly.
*   **Poll Timeout Diagnostics (`poll_diagnostics`):** When a `poll` step times out or exhausts `max_attempts`, the failed `StepResult`, `RunSummary.failures`, `RunSummary.poll_diagnostics` (bounded at `50` entries, recorded across all `trace_mode` values), `GET /api/v1/tests/runs/{run_id}`, Admin UI Run Inspector / Step Timeline, and MCP `get_run_results` include a structured `PollTimeoutDiagnostic` object containing:
    *   `step_name`, `failed_assertion`, and optional `target_path`.
    *   `observed_state` (`"value"` | `"null"` | `"missing"` | `"no_response"`), distinguishing concrete values (e.g., `"Running"`) from explicit JSON `null`, absent keys (`missing`), and failed/timed-out requests with no response (`no_response`).
    *   `last_observed_value` (with sensitive path segments and plan secrets redacted to `"[REDACTED]"`), `last_error`, and `last_status_code`.
    *   `attempts`, `max_attempts`, `elapsed_ms`, `within_ms`, `within`, and `terminated_by` (`"max_attempts"` | `"within_timeout"` | `"max_attempts_and_within_timeout"` | `"run_deadline"` | `"cancelled"`).

## 6. State and Context Management

Testing complex systems often requires maintaining state across multiple steps (e.g., extracting an authentication token from a login response and injecting it into a subsequent request).

### 6.1 The `context` Object

The `context` is a dynamic dictionary available throughout the lifecycle of a scenario execution. Each Virtual User maintains its own isolated context.

Variables can be injected into the context via:
*   Initial data source mapping (`[PLANNED / NOT YET IMPLEMENTED]` for CSV/JSON/database auto-seeding).
*   Data extraction (`extract`) blocks in steps.
*   Embedded Rhai script steps (`protocol: script`) setting `context.<key> = ...`.
*   Explicit variable declarations using `let` or `set` (`[PLANNED / NOT YET IMPLEMENTED]`).

### 6.2 Data Extraction and Variable Assignment

Steps MAY include an `extract` block to parse and store values from a protocol response. Extraction runs even on `4xx`/`5xx` HTTP responses so error payloads can be inspected and asserted.

```yaml
- name: login
  protocol: https
  endpoint: /api/login
  extract:
    httpStatus: response.status
    rawBody: response.body
    authToken: json.token
    userId: response.body.user.id
    reqId: header['X-Request-Id']
```

Supported extraction paths:
*   `response.status` / `response.status_code`: Numeric HTTP status code as a string (e.g., `"200"`, `"404"`).
*   `response.body` / `json` / `body`: Full response body text (JSON, XML, HTML, or plaintext).
*   `json.<path>` / `response.body.<path>` / `result.<path>` / `message.<path>`: Dot-notation and bracket indexing (e.g., `json.items[0].id`).
*   `header.<name>` / `header['<name>']`: Case-insensitive response header lookup.

### 6.3 Type System and Expression Interpolation

In the current runtime, `VuContext` stores context entries as strings; Rhai arrays and maps assigned to `context.*` are serialized as JSON strings so `loop` (`over`/`from`) and nested `${$item.field}` interpolation work seamlessly. Inside Rhai scripts, extracted statuses and numbers are strings (for example, `context.httpStatus != "404"`).

To inject variables into URLs, `params`, headers, and bodies, eDSL supports `${$context.var}`, `${$var}`, `${var}`, and nested JSON paths like `${$selected_product.id}`. Use `$${literal}` to emit a literal `${literal}` token; enable `config.strict_variables: true` (or `--strict-vars`) to fail fast whenever any `${...}` placeholder cannot be resolved (§3.5).

The read-only built-ins `${$vu.id}`, `${$vu.iteration}`, `${$run.id}`, and `${$env}` expose run metadata.
VU IDs and iteration numbers start at zero. The run ID and selected environment remain constant throughout the run.
Standalone JSON placeholders for VU IDs and iterations produce numbers. These built-ins take precedence over context variables.
Unknown `$vu.*` and `$run.*` names remain unresolved and fail under `strict_variables: true`.

```yaml
headers:
  Authorization: "Bearer ${$context.authToken}"
```

`[PLANNED / NOT YET IMPLEMENTED]`: Inline arithmetic or method expressions inside `${$...}` (such as `${$context.amount * 1.2}` or `${$context.items.length}`); use `protocol: script` (Rhai) for calculations today.

---

## 7. Protocol Integrations

One of the defining features of eDSL is its multi-protocol abstraction. The `protocol` field on a step determines the specific driver used by the Worker to execute the step.

### 7.1 HTTP/HTTPS

The foundational protocol for REST and web interactions.

*   `endpoint`: The URL path or full URL.
*   `path`: Relative path joined onto `connection.base_url` when using a named HTTP connection profile (§3.8).
*   `connection`: Named HTTP connection profile (§3.8).
*   `auth_profile` / `tls_profile`: Named auth and TLS profile overrides (§3.8).
*   `method`: `GET`, `POST`, `PUT`, `DELETE`, `PATCH`, `HEAD`, `OPTIONS` (Default: `GET`). Unknown methods fail loudly with `error_kind: "config"` and `failure_class: "business"`.
*   `headers`: Dictionary of HTTP headers.
*   `params` (alias `query_params`): Dictionary of URL query parameters appended and URL-encoded onto `endpoint`.
*   `body`: The payload (JSON, XML, plaintext).
*   `expected_status`: Expected HTTP status code (e.g., `404`) or list of allowed codes (e.g., `[400, 404]`). Overrides the default `>= 400` error check and fails if the received status does not match.
*   `fail_on_http_error` (boolean): Step-level override of `config.fail_on_http_error` (`true` by default). Set `false` to allow `4xx`/`5xx` responses to pass to `extract` and downstream script steps.
*   `isolated_client` (boolean): Step-level override of `config.isolated_client` (`false` by default). Set `true` to force a dedicated per-VU `reqwest::Client` and TCP/TLS connection pool instead of the worker-shared HTTP client pool.
*   `auth` (`OAuth2`, `mTLS`): Supported via centralized `auth_profiles` and `tls_profiles` (§3.8) with single-flight token caching and 401 refresh, or via explicit `Authorization` headers (automatically redacted as `"[REDACTED]"` in traces).

### 7.2 Kafka (Publishing and Observing)

For event-driven architectures, eDSL supports producing messages (`protocol: kafka`).

**Publishing (Producer):**
```yaml
protocol: kafka
topic: orders.new
message:
  orderId: "${$context.orderId}"
```

`[PLANNED / NOT YET IMPLEMENTED]`: Avro and Protobuf payload serialization/deserialization with Schema Registry (`format: avro`, `schema: *.avsc`).

**Observing (`mode: observe`, Read-Only Partition Scanner):**
When `mode: observe` is set on `protocol: kafka` or `eventhub`, the step reads partition records directly without joining a consumer group or committing offsets, and fails if the expected match count is not met within `within` (max `15m`). Broker arm/scan outages and timeouts emit synthetic `5xx` status codes classified as `failure_class: "system"` (`error_kind: "transport"` or `"timeout"`), while window exhaustion (`408`) and excess matches (`409`) are classified as `failure_class: "business"`. When `within.since: <trigger_step>` is set, the engine records `Latest` partition offsets before the trigger step runs (failing the trigger step if the broker is unreachable at arm time), and starts the `within.duration` timer when the trigger step completes. In load tests (`virtual_users > 1` or `config.duration` set), `mode: observe` steps are skipped (`StepStatus::Skipped`) and not armed.

Validation and run submission return a `warnings` array for these skipped steps.
Each warning has code `observe_skipped_in_load_test`, a `step` name, and a `message`.
CLI runs print the warning to standard error. The Admin UI shows it in the run inspector.
Run observe assertions in a separate functional test with one virtual user and no `config.duration`.

*   `observe.partitions`: `"all"` (default) or list of partition IDs (`[0, 3]`).
*   `observe.format`: `json` (default), `text`, or `bytes`.
*   `observe.match`: List of full `validate` boolean expressions evaluated per record against `message.*`, `json.*`, `header.*`, and `kafka.*`. `expect:` (`{ path: value }`) is supported as shorthand for `path == value`.
*   `observe.min_count` / `observe.max_count`: Minimum (default `1`) and maximum (default `min_count`) matches; exceeding `max_count` fails with `response.status == 409`.
*   `observe.absent` (boolean, default `false`): Asserts no matching record arrives (`response.status == 204` on success).
*   `observe.fetch_max_wait` (default `"250ms"`), `observe.max_scan_records` (optional scan cap), `observe.max_record_bytes` (default `1MB`).
*   `extract` / `validate` fields: `message.*`, `json.*`, `response.body`, `header.<name>`, `kafka.key`, `kafka.partition`, `kafka.offset`, `kafka.timestamp`, `kafka.topic`, `kafka.latency_ms`, `kafka.broker_latency_ms`, `kafka.match_count`, `kafka.scanned_count`, `kafka.decode_errors`, `kafka.match_errors`, and `response.status` (`200` matched, `204` absent, `408` timeout, `409` duplicate/over `max_count`, `503` broker error).

```yaml
protocol: kafka
topic: orders.events
mode: observe
within:
  duration: 5s
  since: place_order
observe:
  partitions: all
  format: json
  match:
    - message.eventType == "ORDER_CREATED"
    - message.data.orderId == "${$context.orderId}"
  min_count: 1
  max_count: 1
```

### 7.3 gRPC (Dynamic Unary & Server-Streaming Protobuf Client)

Generic gRPC unary and server-streaming calls over HTTP/2 (`http://` plaintext or `https://` TLS/mTLS) with automatic JSON-to-Protobuf encoding, Protobuf-to-JSON response decoding, and process-wide `DescriptorPool` caching across steps, loops, and Virtual Users.

*   `protocol`: Use `grpc` (auto-detects unary vs server-streaming from the protobuf `MethodDescriptor`) or `grpc.server_streaming` (requires a server-streaming RPC and fails loudly if pointed at a unary RPC).
*   `endpoint`: Target gRPC server URL (e.g., `http://localhost:7233` or `https://api.example.com:443`). Inherits `config.grpc.endpoint` when omitted.
*   `service`: Fully qualified gRPC service and method (`package.Service/Method`, e.g., `temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory`).
*   `message`: Protobuf request payload as a YAML/JSON object (supports `${$context.*}` interpolation).
    Use `message` for both `grpc` and `grpc.server_streaming` requests.
    A step-level `body`, including `body: null`, produces a compilation error with the hint `Did you mean 'message'?`.
    This check also applies to steps inside parallel branches and loop bodies.
    A mock response may still use `mock.response.body`.
    Omit `message` to send an empty Protobuf request.
*   `metadata` (optional): gRPC metadata headers merged with `config.grpc.metadata` (sensitive keys like `authorization` or `token` are redacted in traces).
*   `proto` (optional): Single `.proto` file path or list of `.proto` file paths compiled once at runtime in pure Rust (no external `protoc` required) and cached by path/include key. Inherits `config.grpc.proto` when omitted.
*   `proto_includes` (optional): List of import root directories for `.proto` dependencies. Inherits `config.grpc.proto_includes` when omitted.
*   `descriptor_set` (optional): Path to a pre-compiled `FileDescriptorSet` `.bin`/`.pb` file (cached across calls). Inherits `config.grpc.descriptor_set` when omitted.
*   `tls` (optional): TLS/mTLS configuration object (`ca_cert`, `client_cert`, `client_key`, `domain_name`). Setting only one of `client_cert` / `client_key` or an unreadable PEM path fails loudly before connecting. Inherits `config.grpc.tls` when omitted.
*   **Server Reflection:** When neither `proto` nor `descriptor_set` is set (on step or `config.grpc`), `atlasuri` queries gRPC Server Reflection (`grpc.reflection.v1` with `v1alpha` fallback) once per `(endpoint, service)` and caches the resulting `DescriptorPool`.
*   **Server-Streaming Payload:** Server-streaming calls collect every message from the stream until EOF (and capture trailing metadata headers) into JSON `{ "messages": [ ... ], "count": N }`, so rules can inspect `json.count` or `json.messages[0].*`.
*   **gRPC Status Codes & Rich Error Details:** `response.status` equals the numeric gRPC status code (`0` = `OK`, `3` = `INVALID_ARGUMENT`, `5` = `NOT_FOUND`, etc.). Non-zero status codes fail the step unless `expected_status`, `fail_on_http_error: false`, or a `response.status` rule in `validate` accepts them. When the server sends `grpc-status-details-bin` (`google.rpc.Status`), `atlasuri` decodes each `Any` detail using `DescriptorPool` into `json.details` (`@type` + decoded fields, or `@type` + `raw_hex` when a message type is unknown). Decoded response messages and `json.details` honor `config.grpc.preserve_proto_field_names` (`false` -> `camelCase`, `true` -> `.proto` `snake_case`).

```yaml
config:
  grpc:
    endpoint: http://localhost:7233
    proto: protos/temporal_workflow_service.proto
    metadata:
      client-name: atlasuri-runner

scenario:
  - name: get_temporal_history
    protocol: grpc
    service: temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory
    message:
      namespace: "default"
      execution:
        workflowId: "${$context.workflowId}"
    extract:
      events: json.history.events
    validate:
      - response.status == 0

  - name: subscribe_order_events
    protocol: grpc.server_streaming
    endpoint: http://localhost:50051
    service: orders.OrderService/StreamOrderEvents
    message:
      orderId: "${$context.orderId}"
    validate:
      - response.status == 0
      - json.count >= 1
```

`[PLANNED / NOT YET IMPLEMENTED]`: Client-streaming and bidirectional gRPC streaming RPCs (attempting them fails explicitly with `"Client-streaming and bidirectional gRPC RPCs are not yet supported"`).

### 7.4 Databases (SQL/NoSQL)

Allows for direct verification or manipulation of database state.

```yaml
protocol: postgres
connection: postgres://orders-db
postgres:
  operation: execute # query (default) | execute | transaction | ping | noop
  query: "INSERT INTO orders (id, status) VALUES ($1, $2) RETURNING id, status"
  params: ["${$context.orderId}", "PENDING"]
```

*   **Uniform Response Shape:** `{ "row_count": <n>, "rows_affected": <n>, "committed": <bool?>, "rows": [ { "<col>": <value> } ] }`. Native PostgreSQL types (`BOOL`, `INT2`/`INT4`/`INT8`, `FLOAT4`/`FLOAT8`, `JSON`/`JSONB`, `UUID`, `TIMESTAMPTZ`/`TIMESTAMP`/`DATE`, `TEXT[]`/`INT4[]`/`INT8[]`) decode to matching JSON values while preserving leading-zero strings.
*   **Transactions:** Set `postgres.operation: transaction` with `postgres.statements: [{ query, params? }, ...]` (or `postgres.transaction: true` on a single query) to run atomically inside `BEGIN ... COMMIT` with automatic rollback on any failure.
*   **Guardrails & Defaults:** Configure `config.postgres` (`endpoint`, `max_rows`, `max_bytes`) or step-level `postgres.max_rows` / `postgres.max_bytes` (default `10 MiB`, `1..=1 GiB`), plus `postgres://noop` (`operation: noop`) for offline runs.
For databases, the result set is made available under `response.body.rows` (`json.rows`) and `response.body.rows_affected` (`json.rows_affected`) for extraction or validation.

```yaml
protocol: cassandra # or alias: cql
connection: cassandra_cluster
cassandra:
  operation: execute # query (default) | execute | batch | ping | noop
  query: "INSERT INTO orders_ks.orders (id, code, status) VALUES (?, ?, ?) IF NOT EXISTS"
  params: ["${$context.orderId}", "00123", "PENDING"]
  consistency: local_quorum # any | one | two | three | quorum | all | local_quorum | each_quorum | local_one
  serial_consistency: local_serial # serial | local_serial
```

*   **Cassandra Uniform Response Shape:** `{ "row_count": <n>, "rows_affected": <n>, "applied": <bool?>, "rows": [ { "<col>": <value> } ] }`. Typed CQL columns (`text`/`ascii`, `boolean`, `tinyint`/`smallint`/`int`/`bigint`/`counter`, `float`/`double`, `uuid`/`timeuuid`, `inet`, `blob`, `date`/`timestamp`/`time`/`duration`, `decimal`/`varint`, `list`/`set`/`map`/`tuple`/`udt`) decode to JSON while preserving leading-zero strings. Lightweight transactions (`IF NOT EXISTS` / `IF`) expose `[applied]` as `response.body.applied`.
*   **Cassandra Batches:** Set `cassandra.operation: batch` with `cassandra.batch_type` (`logged` [default], `unlogged`, or `counter`) and `cassandra.statements: [{ query, params? }, ...]`.
*   **Cassandra Guardrails & Defaults:** Configure `config.cassandra` (`endpoint`, `consistency`, `serial_consistency`, `max_rows`, `max_bytes`) or step-level `cassandra.max_rows` / `cassandra.max_bytes` (default `10 MiB`, `1..=1 GiB`), plus `cassandra://noop` (`operation: noop`) for offline runs.

### 7.5 Generic and Custom Protocols

The platform MUST provide an extensible plugin interface to support enterprise-specific protocols such as JMS, SOAP, IBM MQ, or proprietary binary formats (see Section 9.3).

### 7.6 Step-Level Mocking

In agentic automation workflows, an AI agent MAY author tests for systems that do not yet exist — services that are unimplemented, undeployed, or under active parallel development. eDSL addresses this with first-class **step-level mocking**: each step MAY define a `mock` block that provides a synthetic response when the target service is unavailable or when the test is running in mock mode (§3.4).

Mocks are defined **per-step**, not globally. Each test scenario dictates exactly how each interaction should behave, providing explicit control over the simulated responses. This design enables AI agents to generate complete, self-contained test files that can be validated and dry-run without any live infrastructure.

#### 7.6.1 Mock Definition

A step's `mock` block defines the synthetic response the engine returns instead of (or as a fallback for) calling the real service. The mock is co-located with the step that defines the target protocol, endpoint, and request.

```yaml
- name: create_order
  protocol: https
  endpoint: /api/orders
  method: POST
  body:
    customerId: "${$faker.uuid()}"
    amount: 99.99
  mock:
    response:
      status: 201
      headers:
        Content-Type: application/json
      body:
        orderId: "${$faker.uuid()}"
        status: "created"
        amount: "${$request.body.amount}"
  extract:
    orderId: response.body.orderId
  validate:
    - "response.status == 201"
```

When a `mock` is present and the mock strategy is `auto` or `required` (§3.4), the engine skips the real protocol call and returns the mock response. The step's `extract`, `validate`, and `track_metric` blocks operate on the mock response exactly as they would on a real response.

Key `mock` fields:

*   `response` (object): A single response definition (see §7.6.2).
*   `responses` (list of objects): An ordered sequence of responses for stateful simulation (see §7.6.3).
*   `on_exhausted` (enum): Behavior when `responses` list is exhausted: `repeat_last` (default), `cycle`, `error`.
*   `behavior` (object): Advanced failure injection controls (see §7.6.4).
*   `request_schema` (object, OPTIONAL): JSON Schema or inline schema defining the expected request contract (see §7.6.7).
*   `response_schema` (object, OPTIONAL): JSON Schema or inline schema defining the expected response contract (see §7.6.7).

#### 7.6.2 Dynamic Response Generation

Mock responses support the full eDSL expression engine. In addition to `$faker`, `$context`, and `$random`, mock responses have access to:

*   **`$request.*`** — The incoming request being mocked. Allows echo-back patterns (e.g., `${$request.body.amount}`).
*   **`$mock.call_count`** — The number of times this step's mock has been invoked within the current VU. Enables count-dependent behavior.

```yaml
- name: process_payment
  protocol: https
  endpoint: /api/payments
  method: POST
  body:
    amount: 150.00
    currency: "USD"
  mock:
    response:
      status: 200
      body:
        transactionId: "${$faker.uuid()}"
        amount: "${$request.body.amount}"
        currency: "${$request.body.currency}"
        status: "approved"
        processedAt: "${$faker.iso8601()}"
      latency: "${$random.int(50, 200)}ms"
```

The `latency` field introduces simulated processing time before the mock response is returned, allowing realistic timing in the test flow.

#### 7.6.3 Stateful Mock Sequences

For simulating realistic multi-call interactions (e.g., polling for status changes, paginated APIs), a step's mock MAY define an ordered `responses` list. Each invocation of the step consumes the next response in the sequence.

```yaml
- name: check_job_status
  protocol: https
  endpoint: /api/jobs/123/status
  method: GET
  mock:
    responses:
      - status: 200
        body: { status: "processing", progress: 25 }
      - status: 200
        body: { status: "processing", progress: 75 }
      - status: 200
        body: { status: "completed", result: "success" }
    on_exhausted: repeat_last
```

The `on_exhausted` field determines behavior after all responses are consumed:

*   `repeat_last` (default): The final response repeats indefinitely.
*   `cycle`: The sequence restarts from the first response.
*   `error`: The step fails with a mock exhaustion error.

#### 7.6.4 Failure Injection

Mock `behavior` blocks simulate infrastructure failures for resilience testing. These controls are probabilistic and apply per-invocation:

```yaml
- name: call_inventory_service
  protocol: https
  endpoint: /api/inventory/check
  method: POST
  mock:
    response:
      status: 200
      body:
        available: true
        quantity: "${$random.int(1, 100)}"
    behavior:
      error_rate: 0.3
      error_response:
        status: 503
        body: { error: "Service Unavailable" }
      latency:
        distribution: normal
        mean: 200ms
        stddev: 50ms
      timeout_rate: 0.05
```

*   `error_rate` (float, 0.0–1.0): Fraction of calls that return the `error_response` instead of the normal response.
*   `error_response` (object): The response returned on injected errors.
*   `latency` (object or string): Either a fixed duration string or a distribution object with `distribution` (normal, uniform), `mean`, `stddev`, `min`, `max`.
*   `timeout_rate` (float, 0.0–1.0): Fraction of calls that simulate a complete timeout (no response).

#### 7.6.5 Protocol-Specific Mocks

**HTTP/HTTPS Mocks** return `status`, `headers`, and `body`:

```yaml
mock:
  response:
    status: 200
    headers:
      Content-Type: application/json
      X-Request-ID: "${$faker.uuid()}"
    body:
      data: []
```

**Kafka Mocks** return synthetic messages for `observe` mode steps:

```yaml
- name: observe_order_event
  protocol: kafka
  topic: orders.cdc
  mode: observe
  expect:
    message.operation: INSERT
  within: 5s
  mock:
    response:
      message:
        operation: INSERT
        after:
          id: "${$context.orderId}"
          status: "created"
      delay: 500ms
```

The `delay` field simulates the time between the triggering event and the CDC observation.

**Database Mocks** return synthetic result sets:

```yaml
- name: query_order_status
  protocol: database
  connection: postgres://orders-db
  query: "SELECT status FROM orders WHERE id = '${$context.orderId}'"
  mock:
    response:
      rows:
        - status: "completed"
          amount: "${$random.decimal(10, 1000)}"
          customer_id: "${$context.customerId}"
```

> **Future Extension:** gRPC streaming mocks (simulating multiple messages over time) are planned for a future release. The current specification covers unary gRPC mocks only.

#### 7.6.6 Request and Response Contracts

In agentic development workflows, the AI agent typically knows the expected interface contracts (input/output definitions) before the service is implemented. eDSL supports embedding these contracts alongside mock definitions to ensure that:

1.  **Mock responses conform** to the expected output contract — catching stale mocks.
2.  **Requests conform** to the expected input contract — validating test correctness.
3.  **Real service responses** (when mocks are disabled) still match the contract — detecting API drift.

Contracts are defined using `request_schema` and `response_schema` fields within the `mock` block. These accept inline JSON Schema-compatible definitions:

```yaml
- name: create_order
  protocol: https
  endpoint: /api/orders
  method: POST
  body:
    customerId: "c-123"
    amount: 99.99
  mock:
    request_schema:
      type: object
      properties:
        customerId:
          type: string
        amount:
          type: number
          minimum: 0
      required: [customerId, amount]
    response_schema:
      type: object
      properties:
        orderId:
          type: string
          format: uuid
        status:
          type: string
          enum: [created, pending, failed]
        amount:
          type: number
      required: [orderId, status]
    response:
      status: 201
      body:
        orderId: "${$faker.uuid()}"
        status: "created"
        amount: "${$request.body.amount}"
```

The engine MUST validate mock responses against `response_schema` at parse time (static validation) and MAY validate real responses at runtime when `mock_strategy` is `disabled`.


### 7.7 LDAP / LDAPS (`protocol: ldap` / `ldaps`)

Generic async LDAP/LDAPS client powered by `simple-ldap` and `deadpool` service-account connection pooling. A TLS profile may supply `ca_cert_path` or `ca_cert_pem` for LDAPS and StartTLS. Certificate and hostname verification remain enabled. LDAP supports mutual TLS with a client certificate and key. Supports schema-agnostic JSON search results, isolated bind authentication, StartTLS, self-signed TLS bypass for local proxies, and local `ldap://noop` execution.

*   `protocol`: `ldap` or `ldaps` (normalized to `ldap`; scheme in `endpoint` selects `ldap://` vs `ldaps://`).
*   `endpoint` / `connection`: LDAP URL (e.g., `ldap://localhost:389`, `ldaps://proxy.local:636`, or `ldap://noop`). Inherits `config.ldap.endpoint` / `LDAP_URL`.
*   `ldap.operation` (optional, default `search`; also falls back to `step.method`): `search`, `authenticate`, `bind`, `add`, `create`, `modify`, `update`, `delete`, `ping`, or `noop`.
*   **Search options:** `ldap.base_dn` (fallback `config.ldap.base_dn` / `LDAP_BASE_DN`), `ldap.scope` (`base`, `onelevel`, `subtree`), `ldap.filter` (RFC 4515 filter string, e.g., `"(uid=${$context.uid})"`), `ldap.attributes` (list of attribute names), `ldap.page_size` (server-side paging), `ldap.max_entries` (`alias: max_rows`), `ldap.max_bytes` (default `10 MiB`, range `1..=1 GiB`).
    *   Returns `{ "entries": [ { "dn": "...", "<attr>": "..." | ["..."] } ], "count": N, "rows": [...], "row_count": N, "result_code": 0 }`. Single-valued attributes deserialize as strings; multi-valued attributes deserialize as arrays.
*   **Write options (`add` / `create`, `modify` / `update`, `delete`):**
    *   `add` / `create`: requires `ldap.dn` (fallback `ldap.user_dn`) and attributes via `ldap.entry` (map), `ldap.attributes` (map), or `step.body` (map). Values may be scalars or lists of strings.
    *   `modify` / `update`: requires `ldap.dn` (fallback `ldap.user_dn`) and `ldap.modifications` (`[{ op: "add" | "replace" | "delete" | "increment", attribute, value?, values? }]`), or `ldap.entry` / `ldap.attributes` map / `step.body` map (applied as `replace`).
    *   `delete`: requires `ldap.dn` (fallback `ldap.user_dn`) for leaf entry deletion.
    *   Returns `{ "ok": true, "operation": "...", "dn": "...", "result_code": 0, "rows_affected": 1, "row_count": 0, "rows": [], "entries": [], "count": 0 }`.
    *   `source: ldap` / `ldaps` `data_sources`: streams LDAP search entries into temp NDJSON (`MappedDataSource`) with `base_dn`, `scope`, `filter` (or `query`), `attributes`, `page_size`, `max_rows`, `max_bytes`, `auth_profile`, `tls_profile`, and `iterations: until_eof`.
*   **Authenticate / Bind options:** `ldap.user_dn` (direct DN bind) OR `ldap.filter` (+ optional `ldap.dn_attribute`) to look up the DN via the service-account pool first, plus `ldap.password`.
    *   User credential verification always opens an isolated bind connection and unbinds cleanly rather than mutating the pooled service-account connection state.
    *   Returns `{ "authenticated": true | false, "user_dn": "...", "result_code": N }`.
*   **TLS & Pool overrides:** `ldap.bind_dn`, `ldap.bind_password`, `ldap.no_tls_verify`, `ldap.starttls`, `config.ldap.max_entries`, and `config.ldap.max_bytes` override `config.ldap.*`.
*   **LDAP Result Codes & Redaction:** `response.status` equals the numeric LDAP result code (`0` = `Success`, `19` = `ConstraintViolation`, `32` = `NoSuchObject`, `49` = `InvalidCredentials`, `50` = `InsufficientAccessRights`, `65` = `ObjectClassViolation`, `66` = `NotAllowedOnNonLeaf`, `68` = `EntryAlreadyExists`, etc.). Non-zero codes fail unless `expected_status`, `fail_on_http_error: false`, or a `response.status` `validate` rule accepts them. Result codes `1`, `51`, `52`, and `80..=90` (plus transport/timeout errors) classify as `system` for circuit breaking; all other non-zero LDAP codes classify as `business`. `password`, `bind_password`, `userPassword`, and `unicodePwd` are redacted as `"[REDACTED]"` in stored plans, `StepRequestTrace`, and logs.

```yaml
config:
  ldap:
    endpoint: ldap://localhost:389
    bind_dn: "cn=readonly,dc=example,dc=com"
    bind_password: "${LDAP_BIND_PASSWORD}"
    base_dn: "dc=example,dc=com"
    pool_size: 8
    timeout: "10s"

scenario:
  - name: search_user
    protocol: ldap
    ldap:
      operation: search
      scope: subtree
      filter: "(uid=jdoe)"
      attributes: ["uid", "cn", "mail", "memberOf"]
    extract:
      userDn: json.entries[0].dn
    validate:
      - response.status == 0
      - json.count == 1

  - name: verify_login
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "${$context.userDn}"
      password: "${USER_PASSWORD}"
    validate:
      - response.status == 0
      - json.authenticated == true

  - name: invalid_password_check
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "${$context.userDn}"
      password: "wrong-password"
    expected_status: 49
    validate:
      - response.status == 49
      - json.authenticated == false
```

### 7.8 Apache Arrow Flight & FlightSQL (`protocol: arrow_flight` / `flight_sql`)

The engine includes a pure-Rust Arrow Flight and FlightSQL driver (`arrow-flight` 55.2 over `tonic` + `rustls`, with no C/C++ FFI) for OLAP step reads, writes, batch ingestion, and streaming `data_sources`.

#### Configuration (`config.arrow_flight` / alias `flight_sql`)

*   `endpoint`: Default gRPC URI (for example, `http://127.0.0.1:31337` or `https://olap.example.internal:31337`; `flight://noop` for local no-op mode).
*   `metadata`: Default gRPC metadata headers merged into requests (sensitive values are redacted).
*   `tls`: Optional inline TLS / mTLS certificate configuration (`GrpcTlsConfig`). Named `tls_profile` values on a connection profile are also supported.
*   `max_rows`: Default maximum rows materialized per read step.
*   `max_bytes`: Default maximum bytes materialized per read step. Overrides the runtime default (`10 MiB` / `10_485_760` bytes; minimum `1024`, maximum `1 GiB`). Operators can read and update runtime defaults via `GET`/`PUT /api/v1/admin/settings/flight`, the Admin UI Dashboard, and MCP `get_flight_limits` / `update_flight_limits`.
*   `batch_size`: Default `RecordBatch` row chunk size for `ingest` and `do_put` writes (default `1024`).

#### Step Block (`flight:`)

Steps set `protocol: arrow_flight` (or alias `flight_sql`) and MAY supply a `flight:` block:

*   `operation`: One of `query` (default when `query` is set), `update`, `ingest`, `do_get`, `do_put`, `sql_info`, or `noop`.
*   `table`, `catalog`, `schema`, `mode`: Target table metadata and creation mode (`create`, `append`, `replace`, or `create_append`) for FlightSQL `ingest` (`CommandStatementIngest`).
*   `path`: Descriptor path segments for raw Flight `do_get` / `do_put`.
*   `ticket`: Explicit opaque Flight ticket (base64 or UTF-8 string) for raw `do_get`.
*   `source`: Optional `data_sources` name providing rows for batch `ingest` or `do_put`.
*   `max_rows`, `max_bytes`, `batch_size`: Per-step overrides for read limits and write chunking.

#### Uniform Response Shape & `noop` Mode

Step executions emit the uniform JSON shape:

```json
{
  "row_count": 2,
  "rows": [ { "id": 1, "code": "00123", "amount": "12345.6789" } ],
  "rows_affected": 2,
  "rows_read": 2,
  "rows_written": 0,
  "bytes_transferred": 184
}
```

When `operation: noop` or `endpoint: flight://noop` is set, the executor skips network I/O and returns `status: 0` with `json.noop == true` and `json.row_count == 0`.

#### Lossless Arrow-to-JSON Mapping

To prevent silent data loss across OLAP types, Arrow columns convert to JSON as follows:

*   `Null`, `Boolean`, `Int8..Int64`, `UInt8..UInt64`: Native JSON null/boolean/integers.
*   `Float16`, `Float32`, `Float64`: Finite numbers as JSON floats; `NaN`, `Infinity`, and `-Infinity` as strings.
*   `Decimal128`, `Decimal256`: Exact decimal strings (no floating-point rounding).
*   `Date32`, `Date64`, `Time32`, `Time64`, `Timestamp` (all units and timezones): Full-precision ISO-8601 strings.
*   `Duration`, `Interval`: Structured string representations.
*   `Utf8`, `LargeUtf8`, `Utf8View`: Strings preserving Unicode and leading zeros (for example, `"00123"`).
*   `Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary`: Standard Base64 strings.
*   `List`, `LargeList`, `FixedSizeList`, `Struct`, `Map`, `Dictionary`, `Union` (`Dense` and `Sparse`): Recursive JSON arrays/objects.

#### Streaming Data Sources (`source: arrow_flight` / `flight_sql`)

`data_sources` accepts `source: arrow_flight` (or alias `flight_sql`) with `connection`/`endpoint`, `query`, optional `auth_profile`, `tls_profile`, `max_rows`, and `max_bytes`. Each `RecordBatch` streams directly to a temporary NDJSON file wrapped in `MappedDataSource` so multi-VU load tests (`sequential`, `shuffle`, `random`, `config.iterations: until_eof`) run with bounded memory and automatically unlink the temporary file on drop.

#### Connection Profiles, Pooling, Auth, Circuit Breaking & Redaction

*   `ConnectionProfile` supports `protocol: arrow_flight` (alias `flight_sql`) with `endpoint` and optional `pool.channels`, `auth_profile`, and `tls_profile`.
*   `PoolManager` reuses pooled gRPC HTTP/2 channels and maintains a bounded single-flight bearer token cache (`1024` max entries) populated by Basic `Handshake` responses (preferring the server `authorization: Bearer` response header over payload bytes).
*   On `UNAUTHENTICATED`, the client invalidates its cached token and performs one retry after refreshing Basic handshake or dynamic OAuth2 credentials.
*   Circuit-breaker classification treats `UNAVAILABLE` (14), `DEADLINE_EXCEEDED` (4), `RESOURCE_EXHAUSTED` (8), `INTERNAL` (13), and `UNKNOWN` (2) as `system` failures for both reads and writes; SQL and schema errors map to `business`.
*   All sensitive metadata, credentials, and SQL secret literals are redacted by the centralized redaction gate.
*   `atlasuri validate --probe` executes `GetSqlInfo` (falling back to `GetFlightInfo`) against distinct non-`noop` Flight targets and `data_sources`.

### 7.9 Azure Cosmos DB NoSQL (`protocol: cosmos` / `cosmos_nosql` / `cosmosdb.nosql`)

Atlasuri includes a pure-Rust Azure Cosmos DB NoSQL connector powered by `azure_data_cosmos` (`key_auth`, `unstable_patch`, `control_plane`) with pooled `CosmosClient` reuse, Entra ID / master-key / connection-string auth, local emulator TLS support, and streaming `source: cosmos` data sources.

#### Configuration (`config.cosmos` / alias `cosmos_nosql`)

*   `endpoint`: Account HTTPS root URL (or `cosmos://noop` for local offline no-op mode).
*   `connection_string`: Optional `AccountEndpoint=...;AccountKey=...[;Database=...;Container=...]` (prefer `env:` / `enc:` secret references; keys are automatically redacted in traces and logs).
*   `database` / `container`: Default database and container names.
*   `region` / `preferred_regions`: Routing proximity region or ordered preferred regions (defaults to `East US`).
*   `max_rows` / `max_bytes`: Query materialization limits (`max_bytes` defaults to `10485760` / `10 MiB`, capped at `1 GiB`). Exceeding either limit fails loudly.
*   `content_response_on_write`: Whether write operations request the resulting document body (default `true`).
*   `allow_emulator_tls`: Relaxes certificate validation only for known local loopback emulator hosts (`ServerCertificateValidation::RequiredUnlessEmulator`).

#### Step Operations (`cosmos:` block)

*   `read_item` (`read`): Requires `id` and `partition_key`; honors `if_none_match` (returning HTTP `304` with `not_modified: true` without failing) and `session_token`.
*   `query_items` (`query`): Parameterized Cosmos SQL query (`query` + `parameters` map, auto-prefixing `@`); uses `FeedScope::partition` when `partition_key` is set and `cross_partition != true`, otherwise `FeedScope::full_container`. Supports `max_item_count`, `continuation_token`, `max_rows`, and `max_bytes`.
*   `create_item` / `upsert_item` / `replace_item`: Accept `item` (alias `document`) or `body`, explicit `partition_key`, `if_match`, `session_token`, and `content_response_on_write`.
*   `patch_item` (`patch`): Supports `add`, `set`, `replace`, `remove`, `increment`, and `move` instructions, optional `filter_predicate`, and `patch_strategy` (`auto`, `server_side`, `client_side`).
*   `delete_item` (`delete`): Requires `id` and `partition_key`; honors `if_match` and `session_token`.
*   `transactional_batch` (`batch`): Atomic single-partition batch supporting `create`, `upsert`, `replace`, `read`, and `delete` sub-operations. Any failing sub-op reports the first non-`424` culprit status and rolls back atomically.
*   `noop`: Local zero-network mode returning HTTP `200` with `{ "row_count": 0, "rows": [], "noop": true, "request_charge": 0.0 }`.

#### Uniform Response Contract

All Cosmos DB NoSQL operations emit:

```json
{
  "row_count": 1,
  "rows_affected": 1,
  "rows": [ { "id": "00123", "pk": "tenant-a" } ],
  "item": { "id": "00123", "pk": "tenant-a" },
  "request_charge": 2.83,
  "activity_id": "...",
  "etag": "...",
  "session_token": "...",
  "continuation_token": null
}
```

Metadata keys (`operation`, `request_charge`, `activity_id`, `etag`, `session_token`, `substatus`, `continuation_token`) are also recorded in `ProtocolResponse.meta`.

#### Streaming Data Sources (`source: cosmos` / `cosmos_nosql`)

`data_sources` accepts `source: cosmos` (alias `cosmos_nosql`) with `connection`, `query`, optional `database`, `container`, `partition_key`, `parameters`, `auth_profile`, `tls_profile`, `max_rows`, and `max_bytes`. Results stream directly to a temporary NDJSON file wrapped in `MappedDataSource` and support `iterations: until_eof`.

#### Auth Profiles (`azure_entra`), Pooling, `429` Throttling & Circuit Breaking

*   `AuthProfile` supports `type: azure_entra` with `credential`: `managed_identity`, `workload_identity`, `client_secret`, `client_certificate`, `azure_cli`, or `developer_tools` (plus optional `tenant_id`, `client_id`, `client_secret`, `certificate_path`, `certificate_password`, `token_file_path`, and `scope`).
*   `ConnectionProfile` supports `protocol: cosmos` (aliases `cosmos_nosql`, `cosmosdb.nosql`) with `endpoint` or `connection_string`, `database`, `container`, `region`, `preferred_regions`, `auth_profile`, and `tls_profile`.
*   `PoolManager` caches `CosmosClient` instances keyed by `(endpoint, database, auth_fingerprint, tls_fingerprint, routing_fingerprint)` and tears them down cleanly on run shutdown.
*   SDK-internal `429` retries are disabled (`max_retry_count = 0`). Without step `retry:`, a `429 TooManyRequests` fails immediately as `error_kind: "rate_limited"` (`FailureClass::System`). With step `retry:`, Atlasuri honors the server `x-ms-retry-after-ms` delay.
*   Circuit-breaker classification treats `429`, `408`, `5xx`, and transport errors (`0`) as `system` failures; `404`, `409`, and `412` (ETag mismatch / failed filter predicate) classify as `business` failures.
*   Custom CA / mTLS PEM files are rejected loudly on the `azure_data_cosmos` 1.1.2 SDK data plane (use system trust roots or `allow_emulator_tls` for local loopback emulators). The `cosmosdb.nosql` signed HTTPS `GET /dbs` probe continues to support custom CA certificates.

### 7.10 Apache Solr (`protocol: solr` / `solrcloud` / `apache_solr`)

Atlasuri includes a pure-Rust Apache Solr / SolrCloud connector built over `PoolManager`'s shared `reqwest::Client` pool. It supports single-node and multi-node HTTP routing with cooldown-aware failover (SolrCloud routes internally via ZooKeeper), Basic/Bearer/OAuth2 auth with single-retry `401` refresh, TLS/mTLS, `/select` queries with facets and `cursorMark`, `/update` JSON/XML writes, atomic field updates, delete by ID/query, configurable commit modes, bounded response streaming, `noop` mode, live `--probe`, and streaming `source: solr` data sources.

#### Configuration (`config.solr` / alias `solrcloud`)

*   `base_url` / `endpoint`: Single Solr base URL (auto-appends `/solr` when no path is given; accepts `solr://noop` for local offline mode).
*   `endpoints`: Ordered list of multi-node Solr base URLs for round-robin routing and failover.
*   `collection`: Default Solr core or collection name.
*   `timeout`: Default per-request HTTP timeout (for example, `"10s"`).
*   `commit_mode`: Default write commit policy: `soft` (`softCommit=true`, default), `hard` (`commit=true`), `commit_within` (`commitWithin=1000`), or `none` (rely on `solrconfig.xml` autoCommit).
*   `commit` / `soft_commit` (`softCommit`) / `commit_within_ms` (`commitWithin`): Explicit flags that override `commit_mode`.
*   `unhealthy_cooldown_ms`: Cooldown in milliseconds before retrying an unhealthy node (default `10000`).
*   `max_bytes`: Maximum response body size before failing loudly (default `10485760` / `10 MiB`, range `1024..=1 GiB`).
*   `max_rows`: Optional maximum document count allowed from `/select` (range `1..=10000000`).

#### Step Operations (`solr:` block)

*   `select` (`query`, `search`, default): Issues `GET /{collection}/select?wt=json` supporting `q`, `fq`, `fl`, `sort`, `rows`, `start`, `cursor_mark` (`cursorMark`), `def_type` (`defType`), `qf`, classic facets (`facet`, `facet_fields`, `facet_queries`, `facet_limit`, `facet_mincount`), `json_facet`, and `extra_params`.
*   `update` (`add`, `upsert`, `index`): Issues `POST /{collection}/update?wt=json` with JSON `doc` / `docs` (or `body`), or raw XML via `xml` (or `format: xml` with string `body`).
*   `atomic_update` (`atomic`, `patch`): Builds Solr atomic update JSON documents for `id` (customizable `id_field`, default `"id"`) supporting `set`, `add`, `add_distinct` (`add-distinct`), `inc`, `remove`, and optional `version` (`_version_`).
*   `delete` (`delete_by_id`, `delete_by_query`): Deletes one document (`id`), multiple documents (`ids`), or matching documents (`delete_query`).
*   `commit`: Issues an explicit hard commit (`{"commit": {...}}`) supporting `expunge_deletes` and `wait_searcher`.
*   `ping` (`health`): Issues `GET /{collection}/admin/ping?wt=json` (or `GET /admin/info/system?wt=json` when no collection is configured).
*   `noop`: Local zero-network mode returning HTTP `200` with `{ "status": 0, "num_found": 0, "row_count": 0, "rows": [], "noop": true }`.

#### Uniform Solr Response Contract

Reads and writes emit the uniform Atlasuri row contract:

```json
{
  "status": 0,
  "qtime_ms": 3,
  "num_found": 42,
  "start": 0,
  "row_count": 10,
  "rows": [ { "id": "solr-001", "sku": "00123" } ],
  "next_cursor_mark": "AoIIP4AAAB...",
  "facet_fields": { "category": { "kitchen": 2, "electronics": 1 } },
  "facet_counts": { ... },
  "facets": { "count": 3, "avg_price": 144.48 },
  "collection": "products",
  "endpoint": "http://127.0.0.1:8983/solr"
}
```

Writes omit `num_found` and include `rows_affected` (when known) and `commit_mode` (`"soft"`, `"hard"`, `"commit_within:<ms>ms"`, or `"none"`).

#### Streaming Data Sources (`source: solr` / `solrcloud`)

`data_sources` accepts `source: solr` (alias `solrcloud`) with `connection`, optional `collection`, `query` (default `"*:*"`), `fq`, `fl`, `sort` (default `"id asc"` for `cursorMark`), `page_size` (default `500`), `auth_profile`, `tls_profile`, `max_rows`, and `max_bytes`. Atlasuri pages through Solr using `cursorMark` and streams each document as NDJSON into a temporary file wrapped in `MappedDataSource` (supporting `iterations: until_eof`).

#### Multi-Node Routing, Commit Modes & Circuit Breaking

*   `ConnectionProfile` supports `protocol: solr` (aliases `solrcloud`, `apache_solr`) with `base_url`, `endpoint`, or multi-node `endpoints`, optional default `collection`, `headers`, `timeout`, `pool`, `auth_profile`, and `tls_profile`. Embedded URL passwords are masked and redacted automatically.
*   `PoolManager` shares a lock-free `SolrNodeRing` per endpoint list. Reads fail over to the next healthy node on any transport error or HTTP `5xx`; writes fail over only on connect refusal (`is_connect()`) or HTTP `503`. Unhealthy nodes enter a cooldown (`10s` default); if every node is in cooldown, all nodes are attempted in round-robin order so recovery is never blocked.
*   Circuit-breaker classification treats HTTP `5xx` and transport errors (`0`) as `system` failures and `4xx` query/schema errors as `business` failures (identically for reads and writes).
*   `atlasuri validate --probe` checks `GET /{collection}/admin/ping?wt=json` (or `GET /admin/info/system?wt=json` without a collection) and skips `noop` steps.

## 8. Validation and Assertions

Assertions verify that the system under test behaves correctly. eDSL allows assertions at the individual step level (micro) and at the global scenario level (macro).

### 8.1 Protocol-Level Validation

Every step MAY contain a `validate` list containing boolean expressions evaluated left-to-right with standard precedence (`||` lowest, then `&&`, unary `!`, and parentheses `(...)`).

*   **Supported Atomic Operators:** `==`, `!=`, `>=`, `<=`, `>`, `<`, `contains`, `!contains`, `in [...]`, `!in [...]`, `exists`, `!exists`, `=~`, `!~`, and bare boolean paths (`json.approved`, `!json.blocked`).

CAUTION: Quote any `validate` string that begins with `!` in YAML (for example, `"- '!(json.status == \"failed\")'"` or `"- '!json.blocked'"`), because YAML treats an unquoted leading `!` as a custom YAML tag.
*   **Regex Matching (`=~` / `!~`):** Accepts quoted regex strings (`"^ORD-[0-9]+$"`) or `/pattern/flags` literals (`/^ord-\d+$/i`, supporting `i`, `m`, `s`, `u`, `x` flags and `\/` escapes) using the linear-time `regex` engine.
*   **Explicit `null` vs Key Presence:** Unquoted `null` matches both explicit JSON `null` and omitted JSON keys for `== null`, `!= null`, and `in [null, ...]` (quoted `"null"` matches only the literal string `"null"`). Use `exists` / `!exists` when asserting explicit key presence regardless of value (`{"k": null}` satisfies `exists`, `{}` does not).
*   **Compile-Time & Fail-Loud Validation:** Syntax errors and static regex patterns are validated during compilation (`Compiler::compile` / `atlasuri validate`), and dynamic expression/regex errors fail the step loudly without inverting under `!`.

```yaml
validate:
  - response.status == 200 || response.status == 201
  - (response.status == 404 || response.status == 410) && json.transactionId == null
  - response.time < 500ms && !(json.status == "failed")
  - header['X-Idempotency-Key'] exists && json.traceId =~ /^tr-[a-f0-9]{8}$/i
  - json.errorCode !in ["FATAL", "CORRUPT"] && json.message !contains "exception"
```

Use `response.ok` in `validate`, `poll.until`, and `track_metric`.
For HTTP, PostgreSQL, Cassandra, Kafka, and Event Hubs, codes from 200 through 299 indicate success.
For gRPC and LDAP, code 0 indicates success.
Use `response.status` or `response.status_code` to check the raw protocol code.

A successful operation can finish without a response payload.
For example, HTTP 204 and an acknowledged Kafka publish can both satisfy `response.ok`.
Set `expect_response: true` on a protocol step to require a response payload.
An empty payload then makes `response.ok` false and fails the step.
A successful operation with an empty JSON object has a response payload.
Connector errors such as connection failures and timeouts use the normal retry and failure rules.

```yaml
- name: fetch_order
  protocol: http
  endpoint: https://orders.example.com/orders/42
  expect_response: true
  validate:
    - response.ok
    - json.id == 42
  track_metric:
    name: order_reply_ok
    value: response.ok
```

A `validate` rule that references `response.ok`, `response.status`, or `response.status_code` overrides the default status check.
This applies to references outside string and regex literals.
An explicit `expected_status` remains a separate check.
Every validation rule must pass.

### 8.2 Business Rule Validation

Beyond technical validations, eDSL validates JSON response fields directly via `json.<path>` or `response.body.<path>` (and Rhai script steps for complex assertions).

```yaml
validate:
  - json.status == "approved"
  - json.amount == "${$context.expectedAmount}"
```

`[PLANNED / NOT YET IMPLEMENTED]`: Inline `json.parse(response.body)` calls inside `validate` (use `json.<path>` instead).

Top-level `validation.business_rules` are evaluated via a sandboxed Rhai expression engine upon run completion against built-in telemetry and custom `track_metric` aggregates:

```yaml
validation:
  business_rules:
    - name: order_completion_rate
      operator: ">=" # Optional: >= (default), <=, >, <, ==, !=
      threshold: 0.95
      actual: "${$metrics.completed_orders / metrics.total_orders}"
    - name: latency_sla
      actual: "metrics.avg_latency_ms <= 500.0" # Boolean form when threshold is omitted
```

*   **Built-in `metrics.*` fields:** `total_steps`, `passed_steps`, `failed_steps`, `unrecovered_failures`, `error_rate`, `success_rate`, `min_latency_ms`, `avg_latency_ms`, `p50_latency_ms`, `p95_latency_ms`, `p99_latency_ms`, `max_latency_ms`, `elapsed_ms`, `throughput_steps_per_sec` (all exposed as floats so division never truncates).
*   **Custom `metrics.<name>` fields:** Boolean `track_metric` rules default bare `metrics.<name>` to `avg` (`0.0..1.0` approval rate); numeric `track_metric` rules default bare `metrics.<name>` to `sum`. Every tracked metric also exposes `<name>_count`, `<name>_sum`, `<name>_avg`, `<name>_rate`, `<name>_min`, and `<name>_max`.
*   **Duration Load Test SLA Gate:** When a `config.duration` test defines `validation.business_rules`, passing all `business_rules` (along with no hard VU timeouts/panics) determines `RunState::Completed` vs `RunState::Failed`. When `business_rules` are omitted, any unrecovered step failure marks the run `Failed`.

### 8.3 Temporal Assertions

For asynchronous operations (like CDC observations), `within` modifiers enforce timing constraints. The timer for a `within` assertion needs a defined start point. By default, the timer starts when the step begins execution. For complex scenarios, it is highly recommended to explicitly link the timer to a parent event using the `since` parameter.

```yaml
expect:
  message.operation: INSERT
within: 5s # Starts when this step executes

# OR explicitly linked to a previous step:
within:
  duration: 5s
  since: place_order # Timer starts precisely when 'place_order' completes
```
For `mode: observe` steps, `within.since` also causes the engine to snapshot Kafka partition offsets before the referenced trigger step executes, and `within.duration` must be `> 0` and `<= 15m`. If the expectation is not met before the `within` timer expires, the assertion fails with a timeout error.

---

## 9. Extensibility and Scripting

Declarative DSLs inevitably hit boundaries where complex transformations or proprietary logic are required. eDSL escapes these boundaries via a tiered scripting and extensibility model.

### 9.1 Inline Scripts (Embedded Rhai; Python/Wasm Planned)

For complex decision-making, data seeding, or custom assertions, eDSL executes sandboxed **Rhai** scripts via `protocol: script` (or a `script:` field without `protocol`).

```yaml
- name: seed_accounts
  protocol: script
  script: |
    context.accounts = ["100000000001", "100000000002"];

- name: validate_error_code
  protocol: script
  script: |
    if context.httpStatus != "404" {
      throw "Expected 404, got " + context.httpStatus;
    }
    if context.errorCode != "ACCT_NOT_FOUND" {
      throw "Unexpected errorCode: " + context.errorCode;
    }
```

The Rhai runtime executes within strict sandbox limits (`max_operations: 100_000`, `max_call_levels: 32`, `max_string_size: 1_048_576`, `max_array_size: 10_000`, `max_map_size: 10_000`) and exposes two synchronized context maps plus built-in type helpers:

*   `context`: Backward-compatible map of stringified values (`context.responseStatus == "404"`). Writing numbers, booleans, arrays, or maps into `context` preserves their lossless JSON types underneath.
*   `typed`: Native-typed map backed by lossless `serde_json::Value` storage from `extract`, `data_sources`, `loop` items, and `script` assignments (`typed.responseStatus == 404`, `typed.item.amount == 1000.01`, `typed.accounts.len() == 3`), while preserving leading-zero strings (e.g., `"00123"`).
*   **Type Helpers:** `as_int(v)`, `as_float(v)`, `as_bool(v)`, `as_str(v)`, and `as_json(v)` convert values explicitly across strings and native Rhai types; `parse_int(n)` and `parse_float(f)` also accept numeric arguments idempotently.
*   **Data Source Helpers:** `data_source_rows("<name>")` returns the full `rhai::Array` of `rhai::Map` rows from a declared tabular `data_sources` entry (`csv`, `json`, or `database`), and `data_source_len("<name>")` returns the integer row count (failing cleanly with a runtime error if the source is missing or is a dynamic `faker` generator).
*   **Lossless JSON / gRPC Body Interpolation:** Standalone placeholders (`amount: "${$item.amount}"`, `active: "${$item.active}"`) emit the stored JSON type without string quoting, whereas embedded templates (`"Order ${$item.id}: ${$item.note}"`) stringify and properly escape JSON strings.

Rhai scripts can read the read-only maps `vu` and `run`, and the read-only string `env`.
Use `vu.id`, `vu.iteration`, `run.id`, and `env` to access the run metadata.

`[PLANNED / NOT YET IMPLEMENTED]`: Step `runtime` does not select an external script runtime.
Atlasuri warns whenever a step specifies `runtime`.

### 9.2 Custom Functions and Transformers `[PLANNED / NOT YET IMPLEMENTED]`

Reusable logic can be defined globally and mapped to eDSL identifiers.

```yaml
functions:
  - name: calculate_tax
    language: rust
    source: ./functions/tax.rs

scenario:
  - name: process_order
    transform:
      - input: "${$context.order.amount}"
        function: calculate_tax
        params:
          region: "${$context.customer.region}"
        output_to: tax_amount
```

### 9.3 The Plugin Architecture

To add entirely new protocols or metrics exporters, developers CAN author compiled plugins conforming to the `AtlasuriPlugin` Rust trait.

```rust
pub trait AtlasuriPlugin {
    fn name(&self) -> &str;
    fn supported_protocols(&self) -> Vec<Protocol>;
    fn execute_request(&self, request: Request) -> Result<Response>;
}
```

Plugins are loaded dynamically at startup and registered within the execution engine.

## 10. Observability and Metrics

A core tenet of eDSL is production-grade observability baked in from day one. Tests are not pass/fail binaries; they are continuous telemetry generators.

### 10.1 Built-in Metrics

The execution engine MUST automatically track standard technical telemetry without explicit configuration:
*   `latency`: p50, p90, p95, p99 per step and scenario (persisted in `RunSummary` and streamed live to Prometheus via `atlasuri_step_duration_seconds`).
*   `throughput`: requests/messages per second (`RunSummary.throughput_steps_per_sec` and `rate(atlasuri_steps_total[...])`).
*   `error_rate`: percentage of failed steps (`RunSummary` and `status="failed"` on `atlasuri_steps_total`).
*   `failure_groups`: deduplicated error signatures (`RunSummary.failure_groups`) accumulated across all `trace_mode` settings, non-step VU timeouts/panics, circuit breaker trips, business rules, and distributed worker shards. Each `FailureGroup` records `(signature, step_name, count, affected_vu_count, sample_vu_ids [up to 10], first_seen, last_seen, sample_message)`, normalizing volatile per-VU (`VU <id>`), iteration (`iter <n>`), Tokio task IDs, UUIDs (`<uuid>`), 16+ char hex tokens (`<hex>`), and ephemeral IPv4/IPv6 ports (`:<port>`), while preserving status codes, step/rule names, and secret redaction. Distinct groups per run are bounded at `MAX_FAILURE_GROUPS = 200`, folding overflow into `"Other errors (<N> distinct)"`. Top-level `RunState::Failed` carries a single-line capped headline (up to `600` chars) with VU/step pass/fail counts plus up to `3` prioritized failure groups and `+<M> more error group(s)`.
*   `protocol_specific`: e.g., Kafka consumer lag, DB connection pool usage.

When running `atlasuri server`, `GET /metrics` exposes live Prometheus `0.0.4` text exposition metrics with bounded label cardinality (`run_id` is never emitted as a label; loops use the static YAML `step` name rather than per-iteration task IDs):
*   **Run & VU Concurrency Gauges:** `atlasuri_active_runs`, `atlasuri_active_vus`, `atlasuri_max_concurrent_runs`, `atlasuri_max_active_vus` (dynamically editable at runtime via `GET`/`PUT /api/v1/admin/settings/concurrency`, `1..=10000` runs and `1..=100000` VUs, persisted in `server_settings` with CLI/env startup precedence).
*   **Test Lifecycle Counters:** `atlasuri_runs_total{state,namespace,env}` (where `namespace` is derived from `test` by replacing `.` with `/`).
*   **Live Per-Step Counters & Histograms:** Recorded immediately as each VU finishes a step (`atlasuri_steps_total{protocol,status,namespace,step,env}` and `atlasuri_step_duration_seconds_{bucket,sum,count}{protocol,namespace,step,env}`), enabling real-time moving quantile graphs in Grafana during load tests.
*   **Admin HTTP, Storage & Process Telemetry:** `atlasuri_http_requests_total{route,status}`, `atlasuri_sled_runs_stored` (stored runs gauge retained for dashboard compatibility), `atlasuri_retention_pruned_runs_total`, `atlasuri_process_cpu_percent`, `atlasuri_process_memory_used_bytes` (process RSS), and `atlasuri_process_memory_total_bytes` (host RAM).
*   **Distributed Cluster & Queue Telemetry:** `atlasuri_managers_online`, `atlasuri_workers_online`, `atlasuri_cluster_vu_capacity`, `atlasuri_cluster_active_vus`, `atlasuri_queued_runs`, `atlasuri_queued_vus`, and `atlasuri_lost_shards_total`.
*   **Managed Test Cases, Suites & Scheduler Telemetry:** `atlasuri_test_cases_total{status}`, `atlasuri_suites_total`, `atlasuri_schedules_enabled`, `atlasuri_scheduled_runs_total{target_type,outcome}`, and `atlasuri_suite_runs_total{suite,state}`.
*   **Data Feed Leasing & Worker Cache Telemetry:** `atlasuri_data_feed_rows_leased_total{namespace,source}`, `atlasuri_data_feed_cache_requests_total{result}` (`hit_shared`, `hit_local`, `miss`), `atlasuri_data_feed_lease_duration_seconds{backend}` (`sqlite`, `postgres` histogram), and `atlasuri_data_feed_stream_bytes_total{direction}` (`tx`, `rx`).
*   **Circuit Breaker Telemetry:** `atlasuri_circuit_breaker_trips_total{namespace,env}` (monotonically incremented whenever `SystemFailureCircuitBreaker` halts a run due to consecutive or moving-window system failures).
*   **Live In-Run Progress Gauges:** `atlasuri_run_progress_ratio{namespace,env}` (`0.0`..`1.0` active run progress ratio) and `atlasuri_data_feed_rows_remaining{namespace,source}` (remaining scheduled dataset rows across active runs, bounded without `run_id`).

### 10.2 Custom Business Metrics (`track_metric`)

eDSL allows tracking arbitrary business values using the `track_metric` block inside steps.

```yaml
track_metric:
  name: payment_approval_rate
  value: json.parse(response.body).status == "approved"
  dimensions:
    payment_method: request.body.method
    customer_tier: context.customer.tier
```

*   When the connector returns a result, `value: response.ok` records `1.0` for success or `0.0` for failure.
*   `value` supports boolean comparison expressions (e.g., `json.parse(response.body).status == "approved"` or `response.status == 200`, recorded as `1.0`/`0.0` boolean samples), numeric response/request/context paths (`json.amount`, `response.latency_ms`, `context.order_total`, literals), or `${...}` templates.
*   `dimensions` resolves `response.ok`, `request.body.<path>`, `request.headers.<name>`, `json.<path>`, `context.<var>` / `$context.<var>`, `${...}` templates, and literals per step, redacting sensitive dimension keys before persistence. `RunSummary.custom_metrics` aggregates overall counts/sums/averages/min/max plus per-dimension slices (`by_dimension`).

### 10.3 Metric Exporting

`atlasuri server` provides pull-based Prometheus scraping on `GET /metrics` today (see §10.1). Forwarding collected metrics to external push endpoints via the `outputs` top-level array is **[PLANNED / NOT YET IMPLEMENTED]**:

```yaml
# [PLANNED / NOT YET IMPLEMENTED]
outputs:
  - format: prometheus
    endpoint: http://prometheus:9090
  - format: datadog
    api_key: ${DATADOG_API_KEY}
```

### 10.4 Live In-Run Telemetry, Run Progress, and In-Process Profiling

*   **Live Telemetry Interval (`ATLASURI_LIVE_STATS_INTERVAL`):** Operators configure server-wide default intervals via `--live-stats-interval` or `ATLASURI_LIVE_STATS_INTERVAL` (`1m` default, `5m`, or `10m`); invalid values fail loudly at `atlasuri server` startup.
*   **Live Summary & SSE Push Endpoints:**
    *   `GET /api/v1/tests/runs/{run_id}/summary?live=true&interval=1m|5m|10m` returns a live `RunSummary` snapshot containing `is_live`, `snapshot_at`, `live_interval`, `elapsed_ms`, `throughput_steps_per_sec`, `rolling_throughput_steps_per_sec`, HDRHistogram percentiles (`min`/`avg`/`p50`/`p95`/`p99`/`max`), `error_rate`, `custom_metrics`, live `resources`, `vu_stats` (including `"Stopped"` VUs on `on_exhausted: stop_vu`), and `progress`.
    *   `GET /api/v1/tests/runs/{run_id}/stream?interval=1m|5m|10m` opens a `text/event-stream` SSE feed emitting an initial `snapshot` event, periodic interval snapshots (merging distributed worker `shard_live:*` deltas and `data_feed_leases`), `25s` keepalives, and a terminal `done` event. Invalid `interval` query parameters return `400 Bad Request`.
*   **`RunProgress` & ETA Model:** Active `RunSummary.progress` and `GET /api/v1/tests/runs/{run_id}` (`progress`) report `phase` (`ramp_up` | `steady_state` | `draining`), `overall_percent`, `eta_ms` (computed from rolling throughput, taking the earlier of duration end and finite data-feed exhaustion across `sample_size * max_uses`), `limiting_factor`, `duration`, per-feed `data_feeds` (`rows_used`, `rows_total`, `rows_remaining`, `percent_complete`, `exhausted`), and `vus` (`total`, `pending`, `active`, `completed`, `failed`, `stopped`, `cancelled`).
*   **In-Process Profiling:** Both Manager (`GET /debug/pprof/profile`, `GET /debug/pprof/heap`, protected by `ServerAuthConfig`) and Worker (`atlasuri worker --debug-port <PORT> --debug-host 127.0.0.1` serving `/health`, `/metrics`, and `ATLASURI_WORKER_TOKEN`-protected `/debug/pprof/*` without DB or master-key access) support bounded on-demand CPU (`seconds=1..=300`, `frequency=1..=1000`, `format=proto|flamegraph`, single-flight `409 Conflict`), memory stats (`?format=stats`), optional `profiling-heap` jemalloc dumps, and optional `tokio-console` instrumentation (`--features tokio-console` + `--cfg tokio_unstable`).

### 10.5 Standardized Run, Test Case & Suite Comparison and AI Provider Settings

*   **Comparison Endpoints:**
    *   `POST /api/v1/tests/compare` compares two targets of the same `kind` (`run` | `test_case` | `suite`) given `left_id`, `right_id`, optional `left_version`/`right_version` (or `@version` suffixes on `test_case` IDs), optional `left_run_id`/`right_run_id` overrides, configurable `thresholds`, and `include_ai_summary` (`true` default), returning `RunComparisonReport` (metric deltas, latency percentiles, custom metric & business rule diffs, host resource deltas, redacted `config_diffs`, per-member `suite_members`, deterministic bottleneck `inferences`, and `ai_summary`).
    *   `GET /api/v1/tests/compare?kind=run|test_case|suite&a=...&b=...&format=json|markdown` provides quick JSON or Markdown export comparisons (`left_version`, `right_version`, `left_run_id`, `right_run_id`, and `include_ai_summary` supported as query parameters).
*   **Target Resolution Rules:** Missing run/test-case/suite targets or `test_case` versions with zero executed runs return `404 Not Found`; invalid `kind` or `left_run_id`/`right_run_id` belonging to a different test case return `400 Bad Request`; live/active runs compare against their latest snapshot and attach an explicit warning on `RunComparisonReport.warnings`.
*   **AI Provider Configuration Endpoints:**
    *   `GET /api/v1/admin/settings/ai-provider` returns the active settings (`mode`: `disabled` | `local` | `external`, `endpoint_url`, `model`, `timeout_ms`, `has_api_key`, `api_key_masked`, `source`) with API keys masked as `"[REDACTED]"`.
    *   `PUT /api/v1/admin/settings/ai-provider` persists settings in `server_settings` (`key = "ai_provider"`, encrypting `api_key` at rest with `Aes256GcmCipher` as `enc:v1:...` and falling back to `ATLASURI_AI_*` environment variables when unset), supporting `clear_api_key: true`.
    *   `POST /api/v1/admin/settings/ai-provider/test` validates candidate or saved provider connectivity against the OpenAI-compatible `/v1/chat/completions` or Ollama endpoint.
*   **Redaction & Graceful Fallback:** LLM requests include only redacted aggregate comparison deltas and deterministic rule diagnostics—never raw request/response payloads or credentials. When no AI provider is configured, or when the provider is offline, returns an error, or exceeds `timeout_ms`, comparison succeeds (`200 OK`) with deterministic inferences and `ai_summary.status = "fallback"`.

---

## 11. Modularity and Composition

To prevent duplication and encourage reusable testing components across teams, eDSL features module imports and inheritance.

### 11.1 Imports and Subflows

A module is a standalone YAML file defining a `module` block instead of a full scenario. Modules define explicit `inputs` and `outputs`.

```yaml
# modules/auth_flow.yaml
module: authenticate_user
inputs: [username, password]
outputs: [authToken, userId]
scenario:
  # ... login steps that extract authToken
```

Main test files import and invoke these modules using `use_module`.

```yaml
imports:
  - modules/auth_flow.yaml

scenario:
  - name: authenticate
    use_module: authenticate_user
    with:
      username: "${$faker.username()}"
      password: "test_password_123"
    outputs_to: auth_context
```

### 11.2 Inheritance (`extends`, `base`)

`[PLANNED / NOT YET IMPLEMENTED]`

The `base` and `extends` fields do not apply inheritance. Atlasuri warns when they are present.

```yaml
base: api_test_base.yaml
test: specific_order_test
extends: base

config:
  timeout: 30s # Overrides the base configuration timeout
```

## 12. AI Agent Integration

eDSL is explicitly designed to be written, analyzed, and debugged by autonomous AI software engineers.

### 12.1 Machine-Readable Outputs and Formats

While human operators typically view console output or HTML reports, the `outputs` directive supports AI-friendly JSON schema exports.

```yaml
outputs:
  - format: ai_insights
    file: results/insights_${$timestamp}.json
```

This output file MUST contain a structured breakdown of the execution:
1.  **Summary statistics** (Passed, failed, skipped steps).
2.  **Context snapshots** (Variable states before and after failures).

### 12.2 Structure of Failure Analysis and Insights

The platform's Insight Engine provides detailed failure explanations and proposed code locations.

A JSON response from the test execution looks like:
```json
{
  "failures": [
    {
      "step": "observe_cdc",
      "reason": "timeout_exceeded",
      "expected": "CDC event within 5s",
      "suggested_fixes": [
        "Check CDC connector configuration",
        "Verify database CDC is enabled",
        "Increase timeout threshold"
      ]
    }
  ]
}
```
This structured format allows agents to immediately digest the feedback loop, modify either the system under test or the eDSL file, and re-execute.

### 12.3 MCP Server Tools

The embedded MCP server (`atlasuri mcp` and Manager `--mcp-port`) exposes discovery, validation, execution, profile, test case, and data feed tools:
*   **DSL & Execution:** `get_dsl_specification`, `get_test_templates`, `validate_dsl`, `run_test`, `get_run_results` (returns live `RunSummary` + `progress` when run state is `Running`, plus `poll_diagnostics` when any `poll` step times out), `list_runs` (includes `progress` for active runs), `cancel_run`, `compare_results`, `get_cluster_status`, `get_concurrency_limits`, `update_concurrency_limits`, `get_flight_limits`, `update_flight_limits`.
*   **Capacity Rejection Diagnostics (`429 Too Many Requests` + `Retry-After`):** When `RunLimiter` rejects a run submission (`POST /api/v1/tests/run`, replay, or test-case/suite launch) or MCP `run_test` / `run_test_case` call for capacity (`max_concurrent_runs` or `max_active_vus`), zero run records are persisted, the HTTP API returns `429 Too Many Requests` with a `Retry-After` header (in whole seconds, `>= 1`, derived from the earliest active permit's estimated deadline or `ATLASURI_CAPACITY_RETRY_AFTER_SECS` default `5`), and both REST and MCP return a structured JSON error payload (`code: "concurrency_limit_exceeded"`, `limit_name`, `current_usage`, `configured_limit`, `requested`, `retry_after_secs`, plus `active_runs`, `max_concurrent_runs`, `active_vus`, `max_active_vus`).
*   **Data Source Management, Discovery & Sizing:** `list_data_sources(namespace?, tag?)`, `inspect_data_source(id_or_name, sample_rows?)` (default `5`, hard-capped at `20` using zero-copy `MappedDataSource` slicing and schema inference), `suggest_data_feed_config(id_or_name, target_vus, expected_rps?)` (computes `sample_size`, `max_uses`, `lease_batch_size`, `on_exhausted`, and a compilable `dataset://` YAML snippet), `upload_data_source(name, path?, content?, format?, namespace?, tags?, sha256?)` (streams host files restricted to `ATLASURI_MCP_UPLOAD_ROOTS` or inline `content` up to `10 MiB` via `FeedStore` with `ATLASURI_MAX_FEED_BYTES` enforcement, `0444` immutability, SHA-256 verification, and `409 Conflict` duplicate-name guard), `update_data_source(id_or_name, name?, namespace?, tags?, path?, content?, format?, sha256?)` (updates metadata or replaces dataset content with active-run `409 Conflict` guard), and `delete_data_source(id_or_name)` (deletes dataset and unreferenced blobs, rejecting with `409 Conflict` while referenced by an active run).
*   **Profiles & Variables:** `list_profiles`, `create_profile`, `update_profile`, `delete_profile`, `list_variables`, `set_variable`, `bulk_set_variables`, `delete_variable`, `validate_tls_profile`.
*   **Test Cases, Suites & Schedules:** `create_test_case`, `update_test_case`, `get_test_case`, `list_test_cases`, `delete_test_case`, `run_test_case`, `create_suite`, `list_suites`, `run_suite`, `create_schedule`, `list_schedules`, `update_schedule`, `toggle_schedule`, `delete_schedule`.

---

## 13. Security Considerations

Due to the powerful nature of eDSL (capable of arbitrary code execution via scripts and manipulating production-level connections), stringent security measures MUST be adhered to.

### 13.1 Secrets Management

eDSL files MUST NOT contain hardcoded credentials. The engine evaluates environment variables within context strings using `${ENV_VAR}` syntax, and named profiles (§3.8) support `env://VAR_NAME` / `${VAR_NAME}` secret references via a pluggable `SecretResolver`. When stored in SQLite/PostgreSQL, sensitive profile fields (`token`, `password`, `client_secret`, `key`, `client_key_pem`) are encrypted at rest with AES-256-GCM (`enc:v1:...` envelopes using `ATLASURI_MASTER_KEY` or a `0600` `<data_dir>/master.key`, zeroized on drop), masked as `"[REDACTED]"` on REST/MCP/UI reads, and never written in plaintext into persisted run plans, stored replay YAML (placeholders preserved), logs, failure groups, validation rules, or step traces.

*   **`SecretString` & `EnforceSecret` (`src/profiles/secret_value.rs`):** Runtime secrets (including cached OAuth2 access tokens) use `SecretString` (redacting `Debug`, `Display`, and `Serialize`, and zeroizing bytes on drop). `AuthProfile` and `TlsProfile` implement `EnforceSecret` to reject plaintext credentials when reference-only policy enforcement is invoked.
*   **Canonical Sensitive Key List & Pattern Redaction:** One shared `SENSITIVE_KEY_FRAGMENTS` list (`password`, `passwd`, `pwd`, `secret`, `token`, `authorization`, `api_key`, `api-key`, `apikey`, `cookie`, `private_key`, `private-key`, `client_key`, `client-key`, `credential`, `connection_string`, `connection-string`, `jwt`, `bearer`) drives JSON/map masking, URL userinfo and query-parameter redaction, `Bearer`/`Basic` token scrubbing, `application/x-www-form-urlencoded` key/value scrubbing, XML sensitive tag masking, and SQL `PASSWORD '...'` / `IDENTIFIED BY '...'` redaction.
*   **Centralized Redaction Gate:** `sanitize_trace_and_status` always executes (even when `secret_values` is empty), scrubbing `StepStatus::Failed`, `StepResult.validations` (preserving DSL rule syntax while masking secret literals/URLs/Bearer tokens), `poll_diagnostics`, `request`, and `response`. `FailureGroupAggregator::record`, `tracing::warn!` error logs, and VU panic headlines are also scrubbed through `redact_text_secrets`. `VuContext`, `OAuthTokenCache`, and `ConnectionProfile` implement redacting `Debug` formatters.

```yaml
headers:
  Authorization: "Bearer ${API_ACCESS_TOKEN}"
```

### 13.2 Injection and Execution Risks

When evaluating inline scripts (Section 9.1), the execution environment MUST heavily sandbox the scripts:
1.  Disallow arbitrary filesystem access.
2.  Limit memory and execution time.
3.  WebAssembly (Wasm) is the RECOMMENDED sandboxing environment for custom logic.

---

## 14. Examples

This section provides 50 complete, runnable eDSL examples progressing from trivial single-step tests to complex, multi-feature integration scenarios. Each example corresponds to a validated parser test case and can be used directly as a template or reference implementation.

---

### Category 1: Basic Scenarios (Examples 1–5)

*Single step, minimal configuration. The simplest possible eDSL documents.*

#### Example 1 — Minimal Test Plan

The absolute minimum: a test identifier and a single scenario step.

```yaml
test: minimal
scenario:
  - name: noop
    protocol: https
    endpoint: /health
```

#### Example 2 — `name` Alias for `test`

The `name` key is accepted as an alias for `test` for backward compatibility.

```yaml
name: aliased_test
scenario:
  - name: step1
    protocol: https
    endpoint: /
```

#### Example 3 — Single GET Request

An explicit HTTP GET with a named method.

```yaml
test: simple_get
scenario:
  - name: fetch_users
    protocol: https
    endpoint: /api/v1/users
    method: GET
```

#### Example 4 — Single POST with Body

A step with a JSON payload submitted via POST.

```yaml
test: post_test
scenario:
  - name: create_user
    protocol: https
    endpoint: /api/users
    method: POST
    body:
      username: "testuser"
      email: "test@example.com"
```

#### Example 5 — Step with Description

Steps MAY carry a human-readable `description` for documentation purposes (§1.2).

```yaml
test: described_steps
scenario:
  - name: health_check
    description: "Verifies the API is alive and responding"
    protocol: https
    endpoint: /health
    method: GET
```

---

### Category 2: Multi-Step Linear Flows (Examples 6–10)

*Sequential step execution, headers, complex bodies, and template interpolation.*

#### Example 6 — Two Sequential Steps

Steps listed in an array are executed in order (§5.1).

```yaml
test: two_steps
scenario:
  - name: step_one
    protocol: https
    endpoint: /first
  - name: step_two
    protocol: https
    endpoint: /second
```

#### Example 7 — Steps with HTTP Headers

Arbitrary headers are passed as a dictionary (§7.1).

```yaml
test: headers_test
scenario:
  - name: authenticated_call
    protocol: https
    endpoint: /api/protected
    method: GET
    headers:
      Authorization: "Bearer token123"
      Accept: "application/json"
      X-Request-ID: "req-001"
```

#### Example 8 — Five-Step Pipeline

A realistic multi-step flow exercising login, profile, settings, ordering, and logout.

```yaml
test: pipeline
scenario:
  - name: login
    protocol: https
    endpoint: /api/login
    method: POST
  - name: get_profile
    protocol: https
    endpoint: /api/profile
    method: GET
  - name: update_settings
    protocol: https
    endpoint: /api/settings
    method: PUT
  - name: submit_order
    protocol: https
    endpoint: /api/orders
    method: POST
  - name: logout
    protocol: https
    endpoint: /api/logout
    method: POST
```

#### Example 9 — Step with Complex Nested Body

Deeply nested JSON payloads (objects, arrays, nested objects) are fully supported.

```yaml
test: complex_body
scenario:
  - name: create_order
    protocol: https
    endpoint: /api/orders
    method: POST
    body:
      customer:
        id: "c-123"
        name: "John Doe"
      items:
        - productId: "p-001"
          quantity: 2
          price: 29.99
        - productId: "p-002"
          quantity: 1
          price: 49.99
      shipping:
        method: "express"
        address:
          street: "123 Main St"
          city: "Springfield"
```

#### Example 10 — Interpolation Templates and Extraction

Demonstrates `$faker`, `$context` interpolation (§6.3), and variable extraction (§6.2).

```yaml
test: interpolation
scenario:
  - name: login
    protocol: https
    endpoint: /api/login
    method: POST
    body:
      username: "${$faker.username()}"
      password: "test_password_123"
    extract:
      authToken: response.body.token
  - name: get_orders
    protocol: https
    endpoint: /api/orders
    method: GET
    headers:
      Authorization: "Bearer ${$context.authToken}"
```

---

### Category 3: Configuration Variations (Examples 11–15)

*Execution modes, virtual users, ramp-up strategies, and timeouts (§3).*

#### Example 11 — Realtime Mode with Virtual Users

Standard load test: 100 VUs for 5 minutes (§3.1, §3.2).

```yaml
test: load_test
config:
  mode: realtime
  virtual_users: 100
  duration: 5m
scenario:
  - name: hit_api
    protocol: https
    endpoint: /api/stress
```

#### Example 12 — Replay Mode

Replay captured traffic at 2× speed (§3.1).

```yaml
test: replay_test
config:
  mode: replay
  source: /var/logs/traffic.log
  speed: 2.0
scenario:
  - name: replay_step
    protocol: https
    endpoint: /api/replay
```

#### Example 13 — Scheduled Mode

CRON-driven execution: every 6 hours (§3.1).

```yaml
test: scheduled_test
config:
  mode: scheduled
  cron: "0 */6 * * *"
scenario:
  - name: periodic_check
    protocol: https
    endpoint: /health
```

#### Example 14 — Simple Duration Ramp-Up

When `ramp_up` is a string, a `linear` strategy is implied over that duration (§3.2).

```yaml
test: ramp_simple
config:
  virtual_users: 50
  ramp_up: "30s"
  duration: 5m
scenario:
  - name: load_step
    protocol: https
    endpoint: /api/load
```

#### Example 15 — Structured Step Ramp-Up with Timeouts

Explicit `step` strategy with global and per-step timeouts (§3.2, §3.3).

```yaml
test: ramp_structured
config:
  virtual_users: 100
  duration: 5m
  ramp_up:
    strategy: step
    duration: 30s
    steps: 5
  timeout: 10m
  step_timeout: 15s
scenario:
  - name: load_step
    protocol: https
    endpoint: /api/load
```

---

### Category 4: Data Sources (Examples 16–20)

*Database feeds, CSV/JSON files, faker generation, and referential integrity (§4).*

#### Example 16 — Database Data Source

Fetch rows from a live database with random sampling and caching (§4.2).

```yaml
test: db_source
data_sources:
  - name: customers
    source: database
    connection: "postgres://prod-readonly/main"
    query: "SELECT id, email, tier FROM customers WHERE active = true"
    sampling: random
    cache: true
scenario:
  - name: use_data
    protocol: https
    endpoint: /api/test
```

#### Example 17 — CSV Data Source

Read records sequentially from a CSV file (§4.2).

```yaml
test: csv_source
data_sources:
  - name: products
    source: csv
    path: ./data/products.csv
    sampling: sequential
scenario:
  - name: use_products
    protocol: https
    endpoint: /api/products
```

#### Example 18 — JSON Data Source

Read records from a JSON file with shuffle sampling (§4.2).

```yaml
test: json_source
data_sources:
  - name: configs
    source: json
    path: ./data/configs.json
    sampling: shuffle
scenario:
  - name: use_configs
    protocol: https
    endpoint: /api/configs
```

#### Example 19 — Faker with Referential Integrity

Synthetic data constrained by a live data source to maintain referential integrity (§4.3).

```yaml
test: faker_source
data_sources:
  - name: customers
    source: database
    connection: "postgres://readonly/main"
    query: "SELECT id, email FROM customers"
  - name: fake_orders
    generator: faker
    fields:
      orderId: uuid
      customerEmail: "from_source(customers.email)"
      amount: "decimal(10, 1000)"
scenario:
  - name: use_fake
    protocol: https
    endpoint: /api/orders
```

#### Example 20 — Multiple Data Sources

Combining database, CSV, and JSON feeds in a single test (§4.2).

```yaml
test: multi_source
data_sources:
  - name: users
    source: database
    connection: "postgres://db/users"
    query: "SELECT * FROM users LIMIT 100"
  - name: products
    source: csv
    path: ./products.csv
  - name: regions
    source: json
    path: ./regions.json
scenario:
  - name: test_step
    protocol: https
    endpoint: /api/test
```

---

### Category 5: Branching and Validation (Examples 21–25)

*Conditional execution, chained branching, and assertion-driven flow control (§5.2, §8).*

#### Example 21 — Simple Validation

A single assertion on response status (§8.1).

```yaml
test: validation_test
scenario:
  - name: check_api
    protocol: https
    endpoint: /api/status
    validate:
      - "response.status == 200"
```

#### Example 22 — Multiple Validations

Multiple assertion expressions on a single step (§8.1).

```yaml
test: multi_validation
scenario:
  - name: api_call
    protocol: https
    endpoint: /api/data
    validate:
      - "response.status == 200"
      - "response.time < 500ms"
      - "header['Content-Type'] exists"
```

#### Example 23 — Conditional Branching

`on_success` / `on_failure` directives route the execution graph based on validation results (§5.2).

```yaml
test: branching
scenario:
  - name: validate_order
    validate:
      - "context.order.amount > 0"
    on_success: charge_payment
    on_failure: reject_order
  - name: charge_payment
    protocol: https
    endpoint: /api/charge
    method: POST
  - name: reject_order
    protocol: https
    endpoint: /api/reject
    method: POST
```

#### Example 24 — Chained Branching

Multi-level decision trees with cascading branch conditions.

```yaml
test: chained_branching
scenario:
  - name: check_user_tier
    validate:
      - "context.user.tier == 'premium'"
    on_success: premium_flow
    on_failure: standard_flow
  - name: premium_flow
    validate:
      - "context.user.balance > 1000"
    on_success: vip_processing
    on_failure: standard_premium
  - name: vip_processing
    protocol: https
    endpoint: /api/vip
  - name: standard_premium
    protocol: https
    endpoint: /api/premium
  - name: standard_flow
    protocol: https
    endpoint: /api/standard
```

#### Example 25 — Branching with Extract and Validate

Combining extraction (§6.2) with conditional branching for data-driven flow control.

```yaml
test: extract_and_branch
scenario:
  - name: place_order
    protocol: https
    endpoint: /api/orders
    method: POST
    body:
      amount: 150.00
    extract:
      orderId: response.body.orderId
      orderStatus: response.body.status
  - name: check_status
    validate:
      - "context.orderStatus == 'approved'"
    on_success: confirm_order
    on_failure: flag_for_review
  - name: confirm_order
    protocol: https
    endpoint: /api/orders/confirm
    method: POST
  - name: flag_for_review
    protocol: https
    endpoint: /api/orders/review
    method: POST
```

---

### Category 6: Parallel Execution (Examples 26–30)

*Concurrent branches, mixed linear/parallel flows, and nested parallelism (§5.3).*

#### Example 26 — Simple Parallel (Two Branches)

Two independent branches execute concurrently (§5.3).

```yaml
test: parallel_basic
scenario:
  - name: parallel_step
    parallel:
      - - name: track_analytics
          protocol: https
          endpoint: /api/analytics
      - - name: notify_warehouse
          protocol: https
          endpoint: /api/warehouse
```

#### Example 27 — Parallel Branches with Multiple Steps

Each branch can contain its own sequential subgraph.

```yaml
test: parallel_multi_step
scenario:
  - name: parallel_ops
    parallel:
      - - name: branch1_step1
          protocol: https
          endpoint: /api/b1/s1
        - name: branch1_step2
          protocol: https
          endpoint: /api/b1/s2
      - - name: branch2_step1
          protocol: https
          endpoint: /api/b2/s1
        - name: branch2_step2
          protocol: https
          endpoint: /api/b2/s2
        - name: branch2_step3
          protocol: https
          endpoint: /api/b2/s3
```

#### Example 28 — Three Parallel Branches

Fan-out to three concurrent notification channels.

```yaml
test: parallel_three
scenario:
  - name: triple_parallel
    parallel:
      - - name: send_email
          protocol: https
          endpoint: /api/email
      - - name: send_sms
          protocol: https
          endpoint: /api/sms
      - - name: send_push
          protocol: https
          endpoint: /api/push
```

#### Example 29 — Linear Steps Before and After Parallel

Parallel blocks can be embedded anywhere in a linear flow. Steps before and after execute sequentially.

```yaml
test: linear_then_parallel
scenario:
  - name: authenticate
    protocol: https
    endpoint: /api/login
    method: POST
  - name: parallel_ops
    parallel:
      - - name: fetch_profile
          protocol: https
          endpoint: /api/profile
      - - name: fetch_settings
          protocol: https
          endpoint: /api/settings
  - name: render_dashboard
    protocol: https
    endpoint: /api/dashboard
```

#### Example 30 — Nested Parallel

Parallel blocks within parallel branches for deeply concurrent execution graphs.

```yaml
test: nested_parallel
scenario:
  - name: outer_parallel
    parallel:
      - - name: inner_parallel_a
          parallel:
            - - name: deep_a1
                protocol: https
                endpoint: /deep/a1
            - - name: deep_a2
                protocol: https
                endpoint: /deep/a2
      - - name: branch_b
          protocol: https
          endpoint: /branch/b
```

---

### Category 7: Loops and Iterations (Examples 31–35)

*Count-based loops, collection iteration, multi-step loop bodies, and nesting (§5.4).*

#### Example 31 — Simple Count Loop

Execute a step exactly N times (§5.4).

```yaml
test: count_loop
scenario:
  - name: repeat_call
    loop:
      count: 5
    do:
      - name: hit_api
        protocol: https
        endpoint: /api/ping
```

#### Example 32 — Collection Loop

Iterate over a context collection using `over`/`from` (§5.4).

```yaml
test: collection_loop
scenario:
  - name: add_to_cart
    loop:
      over: selected_product
      from: "${$context.products}"
    do:
      - name: add_item
        protocol: https
        endpoint: /api/cart/items
        method: POST
        body:
          productId: "${$selected_product.id}"
```

#### Example 33 — Combined Count and Collection Loop

Both `count` and `over`/`from` can be used together — execute at most N items from a collection (§5.4).

```yaml
test: hybrid_loop
scenario:
  - name: process_items
    loop:
      count: "${$random.int(1, 5)}"
      over: item
      from: "${$context.items}"
    do:
      - name: process
        protocol: https
        endpoint: /api/process
        method: POST
        body:
          itemId: "${$item.id}"
```

#### Example 34 — Loop with Multi-Step Body

The `do` block can contain multiple sequential steps forming a complete subgraph.

```yaml
test: loop_subgraph
scenario:
  - name: order_loop
    loop:
      count: 3
    do:
      - name: create_order
        protocol: https
        endpoint: /api/orders
        method: POST
      - name: verify_order
        protocol: https
        endpoint: /api/orders/verify
        method: GET
      - name: confirm_order
        protocol: https
        endpoint: /api/orders/confirm
        method: POST
```

#### Example 35 — Nested Loops

Loops can be nested: an outer loop containing an inner loop for matrix-style iteration.

```yaml
test: nested_loops
scenario:
  - name: outer_loop
    loop:
      count: 3
    do:
      - name: inner_loop
        loop:
          count: 2
        do:
          - name: deep_call
            protocol: https
            endpoint: /api/deep
```

---

### Category 8: Context and Extraction (Examples 36–40)

*Variable extraction, chained context propagation, metrics tracking, and interpolation (§6, §10.2).*

#### Example 36 — Basic Extract

Extract two variables from a login response into the context (§6.2).

```yaml
test: extract_test
scenario:
  - name: login
    protocol: https
    endpoint: /api/login
    method: POST
    extract:
      authToken: response.body.token
      userId: response.body.user.id
```

#### Example 37 — Chained Extraction Across Steps

Variables extracted in one step are injected into subsequent steps via `$context` (§6.1, §6.3).

```yaml
test: chained_extract
scenario:
  - name: login
    protocol: https
    endpoint: /api/login
    method: POST
    body:
      username: "admin"
    extract:
      token: response.body.token
  - name: get_orders
    protocol: https
    endpoint: /api/orders
    method: GET
    headers:
      Authorization: "Bearer ${$context.token}"
    extract:
      firstOrderId: "response.body.orders[0].id"
  - name: get_order_detail
    protocol: https
    endpoint: "/api/orders/${$context.firstOrderId}"
    method: GET
    extract:
      orderStatus: response.body.status
```

#### Example 38 — Extract with Validation

Extraction and validation can coexist on the same step.

```yaml
test: extract_validate
scenario:
  - name: create_entity
    protocol: https
    endpoint: /api/entities
    method: POST
    body:
      type: "widget"
    extract:
      entityId: response.body.id
      createdAt: response.body.createdAt
    validate:
      - "response.status == 201"
      - "response.body.id exists"
```

#### Example 39 — Custom Business Metric Tracking

Track a custom metric with dimensions for aggregated analysis (§10.2).

```yaml
test: metric_tracking
scenario:
  - name: process_payment
    protocol: https
    endpoint: /api/payments
    method: POST
    track_metric:
      name: payment_approval_rate
      value: "json.parse(response.body).status == 'approved'"
      dimensions:
        payment_method: request.body.method
        customer_tier: context.customer.tier
```

#### Example 40 — Context Interpolation in Body and Headers

Template expressions in both headers and body demonstrate full context propagation (§6.3).

```yaml
test: interpolation_body
scenario:
  - name: setup
    protocol: https
    endpoint: /api/setup
    extract:
      sessionId: response.body.sessionId
      config: response.body.config
  - name: use_context
    protocol: https
    endpoint: /api/action
    method: POST
    headers:
      X-Session: "${$context.sessionId}"
    body:
      action: "process"
      configRef: "${$context.config.id}"
      timestamp: "${$faker.iso8601()}"
```

---

### Category 9: Retries and Synchronization (Examples 41–45)

*Retry strategies, wait barriers, fire-and-forget steps, and temporal assertions (§5.5, §5.6, §8.3).*

#### Example 41 — Simple Retry (Exponential Backoff)

Retry a flaky endpoint up to 3 times with exponential backoff starting at 2 seconds (§5.6).

```yaml
test: retry_test
scenario:
  - name: flaky_call
    protocol: https
    endpoint: /api/flaky
    retry:
      max_attempts: 3
      backoff: exponential
      delay: 2s
```

#### Example 42 — Retry with Linear Backoff and Validation

Combine retry logic with validation — retries trigger only on assertion failures (§5.6, §8.1).

```yaml
test: retry_linear
scenario:
  - name: call_with_retry
    protocol: https
    endpoint: /api/unreliable
    retry:
      max_attempts: 5
      backoff: linear
      delay: 1s
    validate:
      - "response.status == 200"
```

#### Example 43 — Wait-For Synchronization Barrier

Block execution until named parallel tasks complete. Includes timeout-based branching (§5.5).

```yaml
test: sync_test
scenario:
  - name: parallel_work
    parallel:
      - - name: task_a
          protocol: https
          endpoint: /api/task_a
      - - name: task_b
          protocol: https
          endpoint: /api/task_b
  - name: aggregate
    protocol: https
    endpoint: /api/aggregate
    wait_for:
      - task_a
      - task_b
    timeout: 30s
    on_timeout: handle_timeout
  - name: handle_timeout
    protocol: https
    endpoint: /api/timeout_handler
```

#### Example 44 — Async Fire-and-Forget

Steps marked `async: true` do not block the execution graph (§5.5).

```yaml
test: async_test
scenario:
  - name: main_call
    protocol: https
    endpoint: /api/main
    method: POST
  - name: send_telemetry
    protocol: https
    endpoint: /api/telemetry
    async: true
  - name: continue_flow
    protocol: https
    endpoint: /api/next
```

#### Example 45 — Temporal Assertions (`within`)

Both simple duration and structured `since`-linked temporal assertions (§8.3). Useful for CDC verification.

```yaml
test: within_test
scenario:
  - name: place_order
    protocol: https
    endpoint: /api/orders
    method: POST
  - name: check_cdc_simple
    protocol: kafka
    topic: orders.cdc
    mode: observe
    expect:
      message.operation: INSERT
    within: 5s
  - name: check_cdc_structured
    protocol: kafka
    topic: orders.cdc
    mode: observe
    expect:
      message.operation: UPDATE
    within:
      duration: 5s
      since: place_order
```

---

### Category 10: Complex Integration Scenarios (Examples 46–50)

*Full end-to-end flows combining multiple DSL features, deep nesting, modules, scripting, and the complete feature set.*

#### Example 46 — Full E-Commerce Checkout Flow

Combines: metadata, config (step ramp-up), data sources, extraction, loops, parallel branches, retries, validation, and metric outputs.

```yaml
test: ecommerce_checkout
description: "End-to-end e-commerce checkout with CDC verification"
metadata:
  author: "Atlasuri Agent"
  created: "2026-07-19T00:00:00Z"
  tags:
    - e2e
    - checkout
config:
  mode: realtime
  virtual_users: 10
  duration: 5m
  ramp_up:
    strategy: step
    duration: 30s
    steps: 5
  timeout: 10m
data_sources:
  - name: customers
    source: database
    connection: "${DB_URI}"
    query: "SELECT id FROM test_customers"
scenario:
  - name: login
    description: "Authenticate user and get JWT"
    protocol: https
    endpoint: /api/login
    method: POST
    body:
      username: "${$faker.username()}"
      password: "test123"
    extract:
      authToken: response.body.token
      userId: response.body.userId
    validate:
      - "response.status == 200"
  - name: browse_products
    protocol: https
    endpoint: /api/products
    method: GET
    headers:
      Authorization: "Bearer ${$context.authToken}"
    extract:
      products: response.body.items
  - name: add_items_loop
    loop:
      count: 3
      over: product
      from: "${$context.products}"
    do:
      - name: add_to_cart
        protocol: https
        endpoint: /api/cart/items
        method: POST
        headers:
          Authorization: "Bearer ${$context.authToken}"
        body:
          productId: "${$product.id}"
          quantity: 1
  - name: place_order
    protocol: https
    endpoint: /api/orders
    method: POST
    headers:
      Authorization: "Bearer ${$context.authToken}"
    extract:
      orderId: response.body.orderId
    validate:
      - "response.status == 201"
    retry:
      max_attempts: 2
      backoff: exponential
      delay: 1s
  - name: verify_notifications
    parallel:
      - - name: check_email
          protocol: https
          endpoint: /api/notifications/email
          validate:
            - "response.status == 200"
      - - name: check_sms
          protocol: https
          endpoint: /api/notifications/sms
          validate:
            - "response.status == 200"
outputs:
  - format: prometheus
    endpoint: "http://prometheus:9090"
  - format: ai_insights
    file: "results/insights_${$timestamp}.json"
```

#### Example 47 — Six-Level Deep Nesting

Stress-tests the parser with deeply nested parallel and loop constructs: parallel → loop → parallel → loop → parallel → leaf steps.

```yaml
test: deep_nesting
description: "6 levels of depth testing parser robustness"
scenario:
  - name: level1
    parallel:
      - - name: level2_branch_a
          loop:
            count: 2
          do:
            - name: level3_loop_body
              parallel:
                - - name: level4_parallel_a
                    loop:
                      count: 1
                    do:
                      - name: level5_inner
                        parallel:
                          - - name: level6_leaf_a
                              protocol: https
                              endpoint: /api/deep/a
                              validate:
                                - "response.status == 200"
                          - - name: level6_leaf_b
                              protocol: https
                              endpoint: /api/deep/b
                - - name: level4_parallel_b
                    protocol: https
                    endpoint: /api/level4b
      - - name: level2_branch_b
          protocol: https
          endpoint: /api/level2b
```

#### Example 48 — Module Use and Custom Functions

Demonstrates `imports`, `functions`, `use_module`, `with`/`outputs_to`, and `transform` pipelines (§9.2, §11.1).

```yaml
test: module_test
imports:
  - modules/auth_flow.yaml
  - modules/payment.yaml
functions:
  - name: calculate_tax
    language: rust
    source: ./functions/tax.rs
  - name: format_address
    language: python
    source: ./functions/address.py
scenario:
  - name: authenticate
    use_module: authenticate_user
    with:
      username: "${$faker.username()}"
      password: "test_password_123"
    outputs_to: auth_context
  - name: process_order
    protocol: https
    endpoint: /api/orders
    method: POST
    transform:
      - input: "${$context.order.amount}"
        function: calculate_tax
        params:
          region: "${$context.customer.region}"
        output_to: tax_amount
```

#### Example 49 — Scripting, Inheritance, and Global Validation

Combines `base`/`extends` inheritance (§11.2), inline scripting with `runtime` (§9.1), and global `validation` business rules (§8.2).

```yaml
test: scripted_test
base: api_test_base.yaml
extends: base
config:
  timeout: 30s
scenario:
  - name: complex_decision
    script: |
      if context.user.tier == "premium":
          return "kafka", "premium-topic"
      else:
          return "https", "/standard-endpoint"
    runtime: python
  - name: process_result
    protocol: https
    endpoint: /api/process
    method: POST
validation:
  business_rules:
    - name: order_completion_rate
      threshold: 0.95
      actual: "${$metrics.completed_orders / metrics.total_orders}"
    - name: avg_latency
      threshold: 500.0
      actual: "${$metrics.avg_latency_ms}"
```

#### Example 50 — Mega Scenario (All Features)

The ultimate integration test exercising every eDSL feature simultaneously: metadata, imports, config (structured ramp-up, timeouts), three data sources (database, CSV, faker with referential integrity), custom functions, module invocation, extraction, validation, loops with retries, parallel branches with async, transforms, custom metric tracking, conditional branching, global business rules, and multi-format outputs.

```yaml
test: mega_integration
description: "Comprehensive test exercising every DSL feature"
metadata:
  author: "Atlasuri CI"
  created: "2026-07-19T20:00:00Z"
  tags:
    - integration
    - full
    - ci
imports:
  - modules/auth.yaml
config:
  mode: realtime
  virtual_users: 50
  duration: 10m
  ramp_up:
    strategy: step
    duration: 1m
    steps: 10
  timeout: 15m
  step_timeout: 30s
data_sources:
  - name: users
    source: database
    connection: "${DB_URI}"
    query: "SELECT id, email FROM users WHERE test = true"
    sampling: random
    cache: true
  - name: products
    source: csv
    path: ./data/products.csv
    sampling: sequential
  - name: fake_orders
    generator: faker
    fields:
      orderId: uuid
      customerEmail: "from_source(users.email)"
      amount: "decimal(10, 1000)"
functions:
  - name: calc_tax
    language: rust
    source: ./functions/tax.rs
scenario:
  - name: auth
    use_module: authenticate
    with:
      username: "${$faker.username()}"
      password: "${$faker.password()}"
    outputs_to: auth
  - name: browse
    protocol: https
    endpoint: /api/products
    method: GET
    headers:
      Authorization: "Bearer ${$context.auth.token}"
    extract:
      productList: response.body.items
    validate:
      - "response.status == 200"
      - "response.body.items.length > 0"
  - name: shopping_loop
    description: "Add multiple products to cart"
    loop:
      count: "${$random.int(1, 5)}"
      over: product
      from: "${$context.productList}"
    do:
      - name: add_to_cart
        protocol: https
        endpoint: /api/cart
        method: POST
        headers:
          Authorization: "Bearer ${$context.auth.token}"
        body:
          productId: "${$product.id}"
          quantity: 1
        validate:
          - "response.status == 200"
        retry:
          max_attempts: 2
          backoff: constant
          delay: 500ms
  - name: checkout
    protocol: https
    endpoint: /api/checkout
    method: POST
    headers:
      Authorization: "Bearer ${$context.auth.token}"
    extract:
      orderId: response.body.orderId
      totalAmount: response.body.total
    validate:
      - "response.status == 201"
    transform:
      - input: "${$context.totalAmount}"
        function: calc_tax
        params:
          region: "${$context.auth.region}"
        output_to: taxAmount
    track_metric:
      name: checkout_success_rate
      value: "response.status == 201"
      dimensions:
        region: "${$context.auth.region}"
  - name: post_checkout_verification
    parallel:
      - - name: verify_email
          protocol: https
          endpoint: /api/verify/email
          validate:
            - "response.status == 200"
          timeout: 10s
      - - name: verify_inventory
          protocol: https
          endpoint: /api/verify/inventory
          validate:
            - "response.status == 200"
      - - name: send_analytics
          protocol: https
          endpoint: /api/analytics
          async: true
  - name: conditional_refund
    validate:
      - "context.totalAmount > 500"
    on_success: process_vip_refund
    on_failure: standard_completion
  - name: process_vip_refund
    protocol: https
    endpoint: /api/refund/vip
    method: POST
    retry:
      max_attempts: 3
      backoff: exponential
      delay: 2s
  - name: standard_completion
    protocol: https
    endpoint: /api/complete
    method: POST
validation:
  business_rules:
    - name: checkout_rate
      threshold: 0.90
      actual: "${$metrics.successful_checkouts / metrics.total_attempts}"
    - name: latency_p99
      threshold: 2000.0
      actual: "${$metrics.checkout_p99_ms}"
outputs:
  - format: prometheus
    endpoint: "http://prometheus:9090"
  - format: ai_insights
    file: "results/mega_${$timestamp}.json"
```

---

### Category 11: Step-Level Mocking (Examples 51–55)

*Mock definitions, dynamic responses, stateful sequences, failure injection, and full integration with mocks (§7.6).*

#### Example 51 — Simple HTTP Mock with Static Response

A step with a co-located mock that returns a static JSON response.

```yaml
test: simple_http_mock
config:
  mock_strategy: auto
scenario:
  - name: get_user
    protocol: https
    endpoint: /api/users/123
    method: GET
    mock:
      response:
        status: 200
        headers:
          Content-Type: application/json
        body:
          id: "123"
          name: "Jane Doe"
          email: "jane@example.com"
    validate:
      - "response.status == 200"
    extract:
      userName: response.body.name
```

#### Example 52 — Mock with Dynamic Response and Contract Schema

Demonstrates `$faker`, `$request` interpolation, and request/response contract schemas (§7.6.2, §7.6.6).

```yaml
test: dynamic_mock_with_contract
scenario:
  - name: create_order
    protocol: https
    endpoint: /api/orders
    method: POST
    body:
      customerId: "${$faker.uuid()}"
      amount: 149.99
      currency: "USD"
    mock:
      request_schema:
        type: object
        properties:
          customerId:
            type: string
          amount:
            type: number
            minimum: 0
          currency:
            type: string
            enum: [USD, EUR, GBP]
        required: [customerId, amount]
      response_schema:
        type: object
        properties:
          orderId:
            type: string
          status:
            type: string
            enum: [created, pending, failed]
          amount:
            type: number
        required: [orderId, status]
      response:
        status: 201
        body:
          orderId: "${$faker.uuid()}"
          status: "created"
          amount: "${$request.body.amount}"
          processedAt: "${$faker.iso8601()}"
    extract:
      orderId: response.body.orderId
    validate:
      - "response.status == 201"
```

#### Example 53 — Stateful Mock Sequence (Polling Pattern)

Demonstrates ordered response sequences with `on_exhausted` for simulating a job polling workflow (§7.6.3).

```yaml
test: stateful_mock_polling
scenario:
  - name: submit_job
    protocol: https
    endpoint: /api/jobs
    method: POST
    body:
      type: "data_export"
    mock:
      response:
        status: 202
        body:
          jobId: "job-42"
          status: "accepted"
    extract:
      jobId: response.body.jobId
  - name: poll_status
    protocol: https
    endpoint: "/api/jobs/${$context.jobId}/status"
    method: GET
    mock:
      responses:
        - status: 200
          body: { status: "processing", progress: 25 }
        - status: 200
          body: { status: "processing", progress: 75 }
        - status: 200
          body: { status: "completed", result: "success" }
      on_exhausted: repeat_last
    validate:
      - "response.status == 200"
```

#### Example 54 — Failure Injection Mock

Demonstrates probabilistic error injection with latency distribution for resilience testing (§7.6.4).

```yaml
test: failure_injection_mock
scenario:
  - name: call_flaky_service
    protocol: https
    endpoint: /api/inventory/check
    method: POST
    body:
      productId: "p-001"
    mock:
      response:
        status: 200
        body:
          available: true
          quantity: "${$random.int(1, 100)}"
      behavior:
        error_rate: 0.3
        error_response:
          status: 503
          body:
            error: "Service Unavailable"
            retryAfter: 5
        latency:
          distribution: normal
          mean: 200ms
          stddev: 50ms
        timeout_rate: 0.05
    retry:
      max_attempts: 3
      backoff: exponential
      delay: 1s
```

#### Example 55 — Full Integration Test with All Services Mocked

A complete end-to-end checkout flow where every service interaction is mocked — ready to run without any live infrastructure. Demonstrates progressive fidelity: set `mock_strategy: disabled` to run against real services.

```yaml
test: fully_mocked_checkout
description: "Complete e-commerce checkout with all services mocked"
config:
  mock_strategy: auto
  virtual_users: 5
  duration: 2m
scenario:
  - name: login
    protocol: https
    endpoint: /api/auth/login
    method: POST
    body:
      username: "${$faker.username()}"
      password: "test123"
    mock:
      request_schema:
        type: object
        properties:
          username: { type: string }
          password: { type: string }
        required: [username, password]
      response:
        status: 200
        body:
          token: "${$faker.uuid()}"
          userId: "${$faker.uuid()}"
    extract:
      authToken: response.body.token
      userId: response.body.userId
  - name: browse_products
    protocol: https
    endpoint: /api/products
    method: GET
    headers:
      Authorization: "Bearer ${$context.authToken}"
    mock:
      response:
        status: 200
        body:
          items:
            - id: "prod-001"
              name: "Widget A"
              price: 29.99
            - id: "prod-002"
              name: "Widget B"
              price: 49.99
    extract:
      products: response.body.items
  - name: place_order
    protocol: https
    endpoint: /api/orders
    method: POST
    headers:
      Authorization: "Bearer ${$context.authToken}"
    body:
      userId: "${$context.userId}"
      items:
        - productId: "prod-001"
          quantity: 2
    mock:
      response_schema:
        type: object
        properties:
          orderId: { type: string }
          total: { type: number }
          status: { type: string, enum: [created, pending] }
        required: [orderId, total, status]
      response:
        status: 201
        body:
          orderId: "${$faker.uuid()}"
          total: 59.98
          status: "created"
    extract:
      orderId: response.body.orderId
    validate:
      - "response.status == 201"
  - name: verify_order_in_db
    protocol: database
    connection: postgres://orders-db
    query: "SELECT status FROM orders WHERE id = '${$context.orderId}'"
    mock:
      response:
        rows:
          - status: "created"
            order_id: "${$context.orderId}"
  - name: observe_order_event
    protocol: kafka
    topic: orders.cdc
    mode: observe
    expect:
      message.operation: INSERT
    within: 5s
    mock:
      response:
        message:
          operation: INSERT
          after:
            id: "${$context.orderId}"
            status: "created"
        delay: 200ms
  - name: send_notification
    protocol: https
    endpoint: /api/notifications
    method: POST
    body:
      userId: "${$context.userId}"
      type: "order_confirmation"
      orderId: "${$context.orderId}"
    mock:
      response:
        status: 202
        body:
          notificationId: "${$faker.uuid()}"
          queued: true
    validate:
      - "response.status == 202"
```

---

## 15. References

1.  RFC 2119: Key words for use in RFCs to Indicate Requirement Levels.
2.  YAML Ain't Markup Language (YAML) Version 1.2.
3.  The `atlasuri` project Vision and Architecture documents (2026).

### Cassandra TLS profiles

Cassandra connections accept the existing `tls_profile` field.
Set a CA certificate with `ca_cert_path` or `ca_cert_pem`.
Set both client certificate and key for mutual TLS.
Set `domain_name` when multiple nodes share a certificate name.
Without `domain_name`, one node is required and its host is verified.
Set `insecure_skip_verify: true` only in development.
Cassandra STARTTLS is unsupported.
The driver sends the certificate name as server name indication.
Azure Cosmos DB Cassandra connections typically use port 10350 and credentials.
