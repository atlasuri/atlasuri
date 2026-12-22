import * as React from "react";
import { cn } from "@/lib/utils";

export interface AtlasuriIconProps extends React.SVGProps<SVGSVGElement> {
  size?: number | string;
}

function createAtlasuriIcon(
  displayName: string,
  renderChildren: () => React.ReactNode
) {
  const Component = React.forwardRef<SVGSVGElement, AtlasuriIconProps>(
    ({ className, size = 24, strokeWidth = 1.75, ...props }, ref) => (
      <svg
        ref={ref}
        xmlns="http://www.w3.org/2000/svg"
        width={size}
        height={size}
        viewBox="0 0 24 24"
        fill="none"
        stroke="currentColor"
        strokeWidth={strokeWidth}
        strokeLinecap="round"
        strokeLinejoin="round"
        className={cn("shrink-0", className)}
        {...props}
      >
        {renderChildren()}
      </svg>
    )
  );
  Component.displayName = displayName;
  return Component;
}

/** atlasuri Brand Mark: Primary atlasuri emblem depicting directed causal DAG nodes converging into a verified execution loop. */
export const AtlasuriMarkIcon = createAtlasuriIcon("AtlasuriMarkIcon", () => (
  <>
    <circle cx="5.5" cy="6.5" r="2.5" fill="currentColor" fillOpacity="0.08" />
    <circle cx="5.5" cy="17.5" r="2.5" fill="currentColor" fillOpacity="0.08" />
    <circle cx="18.5" cy="12" r="2.75" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <path d="M8 6.5h3.5a3 3 0 0 1 2.4 1.2L16.3 10.6" />
    <path d="M8 17.5h3.5a3 3 0 0 0 2.4-1.2l2.4-2.9" />
    <path d="M12 12h3.75" stroke="#ea580c" />
  </>
));

/** YAML DSL Spec: Declarative eDSL document parser supporting scenario steps, nested configs, extractors, and validators. */
export const YamlDslIcon = createAtlasuriIcon("YamlDslIcon", () => (
  <>
    <path d="M14.5 2.5H6a2 2 0 0 0-2 2v15a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z" fill="currentColor" fillOpacity="0.08" />
    <polyline points="14 2.5 14 8 19.5 8" />
    <line x1="8" y1="11.5" x2="11.5" y2="11.5" stroke="#ea580c" />
    <line x1="10" y1="14.5" x2="15.5" y2="14.5" />
    <line x1="10" y1="17.5" x2="14" y2="17.5" />
    <circle cx="8" cy="14.5" r="0.6" stroke="#ea580c" />
    <circle cx="8" cy="17.5" r="0.6" stroke="#ea580c" />
  </>
));

/** Execution Compiler: Transforms parsed YAML DSL into a dependency-resolved ExecutionPlan graph of ExecutionTask nodes. */
export const ExecutionCompilerIcon = createAtlasuriIcon("ExecutionCompilerIcon", () => (
  <>
    <polygon points="3 4 21 4 14.5 11.5 14.5 18.5 9.5 20.5 9.5 11.5 3 4" fill="currentColor" fillOpacity="0.08" />
    <line x1="8" y1="7.5" x2="16" y2="7.5" stroke="#ea580c" />
    <circle cx="12" cy="14.5" r="1" stroke="#ea580c" />
  </>
));

/** Run Manager: Central orchestrator coordinating plan compilation, VuWorker pool dispatch, run lifecycle, and completion state. */
export const RunManagerIcon = createAtlasuriIcon("RunManagerIcon", () => (
  <>
    <rect x="8.5" y="8.5" width="7" height="7" rx="1.5" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <path d="M12 3v5.5" />
    <path d="M12 15.5V21" />
    <path d="M3 12h5.5" />
    <path d="M15.5 12H21" />
    <circle cx="12" cy="3" r="1.25" />
    <circle cx="12" cy="21" r="1.25" />
    <circle cx="3" cy="12" r="1.25" />
    <circle cx="21" cy="12" r="1.25" />
  </>
));

/** VuWorker Runtime: Async Tokio virtual user worker walking the task graph independently with retry, timeout, and branching state. */
export const VuWorkerIcon = createAtlasuriIcon("VuWorkerIcon", () => (
  <>
    <polygon points="12 2.5 19.5 6.8 19.5 15.2 12 19.5 4.5 15.2 4.5 6.8" fill="currentColor" fillOpacity="0.08" />
    <polygon points="10.2 8.2 15.5 11 10.2 13.8" stroke="#ea580c" />
    <line x1="12" y1="19.5" x2="12" y2="22" />
    <line x1="8.5" y1="21.5" x2="15.5" y2="21.5" />
  </>
));

/** VuContext & Variables: Thread-local variable store supporting ${variable} interpolation, protocol extraction, and Rhai context mutation. */
export const VuContextIcon = createAtlasuriIcon("VuContextIcon", () => (
  <>
    <path d="M7.5 4.5C5.8 4.5 5 5.4 5 7v2.8c0 1.1-.6 1.8-1.5 2.2.9.4 1.5 1.1 1.5 2.2V17c0 1.6.8 2.5 2.5 2.5" />
    <path d="M16.5 4.5c1.7 0 2.5.9 2.5 2.5v2.8c0 1.1.6 1.8 1.5 2.2-.9.4-1.5 1.1-1.5 2.2V17c0 1.6-.8 2.5-2.5 2.5" />
    <path d="M12 7.5v9" stroke="#ea580c" />
    <path d="M14.2 9.4c-.4-.7-1.2-1.1-2.2-1.1-1.2 0-2.1.6-2.1 1.6 0 1 .8 1.4 2.1 1.7 1.3.3 2.2.7 2.2 1.8 0 1.1-1 1.8-2.3 1.8-1.1 0-1.9-.4-2.3-1.2" stroke="#ea580c" />
  </>
));

/** Sled Embedded Store: Zero-config embedded Rust key-value store persisting run plans, states, step telemetry, and context snapshots. */
export const SledStorageIcon = createAtlasuriIcon("SledStorageIcon", () => (
  <>
    <rect x="3.5" y="4" width="17" height="6" rx="1.5" fill="currentColor" fillOpacity="0.08" />
    <rect x="3.5" y="13.5" width="17" height="6.5" rx="1.5" fill="currentColor" fillOpacity="0.08" />
    <line x1="7" y1="7" x2="11" y2="7" stroke="#ea580c" />
    <circle cx="17" cy="7" r="0.75" stroke="#ea580c" />
    <line x1="7" y1="16.75" x2="13" y2="16.75" />
    <circle cx="17" cy="16.75" r="0.75" />
    <line x1="12" y1="10" x2="12" y2="13.5" />
  </>
));

/** HTTP Executor: reqwest-based HTTP/TLS client supporting GET/POST/PUT/DELETE, JSON serialization, header extraction, and cookies. */
export const ProtocolHttpIcon = createAtlasuriIcon("ProtocolHttpIcon", () => (
  <>
    <circle cx="12" cy="12" r="9" fill="currentColor" fillOpacity="0.08" />
    <path d="M3.6 9h16.8" />
    <path d="M3.6 15h16.8" />
    <path d="M12 3a13.5 13.5 0 0 1 3.4 9 13.5 13.5 0 0 1-3.4 9 13.5 13.5 0 0 1-3.4-9A13.5 13.5 0 0 1 12 3z" />
    <polyline points="15.5 6.5 18 9 15.5 11.5" stroke="#ea580c" />
  </>
));

/** PostgreSQL Executor: sqlx-based async PostgreSQL executor with parameterized queries, connection pooling, and row value extraction. */
export const ProtocolPostgresIcon = createAtlasuriIcon("ProtocolPostgresIcon", () => (
  <>
    <ellipse cx="12" cy="5.5" rx="7.5" ry="2.75" fill="currentColor" fillOpacity="0.08" />
    <path d="M4.5 5.5v12.5c0 1.52 3.36 2.75 7.5 2.75s7.5-1.23 7.5-2.75V5.5" />
    <path d="M4.5 11.75c0 1.52 3.36 2.75 7.5 2.75s7.5-1.23 7.5-2.75" />
    <path d="M9.5 15.2l2 1.8 3.5-3.2" stroke="#ea580c" />
  </>
));

/** Cassandra Executor: scylla-based CQL driver for distributed wide-column queries, keyspaces, and eventual consistency verification. */
export const ProtocolCassandraIcon = createAtlasuriIcon("ProtocolCassandraIcon", () => (
  <>
    <circle cx="12" cy="12" r="7.5" fill="currentColor" fillOpacity="0.08" />
    <circle cx="12" cy="4.5" r="2" stroke="#ea580c" />
    <circle cx="18.5" cy="15.75" r="2" />
    <circle cx="5.5" cy="15.75" r="2" />
    <circle cx="12" cy="12" r="2" stroke="#ea580c" />
    <line x1="12" y1="6.5" x2="12" y2="10" />
  </>
));

/** Kafka / EventHub: Pure-Rust rskafka executor for partition-aware topic publishing, event consumption, and message validation. */
export const ProtocolKafkaIcon = createAtlasuriIcon("ProtocolKafkaIcon", () => (
  <>
    <circle cx="6" cy="12" r="2.5" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <circle cx="17.5" cy="5.5" r="2" fill="currentColor" fillOpacity="0.08" />
    <circle cx="17.5" cy="12" r="2" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <circle cx="17.5" cy="18.5" r="2" fill="currentColor" fillOpacity="0.08" />
    <path d="M8.3 10.8L15.7 6.6" />
    <line x1="8.5" y1="12" x2="15.5" y2="12" stroke="#ea580c" />
    <path d="M8.3 13.2l7.4 4.2" />
  </>
));

/** Rhai Script Engine: Embedded sandboxed Rust-native scripting engine compiling directly to AST with bidirectional VuContext access. */
export const ProtocolRhaiIcon = createAtlasuriIcon("ProtocolRhaiIcon", () => (
  <>
    <rect x="3" y="4" width="18" height="16" rx="2.5" fill="currentColor" fillOpacity="0.08" />
    <polyline points="7.5 9.5 10.5 12 7.5 14.5" stroke="#ea580c" />
    <line x1="12.5" y1="14.5" x2="16.5" y2="14.5" stroke="#ea580c" />
    <path d="M15 7.5l-1.5 2.5h2l-1.5 2" />
  </>
));

/** gRPC Stream: High-throughput bidirectional protobuf RPC orchestration planned within atlasuri's protocol-agnostic runner. */
export const ProtocolGrpcIcon = createAtlasuriIcon("ProtocolGrpcIcon", () => (
  <>
    <rect x="3" y="6.5" width="5" height="11" rx="1" fill="currentColor" fillOpacity="0.08" />
    <rect x="16" y="6.5" width="5" height="11" rx="1" fill="currentColor" fillOpacity="0.08" />
    <path d="M8 9.5h8" stroke="#ea580c" />
    <polyline points="13.5 7.5 16 9.5 13.5 11.5" stroke="#ea580c" />
    <path d="M16 14.5H8" />
    <polyline points="10.5 12.5 8 14.5 10.5 16.5" />
  </>
));

/** CDC Pipeline Track: Change Data Capture verification tracking database writes propagating into downstream event streams and read models. */
export const ProtocolCdcIcon = createAtlasuriIcon("ProtocolCdcIcon", () => (
  <>
    <ellipse cx="6.5" cy="7" rx="3.5" ry="1.75" fill="currentColor" fillOpacity="0.08" />
    <path d="M3 7v10c0 .97 1.57 1.75 3.5 1.75S10 17.97 10 17V7" />
    <path d="M10 12h6.5" stroke="#ea580c" />
    <polyline points="14 9.5 16.5 12 14 14.5" stroke="#ea580c" />
    <rect x="17.5" y="6" width="3.5" height="12" rx="1" fill="currentColor" fillOpacity="0.08" />
  </>
));

/** Control Flow DAG: Directed graph of stateful, protocol-agnostic execution tasks supporting non-linear dependencies and branching. */
export const ControlFlowDagIcon = createAtlasuriIcon("ControlFlowDagIcon", () => (
  <>
    <rect x="3" y="9.5" width="4.5" height="5" rx="1" fill="currentColor" fillOpacity="0.08" />
    <rect x="11" y="4" width="4.5" height="4.5" rx="1" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <rect x="11" y="15.5" width="4.5" height="4.5" rx="1" fill="currentColor" fillOpacity="0.08" />
    <rect x="18" y="9.5" width="3.5" height="5" rx="1" fill="currentColor" fillOpacity="0.08" />
    <path d="M7.5 11L11 6.5" stroke="#ea580c" />
    <path d="M7.5 13L11 17.5" />
    <path d="M15.5 6.5L18 11" stroke="#ea580c" />
    <path d="M15.5 17.5L18 13" />
  </>
));

/** Temporal Within: First-class temporal assertion (within: 5s) that polls a step repeatedly until conditions converge or deadline expires. */
export const TemporalWithinIcon = createAtlasuriIcon("TemporalWithinIcon", () => (
  <>
    <path d="M20 12a8 8 0 1 1-2.34-5.66" />
    <polyline points="20 3.5 20 7.5 16 7.5" stroke="#ea580c" />
    <polyline points="12 7.5 12 12 15 13.8" stroke="#ea580c" />
  </>
));

/** on_success Branch: Causal control flow transition routing execution to a named target step when validation succeeds. */
export const BranchOnSuccessIcon = createAtlasuriIcon("BranchOnSuccessIcon", () => (
  <>
    <circle cx="5.5" cy="12" r="2.25" fill="currentColor" fillOpacity="0.08" />
    <path d="M7.75 12h4.25a3 3 0 0 0 3-3V7.5h4.5" stroke="#ea580c" />
    <polyline points="17.5 5.5 19.5 7.5 17.5 9.5" stroke="#ea580c" />
    <path d="M10.5 12a3 3 0 0 1 3 3v1.5h4" />
    <polyline points="15.5 14.5 17.5 16.5 15.5 18.5" />
  </>
));

/** on_failure Recovery: First-class failure routing executing dedicated recovery, alerting, or compensation steps when a check fails. */
export const BranchOnFailureIcon = createAtlasuriIcon("BranchOnFailureIcon", () => (
  <>
    <circle cx="5.5" cy="12" r="2.25" fill="currentColor" fillOpacity="0.08" />
    <path d="M7.75 12H12a3 3 0 0 1 3 3v1.5h4.5" stroke="#ea580c" />
    <polyline points="17.5 14.5 19.5 16.5 17.5 18.5" stroke="#ea580c" />
    <path d="M10.5 12a3 3 0 0 0 3-3V7.5h2" />
    <line x1="17" y1="6" x2="20" y2="9" stroke="#ea580c" />
    <line x1="20" y1="6" x2="17" y2="9" stroke="#ea580c" />
  </>
));

/** Loop Semantics: Fixed count loops (count: 5), collection iteration (over/from), and dynamic count resolution from VuContext. */
export const LoopIteratorIcon = createAtlasuriIcon("LoopIteratorIcon", () => (
  <>
    <path d="M17 4.5l2.5 2.5L17 9.5" stroke="#ea580c" />
    <path d="M4.5 11.5V9.5A2.5 2.5 0 0 1 7 7h12.5" stroke="#ea580c" />
    <path d="M7 19.5L4.5 17 7 14.5" />
    <path d="M19.5 12.5v2A2.5 2.5 0 0 1 17 17H4.5" />
    <circle cx="12" cy="12" r="1.5" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
  </>
));

/** Async Background: Non-blocking step declaration (async: true) spawning concurrent background Tokio execution alongside main flow. */
export const AsyncBackgroundIcon = createAtlasuriIcon("AsyncBackgroundIcon", () => (
  <>
    <path d="M4 6h14.5" />
    <polyline points="16 3.5 18.5 6 16 8.5" />
    <path d="M7 6v5.5a3 3 0 0 0 3 3h8.5" stroke="#ea580c" />
    <polyline points="16 12 18.5 14.5 16 17" stroke="#ea580c" />
    <line x1="11" y1="19.5" x2="18.5" y2="19.5" />
  </>
));

/** wait_for Barrier: Explicit dependency synchronization barrier pausing downstream execution until listed async tasks complete. */
export const WaitForSyncIcon = createAtlasuriIcon("WaitForSyncIcon", () => (
  <>
    <path d="M4 6h6.5a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H4" />
    <line x1="4" y1="12" x2="12.5" y2="12" />
    <line x1="15" y1="4.5" x2="15" y2="19.5" stroke="#ea580c" />
    <line x1="15" y1="12" x2="20.5" y2="12" stroke="#ea580c" />
    <polyline points="18.5 9.5 21 12 18.5 14.5" stroke="#ea580c" />
  </>
));

/** Execution Timeout: Hard tokio::time::timeout guardrail wrapping individual steps or capping global run duration. */
export const StepTimeoutIcon = createAtlasuriIcon("StepTimeoutIcon", () => (
  <>
    <line x1="6.5" y1="3.5" x2="17.5" y2="3.5" />
    <line x1="6.5" y1="20.5" x2="17.5" y2="20.5" />
    <path d="M8 3.5v3.2a4 4 0 0 0 1.6 3.2L12 12l2.4-2.1A4 4 0 0 0 16 6.7V3.5" fill="currentColor" fillOpacity="0.08" />
    <path d="M8 20.5v-3.2a4 4 0 0 1 1.6-3.2L12 12l2.4 2.1a4 4 0 0 1 1.6 3.2v3.2" />
    <line x1="18.5" y1="12" x2="21" y2="12" stroke="#ea580c" />
    <line x1="3" y1="12" x2="5.5" y2="12" stroke="#ea580c" />
  </>
));

/** Chaos Injection: Declarative chaos engineering embedded directly inside YAML DSL to inject faults and test hypothesis boundaries. */
export const ChaosInjectionIcon = createAtlasuriIcon("ChaosInjectionIcon", () => (
  <>
    <polygon points="13 2.5 5 13 11.5 13 10.5 21.5 19 10.5 12.5 10.5 13 2.5" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
  </>
));

/** Probabilistic Error Rate: Configurable probabilistic failure injection (e.g. error_rate: 0.1 returning 503) to stress retry recovery paths. */
export const ErrorRateIcon = createAtlasuriIcon("ErrorRateIcon", () => (
  <>
    <path d="M20.2 14.5A8.5 8.5 0 1 1 9.5 3.8" fill="currentColor" fillOpacity="0.08" />
    <path d="M12 12V3.5A8.5 8.5 0 0 1 20.5 12H12z" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <line x1="12" y1="12" x2="12" y2="12" />
  </>
));

/** Simulated Latency: Injected fixed or jittered network delay (latency.fixed: 200ms) for boundary discovery and SLA stress tests. */
export const LatencyDelayIcon = createAtlasuriIcon("LatencyDelayIcon", () => (
  <>
    <path d="M3 12h3.5l2-5 2.5 10 2-5h1.5" />
    <line x1="16.5" y1="12" x2="18" y2="12" stroke="#ea580c" />
    <line x1="19.5" y1="12" x2="21" y2="12" stroke="#ea580c" />
    <path d="M15 7.5v9" stroke="#ea580c" />
    <path d="M21 7.5v9" stroke="#ea580c" />
  </>
));

/** Mock Simulator (:8081): Built-in mock HTTP simulator server on port 8081 enabling zero-dependency isolated scenario testing. */
export const MockSimulatorIcon = createAtlasuriIcon("MockSimulatorIcon", () => (
  <>
    <rect x="3.5" y="4.5" width="17" height="15" rx="2" fill="currentColor" fillOpacity="0.08" />
    <line x1="3.5" y1="9" x2="20.5" y2="9" />
    <circle cx="6.5" cy="6.75" r="0.6" />
    <circle cx="9" cy="6.75" r="0.6" />
    <path d="M8 14.2c1.2-1.8 2.8-1.8 4 0s2.8 1.8 4 0" stroke="#ea580c" />
  </>
));

/** Mock Strategy Mode: Global or step-level mock override switchboard controlling auto, disabled, or required mock execution. */
export const MockStrategyIcon = createAtlasuriIcon("MockStrategyIcon", () => (
  <>
    <rect x="3" y="5" width="18" height="6" rx="3" fill="currentColor" fillOpacity="0.08" />
    <circle cx="18" cy="8" r="1.75" stroke="#ea580c" />
    <rect x="3" y="13.5" width="18" height="6" rx="3" />
    <circle cx="6" cy="16.5" r="1.75" />
  </>
));

/** Resilience Validation: Verifies that retry logic, circuit breakers, and on_failure recovery flows succeed under active chaos. */
export const ResilienceCheckIcon = createAtlasuriIcon("ResilienceCheckIcon", () => (
  <>
    <path d="M12 2.75l7.5 3.2v5.8c0 4.6-3.1 8.4-7.5 9.75-4.4-1.35-7.5-5.15-7.5-9.75v-5.8L12 2.75z" fill="currentColor" fillOpacity="0.08" />
    <polyline points="8.75 12.2 11 14.4 15.5 9.8" stroke="#ea580c" />
  </>
));

/** Agent Closed Loop: Autonomous write -> submit -> telemetry -> diagnose -> fix verification loop closing the gap for AI coding agents. */
export const AgentClosedLoopIcon = createAtlasuriIcon("AgentClosedLoopIcon", () => (
  <>
    <path d="M4.5 12a7.5 7.5 0 0 1 13.2-4.8" stroke="#ea580c" />
    <polyline points="17.7 4 17.7 7.2 14.5 7.2" stroke="#ea580c" />
    <path d="M19.5 12a7.5 7.5 0 0 1-13.2 4.8" />
    <polyline points="6.3 20 6.3 16.8 9.5 16.8" />
    <rect x="9.5" y="9.5" width="5" height="5" rx="1" fill="currentColor" fillOpacity="0.08" />
  </>
));

/** AI Coding Agent: First-class autonomous user persona generating YAML test plans, querying results, and patching distributed systems. */
export const AiAgentIcon = createAtlasuriIcon("AiAgentIcon", () => (
  <>
    <rect x="4.5" y="6.5" width="15" height="12" rx="2.5" fill="currentColor" fillOpacity="0.08" />
    <line x1="12" y1="3" x2="12" y2="6.5" stroke="#ea580c" />
    <circle cx="12" cy="2.75" r="0.9" stroke="#ea580c" />
    <circle cx="9.25" cy="12" r="1.2" stroke="#ea580c" />
    <circle cx="14.75" cy="12" r="1.2" stroke="#ea580c" />
    <line x1="9.5" y1="15.5" x2="14.5" y2="15.5" />
    <line x1="2.5" y1="11" x2="4.5" y2="11" />
    <line x1="19.5" y1="11" x2="21.5" y2="11" />
  </>
));

/** Context Snapshot Diff: Structured comparison of context_before and context_after variable snapshots for deterministic root-cause analysis. */
export const ContextDiffIcon = createAtlasuriIcon("ContextDiffIcon", () => (
  <>
    <rect x="3" y="4" width="7.5" height="16" rx="1.5" fill="currentColor" fillOpacity="0.08" />
    <rect x="13.5" y="4" width="7.5" height="16" rx="1.5" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <line x1="5.5" y1="9" x2="8" y2="9" />
    <line x1="5.5" y1="12.5" x2="8" y2="12.5" />
    <line x1="16" y1="9" x2="18.5" y2="9" stroke="#ea580c" />
    <line x1="17.25" y1="7.75" x2="17.25" y2="10.25" stroke="#ea580c" />
    <line x1="16" y1="14" x2="18.5" y2="14" />
  </>
));

/** Machine-Readable I/O: Programmatic contract pairing declarative YAML plans in with structured, causally-rich JSON telemetry out. */
export const MachineIoIcon = createAtlasuriIcon("MachineIoIcon", () => (
  <>
    <path d="M4 7h6" />
    <path d="M4 11h4.5" />
    <path d="M4 15h6" />
    <path d="M10.5 11h4" stroke="#ea580c" />
    <polyline points="12.5 9 14.5 11 12.5 13" stroke="#ea580c" />
    <path d="M17.5 6.5c-1 0-1.5.6-1.5 1.6v1.6c0 .7-.4 1.1-1 1.3.6.2 1 .6 1 1.3v1.6c0 1 .5 1.6 1.5 1.6" stroke="#ea580c" />
    <path d="M19 6.5c1 0 1.5.6 1.5 1.6v1.6c0 .7.4 1.1 1 1.3-.6.2-1 .6-1 1.3v1.6c0 1-.5 1.6-1.5 1.6" />
  </>
));

/** MCP Integration: Model Context Protocol server bridge exposing atlasuri test submission and failure diagnostics directly to AI IDEs. */
export const McpToolingIcon = createAtlasuriIcon("McpToolingIcon", () => (
  <>
    <path d="M9 4v4" stroke="#ea580c" />
    <path d="M15 4v4" stroke="#ea580c" />
    <path d="M6.5 8h11v3.5a5.5 5.5 0 0 1-11 0V8z" fill="currentColor" fillOpacity="0.08" />
    <line x1="12" y1="17" x2="12" y2="21" />
    <circle cx="12" cy="11.5" r="1.25" stroke="#ea580c" />
  </>
));

/** Causal Insight Engine: Automated failure analysis correlating multi-step latency spikes, 503 cascades, and root-cause code locations. */
export const InsightEngineIcon = createAtlasuriIcon("InsightEngineIcon", () => (
  <>
    <circle cx="10.5" cy="10.5" r="6.5" fill="currentColor" fillOpacity="0.08" />
    <line x1="15.2" y1="15.2" x2="20.5" y2="20.5" />
    <polyline points="7.5 11.5 9.5 9.5 11 11 13.5 8.5" stroke="#ea580c" />
  </>
));

/** Step Telemetry Trace: Per-step execution record capturing latency_ms, status, retry_attempt, UTC timestamp, and context transitions. */
export const StepTelemetryIcon = createAtlasuriIcon("StepTelemetryIcon", () => (
  <>
    <line x1="4" y1="4" x2="4" y2="20" />
    <rect x="6.5" y="5.5" width="7.5" height="3" rx="1" fill="currentColor" fillOpacity="0.08" />
    <rect x="10" y="10.5" width="9.5" height="3" rx="1" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <rect x="13.5" y="15.5" width="6.5" height="3" rx="1" fill="currentColor" fillOpacity="0.08" />
  </>
));

/** Latency Percentiles: Distribution histogram tracking min, mean, p50, p90, p95, and p99 response latency across protocols. */
export const LatencyPercentileIcon = createAtlasuriIcon("LatencyPercentileIcon", () => (
  <>
    <path d="M3.5 19.5h17" />
    <path d="M4.5 19.5c2.2 0 3.2-11.5 5.8-11.5 2.4 0 3.5 7 6.2 9.5 1.1 1 2.2 2 3.5 2" fill="currentColor" fillOpacity="0.08" />
    <line x1="14.5" y1="5.5" x2="14.5" y2="19.5" stroke="#ea580c" />
    <circle cx="14.5" cy="14.5" r="1.5" stroke="#ea580c" />
  </>
));

/** Throughput (RPS): Requests-per-second throughput meter aggregated per protocol executor and virtual user pool. */
export const ThroughputRpsIcon = createAtlasuriIcon("ThroughputRpsIcon", () => (
  <>
    <path d="M4.5 17.5a8.5 8.5 0 1 1 15 0" fill="currentColor" fillOpacity="0.08" />
    <line x1="12" y1="15" x2="16.5" y2="9.5" stroke="#ea580c" />
    <circle cx="12" cy="15" r="1.75" stroke="#ea580c" />
    <line x1="4.5" y1="17.5" x2="19.5" y2="17.5" />
  </>
));

/** VU Ramp-Up Profile: Configurable gradual virtual user scaling patterns stepping load up smoothly across test stages. */
export const RampUpLoadIcon = createAtlasuriIcon("RampUpLoadIcon", () => (
  <>
    <polyline points="3.5 19.5 3.5 4.5" />
    <polyline points="3.5 19.5 20.5 19.5" />
    <polyline points="5 18 8.5 14 12.5 14 16 7.5 20 7.5" stroke="#ea580c" />
    <circle cx="8.5" cy="14" r="1.2" stroke="#ea580c" />
    <circle cx="16" cy="7.5" r="1.2" stroke="#ea580c" />
  </>
));

/** track_metric Counter: Custom domain business metric collection and aggregation declared directly inside scenario steps. */
export const TrackMetricIcon = createAtlasuriIcon("TrackMetricIcon", () => (
  <>
    <rect x="4" y="13.5" width="3.5" height="6.5" rx="0.8" fill="currentColor" fillOpacity="0.08" />
    <rect x="10.25" y="9.5" width="3.5" height="10.5" rx="0.8" fill="currentColor" fillOpacity="0.08" />
    <rect x="16.5" y="5" width="3.5" height="15" rx="0.8" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <polyline points="5 9 10 5.5 14.5 7.5 19 3.5" stroke="#ea580c" />
  </>
));

/** Prometheus Export: Real-time telemetry push and scrape integration for Prometheus and Grafana observability stacks. */
export const PrometheusExportIcon = createAtlasuriIcon("PrometheusExportIcon", () => (
  <>
    <path d="M12 3.5c2.2 2.4 3.5 4.6 3.5 7a3.5 3.5 0 0 1-7 0c0-1.6.7-3 1.7-4.5.3 1.1 1 1.8 1.8 2-.2-1.7.2-3.2 0-4.5z" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <line x1="6.5" y1="17.5" x2="17.5" y2="17.5" />
    <line x1="8.5" y1="20.5" x2="15.5" y2="20.5" />
  </>
));

/** Validation Assertion: Boolean rule evaluation for step validate: blocks and global end-of-run quality gates. */
export const StatusVerifyIcon = createAtlasuriIcon("StatusVerifyIcon", () => (
  <>
    <path d="M7 4.5H5a1.5 1.5 0 0 0-1.5 1.5v12A1.5 1.5 0 0 0 5 19.5h2" />
    <path d="M17 4.5h2a1.5 1.5 0 0 1 1.5 1.5v12a1.5 1.5 0 0 1-1.5 1.5h-2" />
    <polyline points="8.5 12.2 11 14.7 15.8 9.5" stroke="#ea580c" />
  </>
));

/** Admin REST API (:8080): High-performance Actix-web REST server exposing /api/v1/tests/run, run listings, status, and step results. */
export const AdminApiIcon = createAtlasuriIcon("AdminApiIcon", () => (
  <>
    <rect x="3.5" y="4.5" width="17" height="15" rx="2" fill="currentColor" fillOpacity="0.08" />
    <polyline points="8.5 9.5 6.5 12 8.5 14.5" stroke="#ea580c" />
    <polyline points="15.5 9.5 17.5 12 15.5 14.5" stroke="#ea580c" />
    <line x1="13" y1="8.5" x2="11" y2="15.5" />
  </>
));

/** atlasuri-client CLI: Clap-powered command-line tool for submitting YAML plans, inspecting run status, and listing executions. */
export const AtlasuriCliIcon = createAtlasuriIcon("AtlasuriCliIcon", () => (
  <>
    <rect x="3" y="4.5" width="18" height="15" rx="2" fill="currentColor" fillOpacity="0.08" />
    <polyline points="7 9.5 10 12 7 14.5" stroke="#ea580c" />
    <line x1="12" y1="14.5" x2="16.5" y2="14.5" stroke="#ea580c" />
  </>
));

/** Distributed Workers: Manager-worker cluster architecture scaling multi-machine load generation across nodes. */
export const DistributedWorkersIcon = createAtlasuriIcon("DistributedWorkersIcon", () => (
  <>
    <rect x="9" y="3.5" width="6" height="4.5" rx="1" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <rect x="3" y="15.5" width="5" height="4.5" rx="1" fill="currentColor" fillOpacity="0.08" />
    <rect x="9.5" y="15.5" width="5" height="4.5" rx="1" fill="currentColor" fillOpacity="0.08" />
    <rect x="16" y="15.5" width="5" height="4.5" rx="1" fill="currentColor" fillOpacity="0.08" />
    <path d="M12 8v3.5M5.5 15.5v-4h13v4M12 11.5v4" />
  </>
));

/** Subflow Module: Reusable composable test fragments with typed inputs, outputs, and inheritance overrides. */
export const SubflowModuleIcon = createAtlasuriIcon("SubflowModuleIcon", () => (
  <>
    <rect x="6.5" y="5" width="11" height="14" rx="2" fill="currentColor" fillOpacity="0.08" />
    <line x1="3" y1="9.5" x2="6.5" y2="9.5" stroke="#ea580c" />
    <line x1="3" y1="14.5" x2="6.5" y2="14.5" />
    <line x1="17.5" y1="12" x2="21" y2="12" stroke="#ea580c" />
    <path d="M10 9.5h4M10 12h4M10 14.5h2.5" />
  </>
));

/** Rust Trait Plugin: Rust trait and WASM extension interface for custom protocols, validators, and synthetic data generators. */
export const PluginTraitIcon = createAtlasuriIcon("PluginTraitIcon", () => (
  <>
    <path d="M10 4.5a2 2 0 1 1 4 0H18a1.5 1.5 0 0 1 1.5 1.5v4a2 2 0 1 1 0 4v4a1.5 1.5 0 0 1-1.5 1.5H6A1.5 1.5 0 0 1 4.5 18v-4a2 2 0 1 0 0-4V6A1.5 1.5 0 0 1 6 4.5h4z" fill="currentColor" fillOpacity="0.08" />
    <circle cx="12" cy="12" r="2" stroke="#ea580c" />
  </>
));

/** Scheduled Mode (CRON): CRON-based recurring execution schedules for continuous synthetic validation and SLA monitoring. */
export const ScheduledCronIcon = createAtlasuriIcon("ScheduledCronIcon", () => (
  <>
    <rect x="3.5" y="5" width="15" height="14" rx="2" fill="currentColor" fillOpacity="0.08" />
    <line x1="7.5" y1="3" x2="7.5" y2="6.5" />
    <line x1="14.5" y1="3" x2="14.5" y2="6.5" />
    <line x1="3.5" y1="9.5" x2="18.5" y2="9.5" />
    <circle cx="16.5" cy="16.5" r="4" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
    <polyline points="16.5 14.7 16.5 16.5 17.8 17.3" stroke="#ea580c" />
  </>
));

/** Traffic Replay Mode: Capture and replay production traffic streams at configurable speed multipliers for realistic validation. */
export const ReplayTrafficIcon = createAtlasuriIcon("ReplayTrafficIcon", () => (
  <>
    <path d="M4.5 12a7.5 7.5 0 1 0 2.2-5.3L4 9.5" />
    <polyline points="4 4.5 4 9.5 9 9.5" />
    <polygon points="10.5 9 16 12 10.5 15 10.5 9" stroke="#ea580c" fill="#ea580c" fillOpacity="0.14" />
  </>
));

export const ATLASURI_ICON_MAP = {
  "atlasuri-mark": AtlasuriMarkIcon,
  "yaml-dsl": YamlDslIcon,
  "execution-compiler": ExecutionCompilerIcon,
  "run-manager": RunManagerIcon,
  "vu-worker": VuWorkerIcon,
  "vu-context": VuContextIcon,
  "sled-storage": SledStorageIcon,
  "protocol-http": ProtocolHttpIcon,
  "protocol-postgres": ProtocolPostgresIcon,
  "protocol-cassandra": ProtocolCassandraIcon,
  "protocol-kafka": ProtocolKafkaIcon,
  "protocol-rhai": ProtocolRhaiIcon,
  "protocol-grpc": ProtocolGrpcIcon,
  "protocol-cdc": ProtocolCdcIcon,
  "control-flow-dag": ControlFlowDagIcon,
  "temporal-within": TemporalWithinIcon,
  "branch-on-success": BranchOnSuccessIcon,
  "branch-on-failure": BranchOnFailureIcon,
  "loop-iterator": LoopIteratorIcon,
  "async-background": AsyncBackgroundIcon,
  "wait-for-sync": WaitForSyncIcon,
  "step-timeout": StepTimeoutIcon,
  "chaos-injection": ChaosInjectionIcon,
  "error-rate": ErrorRateIcon,
  "latency-delay": LatencyDelayIcon,
  "mock-simulator": MockSimulatorIcon,
  "mock-strategy": MockStrategyIcon,
  "resilience-check": ResilienceCheckIcon,
  "agent-closed-loop": AgentClosedLoopIcon,
  "ai-agent": AiAgentIcon,
  "context-diff": ContextDiffIcon,
  "machine-io": MachineIoIcon,
  "mcp-tooling": McpToolingIcon,
  "insight-engine": InsightEngineIcon,
  "step-telemetry": StepTelemetryIcon,
  "latency-percentile": LatencyPercentileIcon,
  "throughput-rps": ThroughputRpsIcon,
  "ramp-up-load": RampUpLoadIcon,
  "track-metric": TrackMetricIcon,
  "prometheus-export": PrometheusExportIcon,
  "status-verify": StatusVerifyIcon,
  "admin-api": AdminApiIcon,
  "atlasuri-client-cli": AtlasuriCliIcon,
  "distributed-workers": DistributedWorkersIcon,
  "subflow-module": SubflowModuleIcon,
  "plugin-trait": PluginTraitIcon,
  "scheduled-cron": ScheduledCronIcon,
  "replay-traffic": ReplayTrafficIcon,
} as const;

export type AtlasuriIconSlug = keyof typeof ATLASURI_ICON_MAP;
