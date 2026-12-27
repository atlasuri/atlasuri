use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

fn default_env() -> String {
    "default".to_string()
}

fn default_timeout_ms() -> u64 {
    60_000
}

fn default_step_timeout_ms() -> u64 {
    10_000
}

fn default_trace_mode() -> String {
    "full".to_string()
}

fn default_fail_on_http_error() -> bool {
    true
}

/// Strategy used to stagger virtual user startup across the ramp-up window.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RampUpStrategy {
    Linear,
    Step,
    NormalDistribution,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompiledIterations {
    Fixed(u64),
    UntilEof,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CompiledCircuitBreaker {
    pub enabled: bool,
    pub window_ms: u64,
    pub min_samples: usize,
    pub failure_rate_threshold: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_failures: Option<usize>,
}

/// Compiled ramp-up schedule validated from `config.ramp_up`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct CompiledRampUp {
    pub strategy: RampUpStrategy,
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps: Option<u32>,
}

/// Strategy used by the closed-loop adaptive load controller.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AdaptiveStrategy {
    Breakpoint,
}

impl AdaptiveStrategy {
    /// Returns the canonical wire string for this strategy.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Breakpoint => "breakpoint",
        }
    }
}

/// Functional test shard failover policy under `config.resilience.functional_retry_policy`.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum FunctionalRetryPolicy {
    #[default]
    SafeReplay,
    FailFast,
}

/// Queue scheduling priority lane under `config.resilience.priority`.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[serde(rename_all = "snake_case")]
pub enum RunPriority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
}

impl RunPriority {
    /// Returns the canonical wire string for this priority lane.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Compiled distributed failover and elastic rebalancing configuration from `config.resilience`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct CompiledResilienceConfig {
    pub failover_enabled: bool,
    pub max_shard_reassignments: u32,
    pub requeue_grace_timeout_ms: u64,
    pub functional_retry_policy: FunctionalRetryPolicy,
    pub rebalance_on_worker_join: bool,
    pub rebalance_cooldown_ms: u64,
    pub drain_timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_pool: Option<String>,
    #[serde(default)]
    pub priority: RunPriority,
}

impl Default for CompiledResilienceConfig {
    fn default() -> Self {
        Self {
            failover_enabled: true,
            max_shard_reassignments: 2,
            requeue_grace_timeout_ms: 30_000,
            functional_retry_policy: FunctionalRetryPolicy::SafeReplay,
            rebalance_on_worker_join: true,
            rebalance_cooldown_ms: 10_000,
            drain_timeout_ms: 15_000,
            worker_pool: None,
            priority: RunPriority::Normal,
        }
    }
}

/// Compiled SLO thresholds and client CPU cap for closed-loop adaptive load.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CompiledAdaptiveSlo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_p99_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_error_rate: Option<f64>,
    pub max_client_cpu: f64,
}

/// Compiled adaptive load control configuration validated from `config.adaptive`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CompiledAdaptiveConfig {
    pub strategy: AdaptiveStrategy,
    pub initial_vus: u32,
    pub step_vus: u32,
    pub min_step_vus: u32,
    pub backoff_factor: f64,
    pub evaluation_interval_ms: u64,
    pub settle_window_ms: u64,
    pub min_window_samples: usize,
    pub confirm_breaches: u32,
    pub stop_on_breakpoint: bool,
    pub slo: CompiledAdaptiveSlo,
}

/// The overall execution plan for a given TestPlan
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExecutionPlan {
    pub run_id: String,
    pub namespace: String,
    pub config: ExecutionConfig,
    #[serde(default)]
    pub data_sources: Vec<crate::dsl::dsl_parser::DataSource>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub initial_variables: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub plan_variables: HashMap<String, serde_json::Value>,
    pub tasks: Vec<ExecutionTask>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub arm_actions: HashMap<String, Vec<ArmAction>>,
    #[serde(default)]
    pub skip_observe: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<PlanWarning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation: Option<crate::dsl::dsl_parser::ValidationBlock>,
    #[serde(default)]
    pub rng_seed: u64,
    pub metadata: PlanMetadata,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct PlanWarning {
    pub code: String,
    pub step: String,
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExecutionConfig {
    #[serde(default = "default_env")]
    pub env: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_profile: Option<String>,
    pub virtual_users: u32,
    #[serde(default = "default_timeout_ms", alias = "duration_ms")]
    pub timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iterations: Option<CompiledIterations>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CompiledCircuitBreaker>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ramp_up: Option<CompiledRampUp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adaptive: Option<CompiledAdaptiveConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resilience: Option<CompiledResilienceConfig>,
    #[serde(default = "default_step_timeout_ms")]
    pub step_timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub think_time: Option<String>,
    pub mock_strategy: String,
    #[serde(default = "default_trace_mode")]
    pub trace_mode: String,
    #[serde(default = "default_fail_on_http_error")]
    pub fail_on_http_error: bool,
    #[serde(default)]
    pub isolated_client: bool,
    #[serde(default)]
    pub strict_variables: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc: Option<crate::dsl::dsl_parser::GrpcDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ldap: Option<crate::dsl::dsl_parser::LdapDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arrow_flight: Option<crate::dsl::dsl_parser::FlightDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cosmos: Option<crate::dsl::dsl_parser::CosmosDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub solr: Option<crate::dsl::dsl_parser::SolrDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub postgres: Option<crate::dsl::dsl_parser::PostgresDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cassandra: Option<crate::dsl::dsl_parser::CassandraDefaults>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PlanMetadata {
    pub submitted_at: DateTime<Utc>,
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed_from_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<String>,
}

/// Indexed by trigger name so nested loop and parallel tasks use the same actions.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ArmAction {
    pub observers: Vec<String>,
    pub connection: Option<String>,
    pub endpoint: Option<String>,
    pub tls_profile: Option<String>,
    pub topic: String,
    pub partitions: Option<Vec<i32>>,
}

/// A single execution unit within the plan (a flattened DAG node)
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExecutionTask {
    pub task_id: String,
    pub step_name: String,
    pub dependencies: Vec<String>,
    // The raw DSL step to execute
    pub step_definition: crate::dsl::dsl_parser::Step,
}

/// State of an entire test run
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum RunState {
    Submitted,
    Compiling,
    Pending,
    Queued,
    Running,
    Completed,
    Failed(String),
    Cancelled,
}

/// State of an individual Virtual User instance
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum VuState {
    Spawned,
    Executing(String), // task_id
    WaitingOnDependency,
    Completed,
    Failed { task_id: String, error: String },
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct ValidationResult {
    pub rule: String,
    pub passed: bool,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum ContextChange {
    Added { value: String },
    Modified { before: String, after: String },
    Removed { before: String },
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StepRequestTrace {
    pub protocol: String,
    pub mocked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StepResponseTrace {
    pub status_code: u16,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PollObservedState {
    Value,
    Null,
    Missing,
    NoResponse,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PollTerminationLimit {
    MaxAttempts,
    WithinTimeout,
    MaxAttemptsAndWithinTimeout,
    RunDeadline,
    Cancelled,
}

/// Structured diagnostics captured when a `poll` step times out or exhausts `max_attempts`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct PollTimeoutDiagnostic {
    pub step_name: String,
    pub failed_assertion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_path: Option<String>,
    pub observed_state: PollObservedState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_observed_value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_status_code: Option<u16>,
    pub attempts: u32,
    pub max_attempts: u32,
    pub elapsed_ms: u64,
    pub within_ms: u64,
    pub within: String,
    pub terminated_by: PollTerminationLimit,
}

/// The result of executing a single step
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StepResult {
    pub run_id: String,
    pub vu_id: u32,
    #[serde(default)]
    pub iteration: u64,
    pub task_id: String,
    #[serde(default)]
    pub step_name: String,
    pub retry_attempt: u32,
    pub status: StepStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_diagnostics: Option<PollTimeoutDiagnostic>,
    pub latency_ms: u64,
    pub executed_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<StepRequestTrace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<StepResponseTrace>,
    #[serde(default)]
    pub context_diff: HashMap<String, ContextChange>,
    #[serde(default)]
    pub validations: Vec<ValidationResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracked_metric: Option<TrackedMetricSample>,
    pub context_before: HashMap<String, String>,
    pub context_after: HashMap<String, String>,
}

/// Custom business metric sample captured for a single step execution (§10.2).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct TrackedMetricSample {
    pub name: String,
    pub value: f64,
    pub is_boolean: bool,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub dimensions: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum StepStatus {
    Skipped(String),
    Success,
    Failed(String),
}

/// Process and host resource utilization aggregated over a test run window.
#[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
pub struct ResourceUsageStats {
    pub avg_cpu_pct: f64,
    pub peak_cpu_pct: f64,
    pub avg_rss_mb: f64,
    pub peak_rss_mb: f64,
    pub net_rx_bytes: u64,
    pub net_tx_bytes: u64,
    pub samples: usize,
}

/// Per-Virtual-User lifecycle timing and step pass/fail statistics.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct VuStats {
    pub vu_id: u32,
    pub state: String,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub elapsed_ms: u64,
    pub steps_passed: usize,
    pub steps_failed: usize,
    pub avg_latency_ms: f64,
}

/// Aggregated custom business metric breakdown for one unique dimension set.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CustomMetricDimensionSummary {
    pub dimensions: HashMap<String, String>,
    pub count: usize,
    pub sum: f64,
    pub avg: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
    pub min: f64,
    pub max: f64,
}

/// Run-level aggregate for a custom metric recorded via step `track_metric`.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CustomMetricSummary {
    pub name: String,
    pub is_boolean: bool,
    pub count: usize,
    pub sum: f64,
    pub avg: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
    pub min: f64,
    pub max: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_dimension: Vec<CustomMetricDimensionSummary>,
}

/// End-of-run evaluation outcome for one entry in `validation.business_rules` (§8.2).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct BusinessRuleResult {
    pub name: String,
    pub actual_expr: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_value: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    pub passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Live or terminal progress for one configured data feed.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct DataFeedProgress {
    pub source_name: String,
    pub rows_used: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_remaining: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent_complete: Option<f64>,
    pub exhausted: bool,
}

/// Live or terminal progress across a duration/ramp-up test window.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct DurationProgress {
    pub elapsed_ms: u64,
    pub target_duration_ms: u64,
    pub ramp_up_ms: u64,
    pub steady_state_ms: u64,
    pub remaining_ms: u64,
    pub percent_complete: f64,
}

/// Aggregate Virtual User execution counts for a run.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, Default)]
pub struct VuProgress {
    pub total: u32,
    pub pending: u32,
    pub active: u32,
    pub completed: u32,
    pub failed: u32,
    pub stopped: u32,
    pub cancelled: u32,
    #[serde(default)]
    pub skipped_cb: u32,
    #[serde(default)]
    pub aborted_cb: u32,
}

/// Combined live progress, phase, and ETA for a test run.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct RunProgress {
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overall_percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limiting_factor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<DurationProgress>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_feeds: Vec<DataFeedProgress>,
    pub vus: VuProgress,
}

/// Threshold configuration snapshot captured when a circuit breaker trips.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CircuitBreakerThresholdConfig {
    pub window_ms: u64,
    pub min_samples: usize,
    pub failure_rate_threshold: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_failures: Option<usize>,
}

/// Trip metadata stored on `RunOperationalStats` and `RunSummary` when `SystemFailureCircuitBreaker` trips.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct CircuitBreakerTripInfo {
    pub tripped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tripped_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tripped_vu_id: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_config: Option<CircuitBreakerThresholdConfig>,
    #[serde(default)]
    pub skipped_vu_count: usize,
    #[serde(default)]
    pub aborted_vu_count: usize,
}

/// Run-level lifecycle timestamps, resource telemetry, and per-VU statistics persisted in Sled (`run:<id>:meta`).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct RunOperationalStats {
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub elapsed_ms: u64,
    pub resources: ResourceUsageStats,
    #[serde(default)]
    pub vu_stats: Vec<VuStats>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub business_rules: Vec<BusinessRuleResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed_from_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub resolved_global_variables: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_variable_names: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub step_traces_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerTripInfo>,
}
