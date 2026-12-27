// =============================================================================
// Atlasuri DSL Parser — Comprehensive AST Types
// Covers all features specified in DSL_SPECIFICATION.md
// =============================================================================

use crate::dsl::globals::resolve_yaml_globals;
use crate::dsl::schema_check::{
    find_unknown_module_keys_in_value, find_unknown_test_plan_keys_in_value,
    parse_merged_yaml_value,
};
use crate::profiles::ResolvedVariables;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;

fn deserialize_present_body<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<serde_yaml::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde_yaml::Value::deserialize(deserializer).map(Some)
}

// =============================================================================
// Top-Level: TestPlan
// DSL Spec §2.2 — Top-Level Elements
// =============================================================================

/// The root AST node representing a complete eDSL test document.
///
/// The spec (§2.2) defines `test` as the REQUIRED identifier. We also accept
/// `name` as an alias for backward compatibility, but `test` is canonical.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TestPlan {
    /// The unique identifier for the test suite (§2.2). Primary key.
    #[serde(alias = "name")]
    pub test: String,

    /// Human-readable summary of the test (§2.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,

    /// References to external modules, subflows, or scripts (§2.2, §11.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub imports: Option<Vec<String>>,

    /// Execution configuration (§3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<Config>,

    /// External data definitions (§4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_sources: Option<Vec<DataSource>>,

    /// Custom reusable functions (§9.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub functions: Option<Vec<Function>>,

    /// The execution graph containing test steps (§5). REQUIRED.
    pub scenario: Vec<Step>,

    /// Global business rule assertions evaluated after scenario completion (§8.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub validation: Option<ValidationBlock>,

    /// Result formatting and export destinations (§10.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs: Option<Vec<Output>>,

    /// Metadata and annotations (§2.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,

    /// Base configuration file for inheritance (§11.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,

    /// Extends directive for configuration inheritance (§11.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extends: Option<String>,
}

impl TestPlan {
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = fs::read_to_string(&path)
            .with_context(|| format!("Failed to read file {:?}", path.as_ref()))?;
        Self::from_yaml_str(&content)
    }

    #[hotpath::measure]
    pub fn from_yaml_str(yaml: &str) -> Result<Self> {
        let raw =
            parse_merged_yaml_value(yaml).with_context(|| "Failed to parse YAML test plan")?;
        let unknown = find_unknown_test_plan_keys_in_value(&raw);
        if !unknown.is_empty() {
            let messages: Vec<String> = unknown.iter().map(ToString::to_string).collect();
            bail!("{}", messages.join("; "));
        }
        let plan: TestPlan =
            serde_yaml::from_value(raw).with_context(|| "Failed to parse YAML test plan")?;
        Ok(plan)
    }

    /// Parses a YAML test plan after performing type-preserving AST global variable parameterization.
    #[hotpath::measure]
    pub fn from_yaml_str_with_globals(
        yaml: &str,
        vars: &ResolvedVariables,
        strict_override: Option<bool>,
    ) -> Result<Self> {
        let resolved = resolve_yaml_globals(yaml, vars, strict_override)?;
        let plan: TestPlan = serde_yaml::from_value(resolved).with_context(|| {
            "Failed to deserialize test plan after resolving global variables (check variable types)"
        })?;
        Ok(plan)
    }
}

// =============================================================================
// Metadata (§2.3)
// =============================================================================

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Metadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
}

// =============================================================================
// Config (§3)
// =============================================================================

/// Test execution configuration.
///
/// Controls mode, concurrency, ramp-up strategy, and global timeouts.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Config {
    /// Environment namespace for resolving named profiles (default: `"default"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,

    /// Default named connection profile applied to steps unless overridden.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,

    /// Default named auth profile applied to steps unless overridden.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,

    /// Default named TLS profile applied to steps unless overridden.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls_profile: Option<String>,

    /// Execution mode: realtime (default), replay, scheduled (§3.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,

    /// For replay mode: path to the traffic log file (§3.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,

    /// For replay mode: speed multiplier (§3.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed: Option<f64>,

    /// For scheduled mode: CRON expression (§3.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,

    /// Total test duration (§3.2). E.g., "5m", "30s".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration: Option<String>,

    /// Fixed iteration count per VU (`N >= 1`) or `"until_eof"` exhaustion mode (§3.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iterations: Option<IterationsConfig>,

    /// Moving-window circuit breaker configuration distinguishing system failures from business errors (§3.5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerConfig>,

    /// Maximum number of concurrent Virtual Users (§3.2). Default: 1.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub virtual_users: Option<u32>,

    /// Strategy for spinning up VUs (§3.2). Can be a duration string or object.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ramp_up: Option<RampUp>,

    /// Closed-loop adaptive load control configuration (§3.2). Mutually exclusive with `ramp_up`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adaptive: Option<AdaptiveConfig>,

    /// Optional distributed worker failover and elastic rebalancing configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resilience: Option<ResilienceConfig>,

    /// Maximum allowed time for the entire scenario (§3.3). Default: "1m".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// Default timeout for individual steps (§3.3). Default: "10s".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step_timeout: Option<String>,

    /// Default wait after each executed leaf step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub think_time: Option<String>,

    /// Mock resolution strategy (§3.4): auto, disabled, required.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mock_strategy: Option<String>,

    /// Step payload trace mode: "full", "failures_only", or "off".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_mode: Option<String>,

    /// Whether HTTP status >= 400 fails steps by default when no status assertion is set (default: true).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fail_on_http_error: Option<bool>,

    /// Opt-in per-VU isolated HTTP clients instead of the worker-shared `reqwest::Client` pool (default: false).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolated_client: Option<bool>,

    /// Fail steps cleanly if any `${...}` interpolation expression remains unresolved (default: false).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strict_variables: Option<bool>,

    /// Default settings applied to all `grpc` steps unless overridden on the step (§3.6).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grpc: Option<GrpcDefaults>,

    /// Plan-scoped initial variables seeded into every VU (overridden by replay/data_source/runtime vars).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variables: Option<HashMap<String, serde_yaml::Value>>,

    /// Default settings applied to all `ldap`/`ldaps` steps unless overridden on the step (§3.7).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ldap: Option<LdapDefaults>,

    /// Default settings applied to all `arrow_flight` / `flight_sql` steps unless overridden on the step.
    #[serde(default, alias = "flight_sql", skip_serializing_if = "Option::is_none")]
    pub arrow_flight: Option<FlightDefaults>,

    /// Default settings applied to all `cosmos` / `cosmos_nosql` steps unless overridden on the step.
    #[serde(
        default,
        alias = "cosmos_nosql",
        skip_serializing_if = "Option::is_none"
    )]
    pub cosmos: Option<CosmosDefaults>,

    /// Default settings applied to all `solr` / `solrcloud` steps unless overridden on the step.
    #[serde(default, alias = "solrcloud", skip_serializing_if = "Option::is_none")]
    pub solr: Option<SolrDefaults>,

    /// Default settings applied to all `postgres` / `postgresql` steps unless overridden on the step.
    #[serde(default, alias = "pg", skip_serializing_if = "Option::is_none")]
    pub postgres: Option<PostgresDefaults>,

    /// Default settings applied to all `cassandra` / `cql` steps unless overridden on the step.
    #[serde(default, alias = "cql", skip_serializing_if = "Option::is_none")]
    pub cassandra: Option<CassandraDefaults>,
}

/// Ramp-up strategy (§3.2).
///
/// Can be specified as either:
/// - A simple duration string: `"30s"` (implies linear strategy)
/// - A structured object: `{ strategy: step, duration: 30s, steps: 5 }`
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum RampUp {
    /// Simple duration string implying linear ramp-up.
    Duration(String),
    /// Structured ramp-up with explicit strategy.
    Structured(RampUpConfig),
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct RampUpConfig {
    /// Ramp-up strategy: linear, step, normal_distribution (§3.2).
    pub strategy: String,
    /// Duration over which to ramp up.
    pub duration: String,
    /// Number of steps (for step strategy).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub steps: Option<u32>,
}

/// Iteration control configuration (`config.iterations`, §3.2).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum IterationsConfig {
    /// Execute each VU for a fixed number of iterations (`>= 1`).
    Count(u64),
    /// Named mode (`"until_eof"`).
    Mode(String),
}

/// System-failure moving-window circuit breaker configuration (`config.circuit_breaker`, §3.5).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq)]
pub struct CircuitBreakerConfig {
    /// Enable or disable the circuit breaker explicitly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Moving time window duration (default: `"30s"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
    /// Minimum samples in the active window before evaluating failure rate (default: 10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_samples: Option<usize>,
    /// System failure ratio in `(0.0, 1.0]` inside the window that trips the breaker (default: 0.5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_rate_threshold: Option<f64>,
    /// Optional consecutive system failures across the run that trips immediately (default: 5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_failures: Option<usize>,
}

/// Distributed worker failover and elastic rebalancing settings under `config.resilience`.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct ResilienceConfig {
    /// Reassign shards on worker crash or graceful drain (default: `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failover_enabled: Option<bool>,

    /// Maximum infrastructure failovers per shard before failing the run (`0..=5`, default: `2`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_shard_reassignments: Option<u32>,

    /// Maximum wait when zero healthy workers remain (`5s..=300s`, default: `30s`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requeue_grace_timeout: Option<String>,

    /// Functional test failover policy: `"safe_replay"` (default) or `"fail_fast"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub functional_retry_policy: Option<String>,

    /// Dynamically attach elastic shards when new workers join adaptive/duration runs (default: `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebalance_on_worker_join: Option<bool>,

    /// Minimum interval between elastic rebalances (`5s..=120s`, default: `10s`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebalance_cooldown: Option<String>,

    /// Max wait for in-flight iterations during worker `SIGTERM` drain (`1s..=60s`, default: `15s`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_timeout: Option<String>,

    /// Target worker pool tag value (`pool=<value>`). Omit or `"auto"` for any healthy worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_pool: Option<String>,

    /// Scheduling priority lane: `"high"`, `"normal"`, or `"low"`.
    /// Defaults to `"high"` for single-iteration functional runs, otherwise `"normal"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
}

/// Closed-loop adaptive load configuration (`config.adaptive`, §3.2).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct AdaptiveConfig {
    /// Control strategy: `"breakpoint"` (default). `"target_p99"` and `"target_rps"` are planned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
    /// Starting active Virtual Users (`1..=virtual_users`, default: `min(10, virtual_users)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_vus: Option<u32>,
    /// Initial additive VU increment per healthy window (default: `min(15, virtual_users)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_vus: Option<u32>,
    /// Minimum binary-narrowing step resolution (default: `min(2, step_vus)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_step_vus: Option<u32>,
    /// Multiplicative VU reduction factor on SLO breach (`0.1..=0.9`, default: `0.5`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_factor: Option<f64>,
    /// Control-loop tick cadence (`1s..=60s`, default: `"5s"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluation_interval: Option<String>,
    /// Optional post-scale-up cooldown duration before evaluating SLO (default: `"0s"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_window: Option<String>,
    /// Minimum completed steps in a window before evaluating SLO (default: `20`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_window_samples: Option<usize>,
    /// Consecutive breaches at the same narrow ceiling required to lock breakpoint (default: `2`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_breaches: Option<u32>,
    /// Terminate run cleanly once breakpoint is locked (default: `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_on_breakpoint: Option<bool>,
    /// Service-level objective ceilings and self-bottleneck guardrail.
    pub slo: AdaptiveSloConfig,
}

/// Service-level objective thresholds for closed-loop adaptive load (`config.adaptive.slo`, §3.2).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq)]
pub struct AdaptiveSloConfig {
    /// Optional P99 latency ceiling in milliseconds (`> 0.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_p99_ms: Option<f64>,
    /// Optional unrecovered error rate ceiling (`0.0..=1.0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_error_rate: Option<f64>,
    /// Hard client CPU self-bottleneck cap across workers (`0.1..=0.98`, default: `0.85`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_client_cpu: Option<f64>,
}

/// Headerless CSV column mapping specification (`data_sources[].columns`, §4.2).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum CsvColumns {
    /// Positional column names aligned in file field order (`["id", "email", "tier"]`).
    Ordered(Vec<String>),
    /// Explicit column name -> 0-based CSV field index (`{ id: 0, tier: 2 }`).
    ByName(BTreeMap<String, usize>),
    /// Explicit 0-based CSV field index -> column name (`{ 0: "id", 2: "tier" }`).
    ByIndex(BTreeMap<usize, String>),
}

/// Normalized CSV column mapping produced by [`CsvColumns::resolve_column_specs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedCsvColumns {
    Ordered(Vec<String>),
    Indexed(Vec<(usize, String)>),
}

impl CsvColumns {
    /// Validates and normalizes any column list or name<->index map.
    pub fn resolve_column_specs(&self) -> Result<ResolvedCsvColumns> {
        match self {
            Self::Ordered(cols) => {
                if cols.is_empty() {
                    bail!("Data source 'columns' list must not be empty");
                }
                let mut clean = Vec::with_capacity(cols.len());
                let mut seen = HashSet::with_capacity(cols.len());
                for raw in cols {
                    let name = raw.trim().to_string();
                    if name.is_empty() {
                        bail!("Data source 'columns' must not contain empty column names");
                    }
                    if !seen.insert(name.clone()) {
                        bail!(
                            "Data source 'columns' contains duplicate column name '{}'",
                            name
                        );
                    }
                    clean.push(name);
                }
                Ok(ResolvedCsvColumns::Ordered(clean))
            }
            Self::ByName(map) => {
                if map.is_empty() {
                    bail!("Data source 'columns' mapping must not be empty");
                }
                let mut seen_names = HashSet::with_capacity(map.len());
                let mut seen_indices = HashSet::with_capacity(map.len());
                let mut pairs = Vec::with_capacity(map.len());
                for (raw_name, &idx) in map {
                    let name = raw_name.trim().to_string();
                    if name.is_empty() {
                        bail!("Data source 'columns' must not contain empty column names");
                    }
                    if !seen_names.insert(name.clone()) {
                        bail!(
                            "Data source 'columns' contains duplicate column name '{}'",
                            name
                        );
                    }
                    if !seen_indices.insert(idx) {
                        bail!(
                            "Data source 'columns' maps multiple columns to field index {}",
                            idx
                        );
                    }
                    pairs.push((idx, name));
                }
                pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                Ok(ResolvedCsvColumns::Indexed(pairs))
            }
            Self::ByIndex(map) => {
                if map.is_empty() {
                    bail!("Data source 'columns' mapping must not be empty");
                }
                let mut seen_names = HashSet::with_capacity(map.len());
                let mut pairs = Vec::with_capacity(map.len());
                for (&idx, raw_name) in map {
                    let name = raw_name.trim().to_string();
                    if name.is_empty() {
                        bail!("Data source 'columns' must not contain empty column names");
                    }
                    if !seen_names.insert(name.clone()) {
                        bail!(
                            "Data source 'columns' contains duplicate column name '{}'",
                            name
                        );
                    }
                    pairs.push((idx, name));
                }
                Ok(ResolvedCsvColumns::Indexed(pairs))
            }
        }
    }
}

// =============================================================================
// Data Sources (§4)
// =============================================================================

/// External data source definition (§4.2, §4.3).
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct DataSource {
    /// Unique name for this data source.
    pub name: String,

    /// Feed type: database, csv, json (§4.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,

    /// For faker-based generation (§4.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generator: Option<String>,

    /// URI pointing to the data source (§4.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,

    /// SQL query or similar (§4.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,

    /// File path or `dataset://<id_or_name>` URI for csv/json sources (§4.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,

    /// Whether a CSV feed contains a header row (default: `true`) (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_header: Option<bool>,

    /// Explicit column names or name/index mappings when `has_header: false` (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<CsvColumns>,

    /// Repeat mode for finite feeds: `"forever"` (default) or `"once"` (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat: Option<String>,

    /// How records are handed to VUs: sequential, random, shuffle (§4.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampling: Option<String>,

    /// Whether to cache the data source (§4.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache: Option<bool>,

    /// Optional unique subset size sampled deterministically from the feed (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_size: Option<usize>,

    /// Maximum times each sampled row may be dispatched globally across all VUs/workers (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_uses: Option<u8>,

    /// Batch size claimed per Manager DB lease in distributed runs (default: 5000) (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_batch_size: Option<usize>,

    /// Behavior when `max_uses` is exhausted: `stop_vu` | `fail` (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_exhausted: Option<String>,

    /// Optional deterministic RNG seed override for sampling and shuffling (§4.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,

    /// For faker generator: field definitions (§4.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<HashMap<String, String>>,

    /// Optional maximum row cap when loading streaming feeds such as `arrow_flight`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Optional maximum byte cap when loading streaming feeds such as `arrow_flight`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,

    /// Optional named auth profile override for remote `data_sources` (e.g., `arrow_flight`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,

    /// Optional named TLS profile override for remote `data_sources` (e.g., `arrow_flight`, `cosmos`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_profile: Option<String>,

    /// Optional Cosmos DB database name override for `source: cosmos` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,

    /// Optional Cosmos DB container name override for `source: cosmos` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,

    /// Optional Cosmos DB partition key filter for `source: cosmos` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<serde_yaml::Value>,

    /// Optional Cosmos DB query parameters (`@name: value`) for `source: cosmos` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parameters: Option<HashMap<String, serde_yaml::Value>>,

    /// Optional Apache Solr collection/core override for `source: solr` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,

    /// Optional Apache Solr filter queries (`fq`) for `source: solr` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fq: Option<Vec<String>>,

    /// Optional Apache Solr field list (`fl`) for `source: solr` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fl: Option<Vec<String>>,

    /// Optional Apache Solr sort clause for `source: solr` `cursorMark` paging (default `"id asc"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<String>,

    /// Optional page size (`rows` per `cursorMark` request) for `source: solr` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<usize>,

    /// Optional base Distinguished Name for `source: ldap` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_dn: Option<String>,

    /// Optional search scope (`base`, `onelevel`, `subtree`) for `source: ldap` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,

    /// Optional RFC 4515 filter for `source: ldap` data sources (falls back to `query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,

    /// Optional attribute list to fetch for `source: ldap` data sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attributes: Option<Vec<String>>,
}

// =============================================================================
// Step — The Core Execution Node (§5, §6, §7, §8, §9)
// =============================================================================

#[derive(Debug, Deserialize, Serialize, Clone, Default)]
#[serde(default, deny_unknown_fields)]
pub struct ObserveConfig {
    pub partitions: Option<ObservePartitions>,
    pub format: ObserveFormat,
    #[serde(rename = "match")]
    pub rules: Vec<String>,
    pub min_count: Option<usize>,
    pub max_count: Option<usize>,
    pub absent: bool,
    pub fetch_max_wait: Option<String>,
    pub max_scan_records: Option<usize>,
    pub max_record_bytes: Option<ByteLimit>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum ByteLimit {
    Bytes(usize),
    Size(String),
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum ObservePartitions {
    All(String),
    Selected(Vec<i32>),
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, Default)]
#[serde(rename_all = "lowercase")]
pub enum ObserveFormat {
    #[default]
    Json,
    Text,
    Bytes,
}

/// A single unit of work within a scenario.
///
/// Steps can represent protocol calls, parallel branches, loops,
/// synchronization points, module invocations, or script executions.
/// This struct covers ALL step variants from the spec.
#[derive(Debug, Default, Deserialize, Serialize, Clone)]
pub struct Step {
    /// Step identifier. REQUIRED for all steps.
    pub name: String,

    /// Human-readable description of what this step does.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,

    // --- Protocol Execution Fields (§7) ---
    /// Protocol driver: https, kafka, grpc, database, etc. (§7).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,

    /// URL path or full URL for HTTP steps (§7.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Relative path appended to a named HTTP connection profile's `base_url`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,

    /// Named auth profile override for this step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,

    /// Named TLS profile override for this step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls_profile: Option<String>,

    /// HTTP method: GET, POST, PUT, DELETE, PATCH (§7.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,

    /// HTTP headers (§7.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,

    /// URL query parameters (appended and URL-encoded onto `endpoint`).
    #[serde(alias = "query_params")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<HashMap<String, String>>,

    /// Request payload — flexible to support JSON, XML, etc. (§7.1).
    #[serde(
        default,
        deserialize_with = "deserialize_present_body",
        skip_serializing_if = "Option::is_none"
    )]
    pub body: Option<serde_yaml::Value>,

    /// Expected HTTP status code or list of allowed status codes (overrides default >=400 error check).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_status: Option<ExpectedStatus>,

    /// Require a response payload for this step. Defaults to false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expect_response: Option<bool>,

    /// Step-level override for failing on HTTP status >= 400 when `expected_status` is not set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fail_on_http_error: Option<bool>,

    /// Opt-in per-VU isolated HTTP client and connection pool (default: false; uses worker-shared pool).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolated_client: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe: Option<ObserveConfig>,
    /// Kafka topic name (§7.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,

    /// Kafka message definition (§7.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<serde_yaml::Value>,

    /// Kafka/gRPC mode: e.g., "observe" for CDC consumers (§7.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,

    /// Expected message matching criteria for observe mode (§7.2, §8.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expect: Option<HashMap<String, serde_yaml::Value>>,

    /// Temporal assertion: duration or structured with `since` (§8.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub within: Option<WithinConfig>,

    // --- gRPC Fields (§7.3) ---
    /// Fully qualified gRPC service method (§7.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,

    /// Optional gRPC metadata (headers) (§7.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, String>>,

    /// Path(s) to `.proto` schema files for dynamic gRPC calls (§7.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proto: Option<ProtoFiles>,

    /// Optional include directories for `.proto` imports (§7.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proto_includes: Option<Vec<String>>,

    /// Optional path to a pre-compiled protobuf FileDescriptorSet (`.bin`/`.pb`) (§7.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub descriptor_set: Option<String>,

    /// Optional TLS/mTLS configuration for this gRPC step (§7.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<GrpcTlsConfig>,

    // --- LDAP / LDAPS Fields (§7.7) ---
    /// Step-level LDAP operation configuration (`search`, `authenticate`, `bind`, `ping`, `noop`) (§7.7).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ldap: Option<LdapStepConfig>,

    /// Step-level Apache Arrow Flight / FlightSQL configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flight: Option<FlightStepConfig>,

    /// Step-level Azure Cosmos DB NoSQL configuration.
    #[serde(
        default,
        alias = "cosmos_nosql",
        skip_serializing_if = "Option::is_none"
    )]
    pub cosmos: Option<CosmosStepConfig>,

    /// Step-level Apache Solr / SolrCloud configuration.
    #[serde(default, alias = "solrcloud", skip_serializing_if = "Option::is_none")]
    pub solr: Option<SolrStepConfig>,

    /// Step-level PostgreSQL operation configuration (`query`, `execute`, `transaction`, `ping`, `noop`).
    #[serde(default, alias = "pg", skip_serializing_if = "Option::is_none")]
    pub postgres: Option<PostgresStepConfig>,

    /// Step-level Cassandra / CQL operation configuration (`query`, `execute`, `batch`, `ping`, `noop`).
    #[serde(default, alias = "cql", skip_serializing_if = "Option::is_none")]
    pub cassandra: Option<CassandraStepConfig>,

    // --- Database Fields (§7.4) ---
    /// Database connection URI (§7.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,

    /// SQL query (§7.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,

    // --- Control Flow (§5) ---
    /// Fire-and-forget flag (§5.5). If true, execution continues immediately.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r#async: Option<bool>,

    /// Conditional branching: boolean expression assertions (§5.2, §8.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub validate: Option<Vec<String>>,

    /// Step to execute on validation success (§5.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_success: Option<String>,

    /// Step to execute on validation failure (§5.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<String>,

    /// Parallel execution branches (§5.3). Each branch is a subgraph (list of steps).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parallel: Option<Vec<Vec<Step>>>,

    /// Loop configuration (§5.4).
    #[serde(rename = "loop")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loop_config: Option<LoopConfig>,

    /// Loop body: the subgraph of steps to execute per iteration (§5.4).
    /// Supports a single step or a list of steps (complete subgraph).
    #[serde(rename = "do")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub do_steps: Option<DoBlock>,

    /// Synchronization barrier: list of step names to wait for (§5.5).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_for: Option<Vec<String>>,

    /// Step-level timeout override (§5.5).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// Overrides the default wait after this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub think_time: Option<String>,

    /// On-timeout branching directive (§5.5).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_timeout: Option<String>,

    /// Retry configuration (§5.6).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,

    // --- State Management (§6) ---
    /// Extract variables from protocol response into context (§6.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extract: Option<HashMap<String, String>>,

    // --- Metrics (§10.2) ---
    /// Custom business metric tracking (§10.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_metric: Option<TrackMetric>,

    // --- Scripting (§9) ---
    /// Inline script content (§9.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,

    /// Script runtime: python, rust, wasm (§9.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime: Option<String>,

    /// Custom function transformation pipeline (§9.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transform: Option<Vec<Transform>>,

    // --- Modularity (§11) ---
    /// Module to invoke (§11.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub use_module: Option<String>,

    /// Input parameters for module invocation (§11.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub with: Option<HashMap<String, serde_yaml::Value>>,

    /// Context key to store module outputs (§11.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs_to: Option<String>,

    // --- Mocking (§7.6) ---
    /// Step-level mock definition (§7.6). Provides synthetic responses
    /// when the target service is unavailable or when running in mock mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mock: Option<MockConfig>,

    /// Non-blocking sleep step configuration (§5.7).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delay: Option<DelayConfig>,

    /// Bounded conditional polling loop configuration (§5.8).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll: Option<PollConfig>,
}

/// Non-blocking delay configuration (§5.7).
///
/// Accepts either a plain duration string (`"250ms"`, `"2s"`, or `"${wait}"`)
/// or a structured object (`duration` or `min`/`max` + optional `jitter`).
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum DelayConfig {
    Duration(String),
    Structured(DelayStructuredConfig),
}

/// Structured delay parameters supporting uniform ranges and additive jitter.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DelayStructuredConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jitter: Option<f64>,
}

/// Bounded conditional polling configuration (§5.8).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct PollConfig {
    pub interval: String,
    pub within: String,
    pub max_attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_interval: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jitter: Option<f64>,
    pub until: Vec<String>,
}

// =============================================================================
// Loop Configuration (§5.4)
// =============================================================================

/// Loop control parameters.
///
/// Supports numeric iteration (`count`) and collection iteration (`over`/`from`).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LoopConfig {
    /// Execute exactly N times. Can be a number or templated expression (§5.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<serde_yaml::Value>,

    /// Iterator variable name for collection loops (§5.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub over: Option<String>,

    /// Source collection expression for iteration (§5.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,

    /// Whether remaining loop iterations continue when an iteration fails (default: `false`) (§5.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continue_on_failure: Option<bool>,
}

// =============================================================================
// Do Block (§5.4) — Loop Body
// =============================================================================

/// The body of a loop. Supports a single step or a list of steps (complete subgraph).
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum DoBlock {
    /// A single step as the loop body.
    Single(Box<Step>),
    /// Multiple steps forming a subgraph as the loop body.
    Multiple(Vec<Step>),
    /// Inline step fields (protocol, endpoint, etc.) without a name wrapper.
    Inline(Box<InlineStepBody>),
}

/// Represents `.proto` schema path(s) on a gRPC step (single path or list of paths).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum ProtoFiles {
    Single(String),
    Multiple(Vec<String>),
}

impl ProtoFiles {
    /// Returns all `.proto` file paths as a slice/vector.
    #[must_use]
    pub fn as_vec(&self) -> Vec<String> {
        match self {
            ProtoFiles::Single(s) => vec![s.clone()],
            ProtoFiles::Multiple(v) => v.clone(),
        }
    }
}

/// TLS and mTLS configuration for gRPC channels (§7.3).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct GrpcTlsConfig {
    /// Path to PEM-encoded CA certificate for server verification (uses enabled roots if omitted).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<String>,

    /// Path to PEM-encoded client certificate for mTLS.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_cert: Option<String>,

    /// Path to PEM-encoded client private key for mTLS.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_key: Option<String>,

    /// Expected TLS server hostname override (SNI).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub domain_name: Option<String>,
}

/// Shared default settings for gRPC steps configured under `config.grpc` (§3.6).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct GrpcDefaults {
    /// Default gRPC target endpoint (e.g., `"127.0.0.1:7233"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Default `.proto` file path(s).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proto: Option<ProtoFiles>,

    /// Default import include directories for `.proto` compilation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proto_includes: Option<Vec<String>>,

    /// Default pre-compiled protobuf `FileDescriptorSet` file path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub descriptor_set: Option<String>,

    /// Default gRPC metadata headers merged with step-level metadata/headers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, String>>,

    /// Default TLS/mTLS configuration for gRPC channels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<GrpcTlsConfig>,

    /// Serialize gRPC Protobuf responses using exact `.proto` field names (`snake_case`)
    /// instead of canonical Protobuf JSON `camelCase` (`false` by default). (§3.6)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preserve_proto_field_names: Option<bool>,
}

/// Shared default settings for `ldap` / `ldaps` steps configured under `config.ldap` (§3.7).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct LdapDefaults {
    /// Default LDAP server URL (`ldap://localhost:389`, `ldaps://...`, or `ldap://noop`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Default bind Distinguished Name (service account).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_dn: Option<String>,

    /// Default bind password (supports `${VAR}` / `${$context.*}` interpolation; redacted in traces).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_password: Option<String>,

    /// Default base Distinguished Name for LDAP searches.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_dn: Option<String>,

    /// Connection pool size for `deadpool` (default: 8 or `LDAP_POOL_SIZE`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_size: Option<usize>,

    /// Connection and operation timeout string (e.g., `"10s"`, default from `LDAP_TIMEOUT_SECS`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// Disable TLS certificate verification (for self-signed local proxies only; default: false).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_tls_verify: Option<bool>,

    /// Upgrade a plain `ldap://` connection via StartTLS.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starttls: Option<bool>,

    /// Default maximum entries materialized per LDAP search (alias: `max_rows`).
    #[serde(default, alias = "max_rows", skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<usize>,

    /// Default maximum response bytes materialized per LDAP search (default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Attribute specification for LDAP steps: list of names (`search`) or attribute map (`add`/`create`).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum LdapAttributes {
    /// List of attribute names to fetch during `search`.
    List(Vec<String>),
    /// Attribute-to-value(s) map for `add` / `create` writes.
    Map(HashMap<String, serde_yaml::Value>),
}

/// Single LDAP attribute modification entry for `modify` / `update` operations (§7.7).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct LdapModification {
    /// Modification operation: `add`, `replace`, `delete`, or `increment`.
    pub op: String,

    /// Target LDAP attribute name (aliases: `attr`, `name`).
    #[serde(alias = "attr", alias = "name")]
    pub attribute: String,

    /// Single value for `add`, `replace`, `delete`, or `increment`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_yaml::Value>,

    /// Multi-value list for `add`, `replace`, or `delete`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<serde_yaml::Value>>,
}

/// Per-step LDAP / LDAPS operation configuration (§7.7).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct LdapStepConfig {
    /// LDAP operation: `search` (default), `authenticate`, `bind`, `add`, `create`, `modify`, `update`, `delete`, `ping`, or `noop`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// Target Distinguished Name for `add`, `create`, `modify`, `update`, or `delete`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dn: Option<String>,

    /// Base Distinguished Name for searches (overrides `config.ldap.base_dn`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_dn: Option<String>,

    /// Search scope: `base`, `onelevel`, or `subtree` (default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,

    /// RFC 4515 LDAP search filter (e.g., `"(uid=jdoe)"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,

    /// Attribute names to fetch during `search` OR attribute map for `add` / `create`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attributes: Option<LdapAttributes>,

    /// Entry attribute map for `add` / `create` (alternative to `attributes` map or `step.body`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<HashMap<String, serde_yaml::Value>>,

    /// Modification list for `modify` / `update` operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modifications: Option<Vec<LdapModification>>,

    /// User Distinguished Name for direct `authenticate` / `bind` checks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_dn: Option<String>,

    /// Password for `authenticate` / `bind` checks (redacted in traces).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,

    /// Optional service-account bind DN override for this step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_dn: Option<String>,

    /// Optional service-account bind password override for this step (redacted in traces).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_password: Option<String>,

    /// Optional DN attribute name to read when `authenticate` uses a `filter` lookup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dn_attribute: Option<String>,

    /// Optional LDAP server-side paging page size.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u16>,

    /// Override `config.ldap.no_tls_verify` for this step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_tls_verify: Option<bool>,

    /// Override `config.ldap.starttls` for this step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starttls: Option<bool>,

    /// Maximum entries materialized for this search step (alias: `max_rows`).
    #[serde(default, alias = "max_rows", skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<usize>,

    /// Maximum response bytes materialized for this search step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Default settings applied to `arrow_flight` / `flight_sql` steps unless overridden on the step.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct FlightDefaults {
    /// Target Arrow Flight / FlightSQL gRPC endpoint (e.g., `http://127.0.0.1:31337`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Default gRPC metadata headers attached to Flight requests (sensitive values redacted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, String>>,

    /// Inline TLS / mTLS certificate configuration for Arrow Flight gRPC channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<GrpcTlsConfig>,

    /// Default maximum rows materialized per step read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Default maximum bytes materialized per step read (overrides runtime default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,

    /// Default `RecordBatch` row chunk size for `ingest` and `do_put` writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
}

/// Default settings applied to `cosmos` / `cosmos_nosql` steps unless overridden on the step.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct CosmosDefaults {
    /// Target Cosmos DB NoSQL HTTPS account endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Cosmos DB account connection string (`AccountEndpoint=...;AccountKey=...`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_string: Option<String>,

    /// Default database ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,

    /// Default container ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,

    /// Preferred Azure region for proximity routing (e.g., `"Central US"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,

    /// Ordered preferred Azure regions for routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_regions: Option<Vec<String>>,

    /// Default maximum rows materialized per query step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Default maximum bytes materialized per query step (default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,

    /// Whether write operations request the document body in response (default `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_response_on_write: Option<bool>,

    /// Allow self-signed TLS certificates on known local emulator loopback endpoints only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_emulator_tls: Option<bool>,
}

/// Patch operation entry for Cosmos DB `patch_item`.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct CosmosPatchOp {
    /// Patch op: `add`, `set`, `replace`, `remove`, `increment`, or `move`.
    pub op: String,

    /// JSON Pointer target path (e.g., `"/status"`).
    pub path: String,

    /// Operand value for `add`, `set`, `replace`, or `increment`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_yaml::Value>,

    /// Source path for `move`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
}

/// Sub-operation entry for Cosmos DB `transactional_batch`.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct CosmosBatchOp {
    /// Sub-op: `create`, `upsert`, `replace`, `read`, or `delete`.
    pub op: String,

    /// Item ID (required for `replace`, `read`, `delete`; optional for `create`/`upsert`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,

    /// Document body for `create`, `upsert`, or `replace`.
    #[serde(default, alias = "document", skip_serializing_if = "Option::is_none")]
    pub item: Option<serde_yaml::Value>,

    /// Optimistic concurrency ETag precondition (`If-Match`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_match: Option<String>,

    /// Conditional read ETag precondition (`If-None-Match`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_none_match: Option<String>,
}

/// Per-step Azure Cosmos DB NoSQL operation configuration.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct CosmosStepConfig {
    /// Operation: `read_item`, `query_items` (`query`), `create_item`, `upsert_item`, `replace_item`,
    /// `patch_item`, `delete_item`, `transactional_batch` (`batch`), or `noop`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// Database ID override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,

    /// Container ID override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,

    /// Document ID for point operations (`read_item`, `replace_item`, `patch_item`, `delete_item`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,

    /// Partition key value (scalar or YAML sequence for hierarchical partition keys).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<serde_yaml::Value>,

    /// Document JSON/YAML object for write operations (alias `document`; falls back to `step.body`).
    #[serde(default, alias = "document", skip_serializing_if = "Option::is_none")]
    pub item: Option<serde_yaml::Value>,

    /// Parameterized Cosmos SQL query (falls back to `step.query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,

    /// Bound query parameters (`@param: value`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parameters: Option<HashMap<String, serde_yaml::Value>>,

    /// Force cross-partition query even if `partition_key` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cross_partition: Option<bool>,

    /// Server page size hint (`x-ms-max-item-count`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_item_count: Option<u32>,

    /// Continuation token from a prior query page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation_token: Option<String>,

    /// Maximum rows materialized by `query_items`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Maximum bytes materialized by `query_items` (default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,

    /// Optimistic concurrency ETag precondition (`If-Match`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_match: Option<String>,

    /// Conditional read ETag precondition (`If-None-Match`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_none_match: Option<String>,

    /// Session token for session consistency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,

    /// Whether writes return the resulting document body (default `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_response_on_write: Option<bool>,

    /// Partial update instructions for `patch_item`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_operations: Option<Vec<CosmosPatchOp>>,

    /// Conditional SQL filter predicate for server-side `patch_item`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_predicate: Option<String>,

    /// Patch execution strategy: `auto`, `server_side`, or `client_side`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_strategy: Option<String>,

    /// Atomic single-partition sub-operations for `transactional_batch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_operations: Option<Vec<CosmosBatchOp>>,

    /// Allow self-signed TLS certificates on known local emulator loopback endpoints only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_emulator_tls: Option<bool>,
}

/// Per-step Apache Arrow Flight / FlightSQL operation configuration.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct FlightStepConfig {
    /// Operation: `query` (default with `query`), `update`, `ingest`, `do_get`, `do_put`, `sql_info`, or `noop`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// Target table name for FlightSQL `ingest` (`CommandStatementIngest`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,

    /// Optional catalog name for FlightSQL `ingest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,

    /// Optional schema name for FlightSQL `ingest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,

    /// Table creation mode for `ingest`: `create`, `append`, `replace`, or `create_append`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,

    /// Descriptor path segments for raw Flight `do_get` / `do_put`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<Vec<String>>,

    /// Explicit opaque Flight ticket (base64 or UTF-8 string) for raw `do_get`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket: Option<String>,

    /// Optional `data_sources` name providing rows for batch `ingest` or `do_put`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,

    /// Maximum rows materialized for this read step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Maximum bytes materialized for this read step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,

    /// `RecordBatch` row chunk size for `ingest` / `do_put` writes (default `1024`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
}

/// Represents expected HTTP status code(s) on a step (single code or list of codes).
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(untagged)]
pub enum ExpectedStatus {
    Single(u16),
    Multiple(Vec<u16>),
}

impl ExpectedStatus {
    /// Returns true if `status` matches the expected status configuration.
    #[must_use]
    pub fn contains(&self, status: u16) -> bool {
        match self {
            ExpectedStatus::Single(code) => *code == status,
            ExpectedStatus::Multiple(codes) => codes.contains(&status),
        }
    }
}

impl std::fmt::Display for ExpectedStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExpectedStatus::Single(code) => write!(f, "{}", code),
            ExpectedStatus::Multiple(codes) => write!(f, "{:?}", codes),
        }
    }
}

/// Represents inline step fields used directly inside a `do` block
/// without wrapping in a named step.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct InlineStepBody {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub think_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls_profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
    #[serde(alias = "query_params")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<HashMap<String, String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present_body",
        skip_serializing_if = "Option::is_none"
    )]
    pub body: Option<serde_yaml::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_status: Option<ExpectedStatus>,

    /// Require a response payload for this step. Defaults to false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expect_response: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fail_on_http_error: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolated_client: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<serde_yaml::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proto: Option<ProtoFiles>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proto_includes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub descriptor_set: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<GrpcTlsConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ldap: Option<LdapStepConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flight: Option<FlightStepConfig>,
    #[serde(
        default,
        alias = "cosmos_nosql",
        skip_serializing_if = "Option::is_none"
    )]
    pub cosmos: Option<CosmosStepConfig>,
    #[serde(default, alias = "solrcloud", skip_serializing_if = "Option::is_none")]
    pub solr: Option<SolrStepConfig>,
    #[serde(default, alias = "pg", skip_serializing_if = "Option::is_none")]
    pub postgres: Option<PostgresStepConfig>,
    #[serde(default, alias = "cql", skip_serializing_if = "Option::is_none")]
    pub cassandra: Option<CassandraStepConfig>,
}

/// Default settings applied to `cassandra` / `cql` steps unless overridden on the step.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct CassandraDefaults {
    /// Default Cassandra endpoint or connection profile name.
    #[serde(default, alias = "connection", skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Default CQL keyspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyspace: Option<String>,

    /// Default CQL consistency level (`ONE`, `QUORUM`, `LOCAL_QUORUM`, `ALL`, etc.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency: Option<String>,

    /// Default LWT serial consistency level (`SERIAL`, `LOCAL_SERIAL`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial_consistency: Option<String>,

    /// Prepare CQL statements before execution (default `true` when `params` is set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared: Option<bool>,

    /// Default maximum rows materialized per Cassandra step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Default maximum response bytes materialized per Cassandra step (default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Single parameterized CQL statement inside a Cassandra `batch`.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq)]
pub struct CassandraStatement {
    /// CQL query or DML statement (`INSERT`, `UPDATE`, `DELETE`, `IF ...`).
    pub query: String,

    /// Optional positional parameters bound to `?` placeholders in order.
    #[serde(
        default,
        alias = "parameters",
        alias = "bind",
        skip_serializing_if = "Option::is_none"
    )]
    pub params: Option<Vec<serde_yaml::Value>>,
}

/// Per-step Cassandra / CQL operation configuration (§7.4).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq)]
pub struct CassandraStepConfig {
    /// Operation: `query` (default), `execute`, `batch`, `ping`, or `noop`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// CQL query or DML statement (falls back to `step.query` or `step.body`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,

    /// Positional parameters bound to `?` placeholders in order.
    #[serde(
        default,
        alias = "parameters",
        alias = "bind",
        skip_serializing_if = "Option::is_none"
    )]
    pub params: Option<Vec<serde_yaml::Value>>,

    /// Ordered CQL statements executed as a `BATCH` (`logged`, `unlogged`, or `counter`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statements: Option<Vec<CassandraStatement>>,

    /// CQL batch type: `logged` (default), `unlogged`, or `counter`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_type: Option<String>,

    /// CQL consistency level (`ONE`, `QUORUM`, `LOCAL_QUORUM`, `ALL`, etc.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency: Option<String>,

    /// LWT serial consistency level (`SERIAL`, `LOCAL_SERIAL`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial_consistency: Option<String>,

    /// Prepare the CQL statement before execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared: Option<bool>,

    /// Maximum rows materialized for this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Maximum response bytes materialized for this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Default settings applied to `postgres` / `postgresql` steps unless overridden on the step.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
pub struct PostgresDefaults {
    /// Default PostgreSQL connection URL or profile name.
    #[serde(
        default,
        alias = "connection",
        alias = "url",
        skip_serializing_if = "Option::is_none"
    )]
    pub endpoint: Option<String>,

    /// Default maximum rows materialized per PostgreSQL step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Default maximum response bytes materialized per PostgreSQL step (default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Single parameterized SQL statement inside a PostgreSQL `transaction` block.
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq)]
pub struct PostgresStatement {
    /// SQL query or DML statement (supports `$1, $2, ...` positional placeholders).
    pub query: String,

    /// Optional positional parameters bound to `$1, $2, ...` in order.
    #[serde(
        default,
        alias = "parameters",
        alias = "bind",
        skip_serializing_if = "Option::is_none"
    )]
    pub params: Option<Vec<serde_yaml::Value>>,
}

/// Per-step PostgreSQL operation configuration (§7.4).
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq)]
pub struct PostgresStepConfig {
    /// Operation: `query` (default), `execute`, `transaction`, `ping`, or `noop`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// SQL query or DML statement (falls back to `step.query` or `step.body`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,

    /// Positional parameters bound to `$1, $2, ...` in order.
    #[serde(
        default,
        alias = "parameters",
        alias = "bind",
        skip_serializing_if = "Option::is_none"
    )]
    pub params: Option<Vec<serde_yaml::Value>>,

    /// Ordered SQL statements executed atomically inside a `BEGIN ... COMMIT` transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statements: Option<Vec<PostgresStatement>>,

    /// Wrap a single `query` in an explicit `BEGIN ... COMMIT` transaction when `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction: Option<bool>,

    /// Maximum rows materialized for this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,

    /// Maximum response bytes materialized for this step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// Default settings applied to `solr` / `solrcloud` steps unless overridden on the step.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct SolrDefaults {
    /// Single Solr base URL (e.g., `http://127.0.0.1:8983` or `http://127.0.0.1:8983/solr`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,

    /// Alias for a single Solr endpoint URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Multi-node Solr base URLs for round-robin routing and failover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoints: Option<Vec<String>>,

    /// Default Solr core or collection name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,

    /// Default per-request HTTP timeout (e.g., `10s`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// Default write commit mode: `soft` (default), `hard`, `commit_within`, or `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_mode: Option<String>,

    /// Force hard commit (`commit=true`) on writes when `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<bool>,

    /// Force soft commit (`softCommit=true`) on writes when `true`.
    #[serde(default, alias = "softCommit", skip_serializing_if = "Option::is_none")]
    pub soft_commit: Option<bool>,

    /// Commit window in milliseconds (`commitWithin`) on writes.
    #[serde(
        default,
        alias = "commitWithin",
        skip_serializing_if = "Option::is_none"
    )]
    pub commit_within_ms: Option<u64>,

    /// Cooldown in milliseconds before retrying an unhealthy Solr node (default `10000`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unhealthy_cooldown_ms: Option<u64>,

    /// Maximum response payload size in bytes before failing loudly (default `10 MiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,

    /// Optional maximum document count allowed in a `/select` response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,
}

/// Per-step Apache Solr / SolrCloud operation configuration.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct SolrStepConfig {
    /// Operation: `select` (`query`), `update` (`add`/`upsert`), `atomic_update`,
    /// `delete` (`delete_by_id`/`delete_by_query`), `commit`, `ping`, or `noop`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// Target Solr core or collection override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,

    /// Custom Solr request handler path (default `select`, `update`, or `admin/ping`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handler: Option<String>,

    // --- Read (`/select`) fields ---
    /// Primary Solr query string (`q`, falls back to `step.query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,

    /// Filter queries (`fq`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fq: Option<Vec<String>>,

    /// Returned field list (`fl`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fl: Option<Vec<String>>,

    /// Sort specification (e.g., `price desc, id asc`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<String>,

    /// Number of rows requested per `/select` call (`rows`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<usize>,

    /// Zero-based result offset (`start`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<usize>,

    /// Cursor token for deep paging (`cursorMark`, e.g., `*`).
    #[serde(default, alias = "cursorMark", skip_serializing_if = "Option::is_none")]
    pub cursor_mark: Option<String>,

    /// Query parser (`defType`, e.g., `edismax`).
    #[serde(default, alias = "defType", skip_serializing_if = "Option::is_none")]
    pub def_type: Option<String>,

    /// Query fields for `dismax`/`edismax` (`qf`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qf: Option<String>,

    /// Enable classic faceting (`facet=true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facet: Option<bool>,

    /// Classic facet field list (`facet.field`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facet_fields: Option<Vec<String>>,

    /// Classic facet query list (`facet.query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facet_queries: Option<Vec<String>>,

    /// Classic facet limit (`facet.limit`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facet_limit: Option<i64>,

    /// Classic facet minimum count (`facet.mincount`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facet_mincount: Option<u64>,

    /// JSON Facet API payload (`json.facet`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json_facet: Option<serde_yaml::Value>,

    /// Additional query parameters sent on the Solr HTTP request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_params: Option<HashMap<String, String>>,

    // --- Write (`/update`) fields ---
    /// Single JSON/YAML document for `update` / `add` / `upsert` (falls back to `step.body`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<serde_yaml::Value>,

    /// Batch of JSON/YAML documents for `update` / `add` / `upsert`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs: Option<Vec<serde_yaml::Value>>,

    /// Raw Solr XML `/update` payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xml: Option<String>,

    /// Payload format override (`json` or `xml`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,

    /// Document ID for `atomic_update` or `delete_by_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,

    /// Multiple document IDs for `delete_by_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<String>>,

    /// Unique key field name for atomic updates (default `"id"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_field: Option<String>,

    /// Query expression for `delete_by_query`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_query: Option<String>,

    /// Atomic field `set` modifiers (`field: value`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set: Option<HashMap<String, serde_yaml::Value>>,

    /// Atomic field `add` modifiers (`field: value`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add: Option<HashMap<String, serde_yaml::Value>>,

    /// Atomic field `add-distinct` modifiers (`field: value`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add_distinct: Option<HashMap<String, serde_yaml::Value>>,

    /// Atomic field `inc` modifiers (`field: delta`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inc: Option<HashMap<String, serde_yaml::Value>>,

    /// Atomic field `remove` modifiers (`field: value`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remove: Option<HashMap<String, serde_yaml::Value>>,

    /// Optional Solr optimistic concurrency `_version_` value for atomic updates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,

    /// Whether `/update` should overwrite existing docs with the same unique key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overwrite: Option<bool>,

    /// Commit mode override: `soft`, `hard`, `commit_within`, or `none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_mode: Option<String>,

    /// Hard commit flag (`commit=true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<bool>,

    /// Soft commit flag (`softCommit=true`).
    #[serde(default, alias = "softCommit", skip_serializing_if = "Option::is_none")]
    pub soft_commit: Option<bool>,

    /// Commit window in milliseconds (`commitWithin`).
    #[serde(
        default,
        alias = "commitWithin",
        skip_serializing_if = "Option::is_none"
    )]
    pub commit_within_ms: Option<u64>,

    /// Optional `expungeDeletes` flag for explicit `commit` operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expunge_deletes: Option<bool>,

    /// Optional `waitSearcher` flag for explicit `commit` operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_searcher: Option<bool>,

    // --- Guardrails ---
    /// Step-level HTTP timeout override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// Step-level max response bytes override (default `10 MiB`, range `1024..=1 GiB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,

    /// Step-level max returned documents override (`1..=10_000_000`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,
}

// =============================================================================
// Retry Configuration (§5.6)
// =============================================================================

/// Retry strategy for transient failures (§5.6).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct RetryConfig {
    /// Maximum number of retry attempts.
    pub max_attempts: u32,

    /// Backoff strategy: linear, exponential, constant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff: Option<String>,

    /// Initial delay between retries. E.g., "2s".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delay: Option<String>,

    /// HTTP status codes eligible for retry (network/transport errors always retry).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_on: Option<Vec<u16>>,
}

// =============================================================================
// Within Configuration (§8.3) — Temporal Assertions
// =============================================================================

/// Temporal constraint for async assertions.
///
/// Can be a simple duration string or structured with explicit `since`.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum WithinConfig {
    /// Simple duration string: "5s".
    Duration(String),
    /// Structured: { duration: "5s", since: "step_name" }.
    Structured(WithinStructured),
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct WithinStructured {
    pub duration: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
}

// =============================================================================
// Track Metric (§10.2)
// =============================================================================

/// Custom business metric tracking (§10.2).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TrackMetric {
    /// Metric name.
    pub name: String,

    /// Metric value expression.
    pub value: String,

    /// Dimensions for slicing the metric.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dimensions: Option<HashMap<String, String>>,
}

// =============================================================================
// Scripting & Functions (§9)
// =============================================================================

/// Reusable function definition (§9.2).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Function {
    /// Function identifier.
    pub name: String,

    /// Implementation language: rust, python, wasm.
    pub language: String,

    /// Path to the source file.
    pub source: String,
}

/// Transform pipeline step (§9.2).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Transform {
    /// Input expression.
    pub input: String,

    /// Function to apply.
    pub function: String,

    /// Additional parameters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<HashMap<String, serde_yaml::Value>>,

    /// Context key to store the result.
    pub output_to: String,
}

// =============================================================================
// Validation Block (§8.2) — Global Business Rules
// =============================================================================

/// Global validation block evaluated after scenario completion (§8.2).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ValidationBlock {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub business_rules: Option<Vec<BusinessRule>>,
}

/// A single business rule assertion (§8.2).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct BusinessRule {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub threshold: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    pub actual: String,
}

// =============================================================================
// Outputs (§10.3) — Metric Exporting
// =============================================================================

/// Output/export destination for metrics (§10.3).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Output {
    /// Export format: prometheus, datadog, ai_insights, json, etc.
    pub format: String,

    /// Target endpoint for push-based exports.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Output file path for file-based exports.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,

    /// API key for authenticated exports.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
}

// =============================================================================
// Mock Configuration (§7.6) — Step-Level Mocking
// =============================================================================

/// Step-level mock definition (§7.6.1).
///
/// Provides synthetic responses for a step when the target service is
/// unavailable or when running in mock mode. Supports static responses,
/// dynamic generation, stateful sequences, failure injection, and
/// request/response contract schemas.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MockConfig {
    /// Single response definition (§7.6.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response: Option<MockResponse>,

    /// Ordered sequence of responses for stateful simulation (§7.6.3).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub responses: Option<Vec<MockResponse>>,

    /// Behavior when `responses` list is exhausted (§7.6.3).
    /// Values: repeat_last (default), cycle, error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_exhausted: Option<String>,

    /// Advanced failure injection controls (§7.6.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub behavior: Option<MockBehavior>,

    /// JSON Schema for request contract validation (§7.6.6).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_schema: Option<serde_yaml::Value>,

    /// JSON Schema for response contract validation (§7.6.6).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_schema: Option<serde_yaml::Value>,
}

/// Mock response definition (§7.6.2).
///
/// Supports HTTP (status/headers/body), Kafka (message), and
/// Database (rows) response shapes. All fields support eDSL
/// template interpolation including `$request.*` and `$mock.call_count`.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MockResponse {
    /// HTTP status code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,

    /// HTTP response headers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,

    /// Response body — supports templates (§7.6.2).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_yaml::Value>,

    /// Simulated processing latency. E.g., "200ms", "${$random.int(50,200)}ms".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency: Option<String>,

    /// Simulated delay before response (for Kafka observe mocks). E.g., "500ms".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delay: Option<String>,

    /// Kafka mock: synthetic message content (§7.6.5).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<serde_yaml::Value>,

    /// Database mock: synthetic result rows (§7.6.5).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<Vec<serde_yaml::Value>>,
}

/// Mock failure injection behavior (§7.6.4).
///
/// Controls probabilistic error injection, latency simulation,
/// and timeout simulation for resilience testing.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MockBehavior {
    /// Fraction of calls that return error_response (0.0–1.0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_rate: Option<f64>,

    /// Response returned on injected errors.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_response: Option<MockResponse>,

    /// Latency simulation: fixed string or distribution object.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency: Option<MockLatency>,

    /// Fraction of calls that simulate a complete timeout (0.0–1.0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_rate: Option<f64>,
}

/// Mock latency configuration (§7.6.4).
///
/// Can be a fixed duration string or a statistical distribution.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum MockLatency {
    /// Fixed duration string: "200ms".
    Fixed(String),
    /// Statistical distribution: normal, uniform, etc.
    Distribution(MockLatencyDistribution),
}

/// Mock latency distribution parameters (§7.6.4).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MockLatencyDistribution {
    /// Distribution type: normal, uniform.
    pub distribution: String,
    /// Mean value (for normal distribution). E.g., "200ms".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean: Option<String>,
    /// Standard deviation (for normal distribution). E.g., "50ms".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stddev: Option<String>,
    /// Minimum value (for uniform distribution). E.g., "100ms".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    /// Maximum value (for uniform distribution). E.g., "500ms".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
}

// =============================================================================
// Module Definition (§11.1) — For imported module files
// =============================================================================

/// A standalone module file (§11.1).
/// These files define `module` instead of `test`.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ModuleDefinition {
    /// Module identifier.
    pub module: String,

    /// Expected input parameters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inputs: Option<Vec<String>>,

    /// Output variables produced by this module.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs: Option<Vec<String>>,

    /// The module's scenario steps.
    pub scenario: Vec<Step>,
}

impl ModuleDefinition {
    #[hotpath::measure]
    pub fn from_yaml_str(yaml: &str) -> Result<Self> {
        let raw = parse_merged_yaml_value(yaml).with_context(|| "Failed to parse module YAML")?;
        let unknown = find_unknown_module_keys_in_value(&raw);
        if !unknown.is_empty() {
            let messages: Vec<String> = unknown.iter().map(ToString::to_string).collect();
            bail!("{}", messages.join("; "));
        }
        let module: ModuleDefinition =
            serde_yaml::from_value(raw).with_context(|| "Failed to parse module YAML")?;
        Ok(module)
    }
}
