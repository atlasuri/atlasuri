pub mod ai_provider;
pub mod collector;
pub mod compare;
pub mod failure_summary;
pub mod live;

pub use ai_provider::{
    AiProviderMode, AiProviderSettingsView, AiProviderTestResult, AiSettingsError,
    EffectiveAiProviderConfig, UpdateAiProviderSettingsRequest, load_ai_provider_settings,
    resolve_ai_provider_candidate, save_ai_provider_settings, test_ai_provider_connection,
};
pub use collector::{
    AdaptiveWindowSnapshot, CustomMetricDelta, CustomMetricDimensionDelta,
    MAX_CUSTOM_METRIC_DIMENSIONS, MAX_FAILURE_SAMPLES_PER_SIGNATURE, MAX_STORED_TRACES_PER_RUN,
    SerializedMetricBucket, StepTelemetryCollector, TraceMode,
};
pub use compare::{
    AdaptiveLoadComparison, AiNarrativeSummary, BusinessRuleDiff, CompareError, CompareRequest,
    ComparisonInference, ComparisonKind, ComparisonTargetMeta, ComparisonThresholds,
    ConfigDiffEntry, CustomMetricDiff, MetricClassification, MetricDelta, RunComparisonReport,
    SuiteMemberComparison, VuComparisonSummary, compare_targets, render_comparison_markdown,
};
pub use failure_summary::{
    FailureGroup, FailureGroupAggregator, MAX_FAILURE_GROUPS, MAX_FAILURE_SIGNATURE_LEN,
    MAX_RUN_FAILED_HEADLINE_LEN, MAX_SAMPLE_VU_IDS, TOP_HEADLINE_GROUPS,
    format_run_failed_headline, format_with_commas, normalize_failure_message,
    sanitize_single_line_headline,
};
pub use live::{
    ActiveLiveRun, LiveRunRegistry, LiveShardHandle, LiveVuTracker, ResourceSnapshotFn,
    ShardLiveMetaArtifact, build_live_summary_from_store, compute_run_progress,
    refresh_active_runs_live_telemetry, summarize_vu_states,
};

use crate::dsl::dsl_parser::BusinessRule;
use crate::engine::state::{
    BusinessRuleResult, CircuitBreakerTripInfo, CustomMetricDimensionSummary, CustomMetricSummary,
    PollTimeoutDiagnostic, ResourceUsageStats, RunOperationalStats, RunProgress, StepResult,
    StepStatus, VuStats,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailureDetail {
    pub step_name: String,
    pub task_id: String,
    pub vu_id: u32,
    pub retry_attempt: u32,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_diagnostics: Option<PollTimeoutDiagnostic>,
    pub context_before: HashMap<String, String>,
    pub context_after: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSummary {
    pub total_steps: usize,
    #[serde(default)]
    pub skipped_steps: usize,
    #[serde(default)]
    pub skip_reasons: BTreeMap<String, usize>,
    pub passed_steps: usize,
    pub failed_steps: usize,
    pub unrecovered_failures: usize,
    pub error_rate: f64,
    pub min_latency_ms: u64,
    pub avg_latency_ms: f64,
    pub p50_latency_ms: u64,
    pub p95_latency_ms: u64,
    pub p99_latency_ms: u64,
    pub max_latency_ms: u64,
    pub failures: Vec<FailureDetail>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failure_groups: Vec<FailureGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub poll_diagnostics: Vec<PollTimeoutDiagnostic>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throughput_steps_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceUsageStats>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vu_stats: Vec<VuStats>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub custom_metrics: Vec<CustomMetricSummary>,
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_live: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_interval: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rolling_throughput_steps_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<RunProgress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerTripInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adaptive_load: Option<crate::engine::adaptive_controller::AdaptiveLoadSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebalance: Option<RebalanceSummary>,
}

/// One failover, drain, or elastic rebalance event recorded in `RunSummary.rebalance.events`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RebalanceEvent {
    pub timestamp: DateTime<Utc>,
    /// Event kind: `"shard_failover"`, `"worker_drain"`, `"elastic_scale_out"`,
    /// `"rebalance_complete"`, or `"failover_exhausted"`.
    pub kind: String,
    pub shard_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_worker_id: Option<String>,
    pub epoch: u32,
    pub reason: String,
}

/// Distributed failover and elastic rebalance summary persisted inside `RunSummary.rebalance`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RebalanceSummary {
    pub failover_count: u64,
    pub elastic_scale_events: u64,
    pub stale_epoch_rejections: u64,
    #[serde(default)]
    pub events: Vec<RebalanceEvent>,
}

/// Computes step latency/error metrics without run-level operational metadata.
#[must_use]
pub fn summarize_results(results: &[StepResult]) -> RunSummary {
    summarize_results_with_meta(results, None)
}

/// Computes step latency, error, throughput, resource, and per-VU summary metrics.
#[must_use]
#[hotpath::measure]
pub fn summarize_results_with_meta(
    results: &[StepResult],
    meta: Option<&RunOperationalStats>,
) -> RunSummary {
    let mut skip_reasons = BTreeMap::new();
    for result in results {
        if let StepStatus::Skipped(reason) = &result.status {
            *skip_reasons.entry(reason.clone()).or_insert(0usize) += 1;
        }
    }
    let skipped_steps = skip_reasons.values().sum::<usize>();
    let total_steps = results.len() - skipped_steps;
    let started_at = meta.map(|m| m.started_at);
    let completed_at = meta.and_then(|m| m.completed_at);
    let elapsed_ms = meta.map(|m| m.elapsed_ms);
    let resources = meta.map(|m| m.resources.clone());
    let vu_stats = meta.map(|m| m.vu_stats.clone()).unwrap_or_default();
    let business_rules = meta.map(|m| m.business_rules.clone()).unwrap_or_default();
    let replayed_from_run_id = meta.and_then(|m| m.replayed_from_run_id.clone());
    let resolved_global_variables = meta
        .map(|m| m.resolved_global_variables.clone())
        .unwrap_or_default();
    let secret_variable_names = meta
        .map(|m| m.secret_variable_names.clone())
        .unwrap_or_default();
    let step_traces_truncated = meta.is_some_and(|m| m.step_traces_truncated);
    let circuit_breaker = meta.and_then(|m| m.circuit_breaker.clone());
    let throughput_steps_per_sec = meta.map(|m| {
        if total_steps == 0 {
            0.0
        } else {
            total_steps as f64 / (m.elapsed_ms.max(1) as f64 / 1000.0)
        }
    });

    if total_steps == 0 {
        return RunSummary {
            skipped_steps,
            skip_reasons,
            total_steps: 0,
            passed_steps: 0,
            failed_steps: 0,
            unrecovered_failures: 0,
            error_rate: 0.0,
            min_latency_ms: 0,
            avg_latency_ms: 0.0,
            p50_latency_ms: 0,
            p95_latency_ms: 0,
            p99_latency_ms: 0,
            max_latency_ms: 0,
            failures: Vec::new(),
            failure_groups: Vec::new(),
            poll_diagnostics: Vec::new(),
            started_at,
            completed_at,
            elapsed_ms,
            throughput_steps_per_sec,
            resources,
            vu_stats,
            custom_metrics: Vec::new(),
            business_rules,
            replayed_from_run_id,
            resolved_global_variables,
            secret_variable_names,
            step_traces_truncated,
            is_live: false,
            snapshot_at: None,
            live_interval: None,
            rolling_throughput_steps_per_sec: None,
            progress: None,
            circuit_breaker,
            adaptive_load: None,
            rebalance: None,
        };
    }

    let mut passed_steps = 0usize;
    let mut failed_steps = 0usize;
    let mut latencies = Vec::with_capacity(results.len());
    let mut sum_latency: u128 = 0;
    let mut failures = Vec::new();
    let mut failure_agg = FailureGroupAggregator::default();
    let mut poll_diagnostics = Vec::new();
    let mut latest_attempts: HashMap<(u32, u64, String), (u32, bool)> = HashMap::new();
    let mut metric_accumulators: BTreeMap<String, MetricAcc> = BTreeMap::new();

    for res in results {
        let is_failed = match &res.status {
            StepStatus::Skipped(_) => continue,
            StepStatus::Success => {
                passed_steps += 1;
                false
            }
            StepStatus::Failed(reason) => {
                failed_steps += 1;
                let step_label = if res.step_name.is_empty() {
                    res.task_id.clone()
                } else {
                    res.step_name.clone()
                };
                failure_agg.record(
                    Some(&step_label),
                    reason,
                    Some(res.vu_id),
                    Some(res.executed_at),
                );
                if let Some(diag) = &res.poll_diagnostics
                    && poll_diagnostics.len() < crate::metrics::collector::MAX_POLL_DIAGNOSTICS
                {
                    poll_diagnostics.push(diag.clone());
                }
                failures.push(FailureDetail {
                    step_name: step_label,
                    task_id: res.task_id.clone(),
                    vu_id: res.vu_id,
                    retry_attempt: res.retry_attempt,
                    reason: reason.clone(),
                    failure_class: res.failure_class.clone(),
                    error_kind: res.error_kind.clone(),
                    poll_diagnostics: res.poll_diagnostics.clone(),
                    context_before: res.context_before.clone(),
                    context_after: res.context_after.clone(),
                });
                true
            }
        };

        latencies.push(res.latency_ms);
        sum_latency += u128::from(res.latency_ms);
        let key = (res.vu_id, res.iteration, res.task_id.clone());
        match latest_attempts.get_mut(&key) {
            Some(entry) if res.retry_attempt >= entry.0 => {
                *entry = (res.retry_attempt, is_failed);
            }
            None => {
                latest_attempts.insert(key, (res.retry_attempt, is_failed));
            }
            _ => {}
        }

        if let Some(sample) = &res.tracked_metric {
            let acc = metric_accumulators
                .entry(sample.name.clone())
                .or_insert_with(|| MetricAcc::new(sample.is_boolean));
            acc.record(sample.value, sample.is_boolean, &sample.dimensions);
        }
    }

    let unrecovered_failures = latest_attempts
        .values()
        .filter(|(_, failed)| *failed)
        .count();

    latencies.sort_unstable();
    let min_latency_ms = latencies[0];
    let max_latency_ms = latencies[total_steps - 1];
    let avg_latency_ms = sum_latency as f64 / total_steps as f64;
    let error_rate = failed_steps as f64 / total_steps as f64;
    let custom_metrics = metric_accumulators
        .into_iter()
        .map(|(name, acc)| acc.finish(name))
        .collect();

    RunSummary {
        skipped_steps,
        skip_reasons,
        total_steps,
        passed_steps,
        failed_steps,
        unrecovered_failures,
        error_rate,
        min_latency_ms,
        avg_latency_ms,
        p50_latency_ms: percentile(&latencies, 0.50),
        p95_latency_ms: percentile(&latencies, 0.95),
        p99_latency_ms: percentile(&latencies, 0.99),
        max_latency_ms,
        failures,
        failure_groups: failure_agg.to_groups(),
        poll_diagnostics,
        started_at,
        completed_at,
        elapsed_ms,
        throughput_steps_per_sec,
        resources,
        vu_stats,
        custom_metrics,
        business_rules,
        replayed_from_run_id,
        resolved_global_variables,
        secret_variable_names,
        step_traces_truncated,
        is_live: false,
        snapshot_at: None,
        live_interval: None,
        rolling_throughput_steps_per_sec: None,
        progress: None,
        circuit_breaker,
        adaptive_load: None,
        rebalance: None,
    }
}

#[derive(Default, Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct ScalarStats {
    pub count: usize,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

impl ScalarStats {
    pub fn record(&mut self, value: f64) {
        if self.count == 0 {
            self.min = value;
            self.max = value;
        } else {
            self.min = self.min.min(value);
            self.max = self.max.max(value);
        }
        self.sum += value;
        self.count += 1;
    }

    pub fn merge(&mut self, other: &ScalarStats) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other.clone();
        } else {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
            self.sum += other.sum;
            self.count += other.count;
        }
    }

    pub fn avg(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum / self.count as f64
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MetricAcc {
    pub all_boolean: bool,
    pub overall: ScalarStats,
    pub by_dim: BTreeMap<BTreeMap<String, String>, ScalarStats>,
}

impl MetricAcc {
    pub fn new(is_boolean: bool) -> Self {
        Self {
            all_boolean: is_boolean,
            overall: ScalarStats::default(),
            by_dim: BTreeMap::new(),
        }
    }

    pub fn record(&mut self, value: f64, is_boolean: bool, dimensions: &HashMap<String, String>) {
        self.all_boolean &= is_boolean;
        self.overall.record(value);
        if !dimensions.is_empty() {
            let sorted_key: BTreeMap<String, String> = dimensions
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            self.record_sorted_dim(sorted_key, value);
        }
    }

    pub fn record_sorted_dim(&mut self, sorted_key: BTreeMap<String, String>, value: f64) {
        if sorted_key.is_empty() {
            return;
        }
        if self.by_dim.contains_key(&sorted_key) || self.by_dim.len() < MAX_CUSTOM_METRIC_DIMENSIONS
        {
            self.by_dim.entry(sorted_key).or_default().record(value);
        } else {
            let other_key = BTreeMap::from([(
                collector::OTHER_DIMENSION_KEY.to_string(),
                "true".to_string(),
            )]);
            self.by_dim.entry(other_key).or_default().record(value);
        }
    }

    pub fn merge_dim_stats(&mut self, sorted_key: BTreeMap<String, String>, stats: &ScalarStats) {
        if sorted_key.is_empty() || stats.count == 0 {
            return;
        }
        if self.by_dim.contains_key(&sorted_key) || self.by_dim.len() < MAX_CUSTOM_METRIC_DIMENSIONS
        {
            self.by_dim.entry(sorted_key).or_default().merge(stats);
        } else {
            let other_key = BTreeMap::from([(
                collector::OTHER_DIMENSION_KEY.to_string(),
                "true".to_string(),
            )]);
            self.by_dim.entry(other_key).or_default().merge(stats);
        }
    }

    pub fn finish(self, name: String) -> CustomMetricSummary {
        let overall_avg = self.overall.avg();
        let all_boolean = self.all_boolean;
        let by_dimension = self
            .by_dim
            .into_iter()
            .map(|(dims_bt, st)| {
                let avg = st.avg();
                CustomMetricDimensionSummary {
                    dimensions: dims_bt.into_iter().collect(),
                    count: st.count,
                    sum: st.sum,
                    avg,
                    rate: all_boolean.then_some(avg),
                    min: st.min,
                    max: st.max,
                }
            })
            .collect();

        CustomMetricSummary {
            name,
            is_boolean: all_boolean,
            count: self.overall.count,
            sum: self.overall.sum,
            avg: overall_avg,
            rate: all_boolean.then_some(overall_avg),
            min: self.overall.min,
            max: self.overall.max,
            by_dimension,
        }
    }
}

/// Evaluates all `validation.business_rules` against run telemetry and custom metrics.
#[must_use]
#[hotpath::measure]
pub fn evaluate_business_rules(
    rules: &[BusinessRule],
    summary: &RunSummary,
) -> Vec<BusinessRuleResult> {
    if rules.is_empty() {
        return Vec::new();
    }

    let mut engine = rhai::Engine::new();
    engine.set_max_operations(10_000);
    engine.set_max_call_levels(16);
    engine.set_max_string_size(65_536);

    let mut metrics_map = rhai::Map::new();
    metrics_map.insert(
        "total_steps".into(),
        rhai::Dynamic::from(summary.total_steps as f64),
    );
    metrics_map.insert(
        "passed_steps".into(),
        rhai::Dynamic::from(summary.passed_steps as f64),
    );
    metrics_map.insert(
        "failed_steps".into(),
        rhai::Dynamic::from(summary.failed_steps as f64),
    );
    metrics_map.insert(
        "unrecovered_failures".into(),
        rhai::Dynamic::from(summary.unrecovered_failures as f64),
    );
    metrics_map.insert("error_rate".into(), rhai::Dynamic::from(summary.error_rate));
    let success_rate = if summary.total_steps == 0 {
        0.0
    } else {
        summary.passed_steps as f64 / summary.total_steps as f64
    };
    metrics_map.insert("success_rate".into(), rhai::Dynamic::from(success_rate));
    metrics_map.insert(
        "min_latency_ms".into(),
        rhai::Dynamic::from(summary.min_latency_ms as f64),
    );
    metrics_map.insert(
        "avg_latency_ms".into(),
        rhai::Dynamic::from(summary.avg_latency_ms),
    );
    metrics_map.insert(
        "p50_latency_ms".into(),
        rhai::Dynamic::from(summary.p50_latency_ms as f64),
    );
    metrics_map.insert(
        "p95_latency_ms".into(),
        rhai::Dynamic::from(summary.p95_latency_ms as f64),
    );
    metrics_map.insert(
        "p99_latency_ms".into(),
        rhai::Dynamic::from(summary.p99_latency_ms as f64),
    );
    metrics_map.insert(
        "max_latency_ms".into(),
        rhai::Dynamic::from(summary.max_latency_ms as f64),
    );
    metrics_map.insert(
        "elapsed_ms".into(),
        rhai::Dynamic::from(summary.elapsed_ms.unwrap_or(0) as f64),
    );
    metrics_map.insert(
        "throughput_steps_per_sec".into(),
        rhai::Dynamic::from(summary.throughput_steps_per_sec.unwrap_or(0.0)),
    );

    for cm in &summary.custom_metrics {
        let default_val = if cm.is_boolean { cm.avg } else { cm.sum };
        metrics_map.insert(cm.name.clone().into(), rhai::Dynamic::from(default_val));
        metrics_map.insert(
            format!("{}_count", cm.name).into(),
            rhai::Dynamic::from(cm.count as f64),
        );
        metrics_map.insert(
            format!("{}_sum", cm.name).into(),
            rhai::Dynamic::from(cm.sum),
        );
        metrics_map.insert(
            format!("{}_avg", cm.name).into(),
            rhai::Dynamic::from(cm.avg),
        );
        metrics_map.insert(
            format!("{}_rate", cm.name).into(),
            rhai::Dynamic::from(cm.rate.unwrap_or(cm.avg)),
        );
        metrics_map.insert(
            format!("{}_min", cm.name).into(),
            rhai::Dynamic::from(cm.min),
        );
        metrics_map.insert(
            format!("{}_max", cm.name).into(),
            rhai::Dynamic::from(cm.max),
        );
    }

    rules
        .iter()
        .map(|rule| evaluate_single_rule(&engine, &metrics_map, rule))
        .collect()
}

fn evaluate_single_rule(
    engine: &rhai::Engine,
    metrics_map: &rhai::Map,
    rule: &BusinessRule,
) -> BusinessRuleResult {
    let trimmed = rule.actual.trim();
    let unwrapped = trimmed
        .strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .map(str::trim)
        .unwrap_or(trimmed);
    let expr = unwrapped.replace("$metrics.", "metrics.");

    let mut scope = rhai::Scope::new();
    scope.push("metrics", metrics_map.clone());

    let eval_res = engine.eval_with_scope::<rhai::Dynamic>(&mut scope, &expr);
    let op_str = rule
        .operator
        .as_deref()
        .map(|s| s.trim().to_string())
        .or_else(|| rule.threshold.map(|_| ">=".to_string()));

    match eval_res {
        Err(e) => BusinessRuleResult {
            name: rule.name.clone(),
            actual_expr: rule.actual.clone(),
            actual_value: None,
            threshold: rule.threshold,
            operator: op_str,
            passed: false,
            error: Some(format!("Expression evaluation error: {}", e)),
        },
        Ok(dyn_val) => match rule.threshold {
            Some(threshold) => {
                let actual_opt = dyn_val
                    .clone()
                    .try_cast::<f64>()
                    .or_else(|| dyn_val.try_cast::<i64>().map(|v| v as f64));
                match actual_opt {
                    Some(actual_val) if actual_val.is_finite() => {
                        let op = rule.operator.as_deref().map(str::trim).unwrap_or(">=");
                        let passed = match op {
                            ">=" => actual_val >= threshold,
                            "<=" => actual_val <= threshold,
                            ">" => actual_val > threshold,
                            "<" => actual_val < threshold,
                            "==" => (actual_val - threshold).abs() < 1e-12,
                            "!=" => (actual_val - threshold).abs() >= 1e-12,
                            _ => false,
                        };
                        BusinessRuleResult {
                            name: rule.name.clone(),
                            actual_expr: rule.actual.clone(),
                            actual_value: Some(actual_val),
                            threshold: Some(threshold),
                            operator: op_str,
                            passed,
                            error: None,
                        }
                    }
                    _ => BusinessRuleResult {
                        name: rule.name.clone(),
                        actual_expr: rule.actual.clone(),
                        actual_value: None,
                        threshold: Some(threshold),
                        operator: op_str,
                        passed: false,
                        error: Some(
                            "Business rule expression did not produce a finite number".to_string(),
                        ),
                    },
                }
            }
            None => match dyn_val.try_cast::<bool>() {
                Some(passed) => BusinessRuleResult {
                    name: rule.name.clone(),
                    actual_expr: rule.actual.clone(),
                    actual_value: Some(if passed { 1.0 } else { 0.0 }),
                    threshold: None,
                    operator: None,
                    passed,
                    error: None,
                },
                None => BusinessRuleResult {
                    name: rule.name.clone(),
                    actual_expr: rule.actual.clone(),
                    actual_value: None,
                    threshold: None,
                    operator: None,
                    passed: false,
                    error: Some(
                        "Business rule without 'threshold' must evaluate to a boolean".to_string(),
                    ),
                },
            },
        },
    }
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn make_result(
        task_id: &str,
        step_name: &str,
        retry_attempt: u32,
        latency_ms: u64,
        status: StepStatus,
    ) -> StepResult {
        StepResult {
            run_id: "run-1".to_string(),
            vu_id: 0,
            iteration: 0,
            task_id: task_id.to_string(),
            step_name: step_name.to_string(),
            retry_attempt,
            status,
            failure_class: None,
            error_kind: None,
            poll_diagnostics: None,
            latency_ms,
            executed_at: Utc::now(),
            request: None,
            response: None,
            context_diff: HashMap::new(),
            validations: Vec::new(),
            tracked_metric: None,
            context_before: HashMap::new(),
            context_after: HashMap::new(),
        }
    }

    #[test]
    fn test_summarize_results_empty_and_populated() {
        let empty = summarize_results(&[]);
        assert_eq!(empty.total_steps, 0);
        assert_eq!(empty.unrecovered_failures, 0);
        assert_eq!(empty.error_rate, 0.0);

        let data = vec![
            make_result("t-1", "s1", 1, 10, StepStatus::Success),
            make_result("t-2", "s2", 1, 20, StepStatus::Success),
            make_result("t-3", "s3", 1, 50, StepStatus::Success),
            make_result(
                "t-4",
                "s4",
                1,
                100,
                StepStatus::Failed("Timeout".to_string()),
            ),
        ];
        let summary = summarize_results(&data);
        assert_eq!(summary.total_steps, 4);
        assert_eq!(summary.passed_steps, 3);
        assert_eq!(summary.failed_steps, 1);
        assert_eq!(summary.unrecovered_failures, 1);
        assert!((summary.error_rate - 0.25).abs() < f64::EPSILON);
        assert_eq!(summary.min_latency_ms, 10);
        assert_eq!(summary.max_latency_ms, 100);
        assert_eq!(summary.p99_latency_ms, 100);
        assert_eq!(summary.failures.len(), 1);
        assert_eq!(summary.failures[0].step_name, "s4");

        // Retry recovery: attempt 1 fails, attempt 2 succeeds -> failed_steps=1, unrecovered_failures=0
        let recovered_data = vec![
            make_result("t-1", "flaky", 1, 15, StepStatus::Failed("503".to_string())),
            make_result("t-1", "flaky", 2, 12, StepStatus::Success),
        ];
        let recovered_summary = summarize_results(&recovered_data);
        assert_eq!(recovered_summary.total_steps, 2);
        assert_eq!(recovered_summary.failed_steps, 1);
        assert_eq!(recovered_summary.unrecovered_failures, 0);
        assert!(recovered_summary.elapsed_ms.is_none());
    }

    #[test]
    fn test_summarize_results_with_operational_meta_and_zero_ms_guard() {
        let now = Utc::now();
        let meta = RunOperationalStats {
            started_at: now,
            completed_at: Some(now),
            elapsed_ms: 0,
            resources: ResourceUsageStats {
                avg_cpu_pct: 12.5,
                peak_cpu_pct: 25.0,
                avg_rss_mb: 48.0,
                peak_rss_mb: 52.0,
                net_rx_bytes: 1024,
                net_tx_bytes: 512,
                samples: 2,
            },
            vu_stats: vec![VuStats {
                vu_id: 0,
                state: "Completed".to_string(),
                started_at: now,
                completed_at: Some(now),
                elapsed_ms: 0,
                steps_passed: 2,
                steps_failed: 0,
                avg_latency_ms: 5.0,
            }],
            business_rules: Vec::new(),
            replayed_from_run_id: None,
            resolved_global_variables: BTreeMap::new(),
            secret_variable_names: Vec::new(),
            step_traces_truncated: false,
            circuit_breaker: None,
        };

        let empty_summary = summarize_results_with_meta(&[], Some(&meta));
        assert_eq!(empty_summary.throughput_steps_per_sec, Some(0.0));
        assert_eq!(empty_summary.elapsed_ms, Some(0));

        let data = vec![
            make_result("t-1", "s1", 1, 5, StepStatus::Success),
            make_result("t-2", "s2", 1, 5, StepStatus::Success),
        ];
        let summary = summarize_results_with_meta(&data, Some(&meta));
        assert!(summary.started_at.is_some());
        assert!(summary.completed_at.is_some());
        assert_eq!(summary.elapsed_ms, Some(0));
        // elapsed_ms=0 guards denominator to 1ms => 2 steps / 0.001s = 2000 steps/s
        assert_eq!(summary.throughput_steps_per_sec, Some(2000.0));
        assert_eq!(summary.resources.as_ref().unwrap().samples, 2);
        assert_eq!(summary.vu_stats.len(), 1);
    }

    #[test]
    fn test_custom_metric_aggregation_and_business_rules_evaluation() {
        use crate::engine::state::TrackedMetricSample;

        let mut r0 = make_result("t-1", "pay", 1, 20, StepStatus::Success);
        r0.iteration = 0;
        r0.tracked_metric = Some(TrackedMetricSample {
            name: "approval_rate".to_string(),
            value: 1.0,
            is_boolean: true,
            dimensions: [("tier".to_string(), "gold".to_string())].into(),
        });

        let mut r1 = make_result("t-1", "pay", 1, 30, StepStatus::Failed("declined".into()));
        r1.iteration = 1;
        r1.tracked_metric = Some(TrackedMetricSample {
            name: "approval_rate".to_string(),
            value: 0.0,
            is_boolean: true,
            dimensions: [("tier".to_string(), "silver".to_string())].into(),
        });

        let mut r2 = make_result("t-2", "order_amt", 1, 10, StepStatus::Success);
        r2.iteration = 0;
        r2.tracked_metric = Some(TrackedMetricSample {
            name: "order_amount".to_string(),
            value: 45.5,
            is_boolean: false,
            dimensions: HashMap::new(),
        });

        let mut r3 = make_result("t-2", "order_amt", 1, 10, StepStatus::Success);
        r3.iteration = 1;
        r3.tracked_metric = Some(TrackedMetricSample {
            name: "order_amount".to_string(),
            value: 54.5,
            is_boolean: false,
            dimensions: HashMap::new(),
        });

        let summary = summarize_results(&[r0, r1, r2, r3]);
        assert_eq!(summary.unrecovered_failures, 1);
        assert_eq!(summary.custom_metrics.len(), 2);

        let approval = summary
            .custom_metrics
            .iter()
            .find(|m| m.name == "approval_rate")
            .unwrap();
        assert!(approval.is_boolean);
        assert_eq!(approval.count, 2);
        assert!((approval.avg - 0.5).abs() < 1e-9);
        assert_eq!(approval.by_dimension.len(), 2);

        let rules = vec![
            BusinessRule {
                name: "approval_default_rate_pass".to_string(),
                threshold: Some(0.5),
                operator: None,
                actual: "${$metrics.approval_rate}".to_string(),
            },
            BusinessRule {
                name: "amount_default_sum_pass".to_string(),
                threshold: Some(100.0),
                operator: Some("==".to_string()),
                actual: "metrics.order_amount".to_string(),
            },
            BusinessRule {
                name: "ratio_float_division".to_string(),
                threshold: Some(0.75),
                operator: Some(">=".to_string()),
                actual: "${$metrics.passed_steps / metrics.total_steps}".to_string(),
            },
            BusinessRule {
                name: "bool_no_threshold".to_string(),
                threshold: None,
                operator: None,
                actual: "metrics.error_rate <= 0.30".to_string(),
            },
            BusinessRule {
                name: "latency_sla_fail".to_string(),
                threshold: Some(10.0),
                operator: Some("<=".to_string()),
                actual: "metrics.avg_latency_ms".to_string(),
            },
            BusinessRule {
                name: "div_by_zero_nan_fail".to_string(),
                threshold: Some(0.0),
                operator: Some(">=".to_string()),
                actual: "1.0 / 0.0".to_string(),
            },
        ];

        let evaluated = evaluate_business_rules(&rules, &summary);
        assert_eq!(evaluated.len(), 6);
        assert!(evaluated[0].passed);
        assert!(evaluated[1].passed);
        assert!(evaluated[2].passed);
        assert!(evaluated[3].passed);
        assert!(!evaluated[4].passed);
        assert!(!evaluated[5].passed);
        assert!(evaluated[5].error.is_some());
    }
}
