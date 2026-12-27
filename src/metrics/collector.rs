use crate::engine::state::{
    CustomMetricSummary, PollTimeoutDiagnostic, RunOperationalStats, StepResult, StepStatus,
};
use crate::metrics::{
    FailureDetail, FailureGroup, FailureGroupAggregator, MetricAcc, RunSummary, ScalarStats,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use hdrhistogram::Histogram;
use hdrhistogram::serialization::{Deserializer, Serializer, V2DeflateSerializer};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use std::sync::Mutex;

/// Hard server-side safety cap on persisted `StepResult` rows per run.
pub const MAX_STORED_TRACES_PER_RUN: usize = 10_000;

/// Maximum failure trace samples kept per `(step_name, error_signature)` in `failures_only` mode.
pub const MAX_FAILURE_SAMPLES_PER_SIGNATURE: usize = 5;

/// Maximum poll timeout diagnostic entries retained per `RunSummary`.
pub const MAX_POLL_DIAGNOSTICS: usize = 50;

/// Maximum distinct dimension label-sets tracked per custom metric before folding into `_other`.
pub const MAX_CUSTOM_METRIC_DIMENSIONS: usize = 200;

/// Dimension key used when `MAX_CUSTOM_METRIC_DIMENSIONS` is exceeded.
pub const OTHER_DIMENSION_KEY: &str = "_other";

const MAX_ERROR_SIGNATURE_LEN: usize = 120;

/// Controls per-step `StepResult` persistence and payload capture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceMode {
    Full,
    FailuresOnly,
    Off,
}

impl TraceMode {
    /// Parses a `trace_mode` string (`"full"`, `"failures_only"`, `"off"`).
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        match raw.trim() {
            "full" => Self::Full,
            "off" => Self::Off,
            _ => Self::FailuresOnly,
        }
    }
}

/// Dimension breakdown delta carried inside a [`SerializedMetricBucket`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CustomMetricDimensionDelta {
    pub dimensions: BTreeMap<String, String>,
    pub count: usize,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

/// Custom metric aggregate delta carried inside a [`SerializedMetricBucket`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CustomMetricDelta {
    pub name: String,
    pub is_boolean: bool,
    pub count: usize,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_dimension: Vec<CustomMetricDimensionDelta>,
}

/// Compact serialized telemetry delta drained from a worker shard for manager aggregation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SerializedMetricBucket {
    pub shard_id: String,
    pub worker_id: String,
    pub step_name: String,
    pub protocol: String,
    pub passed_count: u64,
    pub failed_count: u64,
    pub unrecovered_failures: u64,
    pub min_latency_ms: u64,
    pub max_latency_ms: u64,
    pub sum_latency_ms: u64,
    pub histogram_v2_deflate: Vec<u8>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub custom_metrics: Vec<CustomMetricDelta>,
}

#[derive(Debug, Default, Clone)]
struct VuStepCounters {
    steps_passed: usize,
    steps_failed: usize,
    sum_latency_ms: u128,
}

struct PendingBucketAcc {
    histogram: Histogram<u64>,
    passed_count: u64,
    failed_count: u64,
    min_latency_ms: Option<u64>,
    max_latency_ms: u64,
    sum_latency_ms: u64,
    custom_metrics: BTreeMap<String, MetricAcc>,
}

impl PendingBucketAcc {
    fn new() -> Self {
        Self {
            histogram: new_histogram(),
            passed_count: 0,
            failed_count: 0,
            min_latency_ms: None,
            max_latency_ms: 0,
            sum_latency_ms: 0,
            custom_metrics: BTreeMap::new(),
        }
    }

    fn record(&mut self, result: &StepResult) {
        let _ = self.histogram.record(result.latency_ms);
        match &result.status {
            StepStatus::Skipped(_) => return,
            StepStatus::Success => self.passed_count += 1,
            StepStatus::Failed(_) => self.failed_count += 1,
        }
        self.min_latency_ms = Some(
            self.min_latency_ms
                .map_or(result.latency_ms, |m| m.min(result.latency_ms)),
        );
        self.max_latency_ms = self.max_latency_ms.max(result.latency_ms);
        self.sum_latency_ms = self.sum_latency_ms.saturating_add(result.latency_ms);

        if let Some(sample) = &result.tracked_metric {
            let acc = self
                .custom_metrics
                .entry(sample.name.clone())
                .or_insert_with(|| MetricAcc::new(sample.is_boolean));
            acc.record(sample.value, sample.is_boolean, &sample.dimensions);
        }
    }
}

/// Point-in-time delta snapshot of a single adaptive-load evaluation window.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct AdaptiveWindowSnapshot {
    pub samples: usize,
    pub failed_steps: usize,
    pub unrecovered_failures: usize,
    pub p99_ms: f64,
    pub error_rate: f64,
}

struct AdaptiveWindowAcc {
    histogram: Histogram<u64>,
    samples: usize,
    failed_steps: usize,
}

impl AdaptiveWindowAcc {
    fn new() -> Self {
        Self {
            histogram: new_histogram(),
            samples: 0,
            failed_steps: 0,
        }
    }
}

struct CollectorInner {
    skip_reasons: BTreeMap<String, usize>,
    trace_mode: TraceMode,
    max_stored_traces: usize,
    max_failure_samples_per_sig: usize,
    overall_histogram: Histogram<u64>,
    total_steps: usize,
    passed_steps: usize,
    failed_steps: usize,
    min_latency_ms: Option<u64>,
    max_latency_ms: u64,
    sum_latency_ms: u128,
    step_latencies: BTreeMap<String, (u128, usize)>,
    vu_counters: HashMap<u32, VuStepCounters>,
    active_attempts: HashMap<(u32, String), (u64, u32, bool)>,
    committed_unrecovered_failures: usize,
    drained_unrecovered_reported: usize,
    custom_metrics: BTreeMap<String, MetricAcc>,
    failures: Vec<FailureDetail>,
    failure_groups: FailureGroupAggregator,
    poll_diagnostics: Vec<PollTimeoutDiagnostic>,
    failure_sig_counts: HashMap<(String, String), usize>,
    stored_trace_count: usize,
    step_traces_truncated: bool,
    pending_buckets: BTreeMap<(String, String), PendingBucketAcc>,
    adaptive_window: Option<AdaptiveWindowAcc>,
    adaptive_unrecovered_baseline: usize,
}

/// Thread-safe streaming telemetry collector backed by mergeable `HDRHistogram`s.
pub struct StepTelemetryCollector {
    inner: hotpath::wrap::std::sync::Mutex<CollectorInner>,
}

impl StepTelemetryCollector {
    /// Creates a new collector configured for the specified `trace_mode`.
    #[must_use]
    pub fn new(trace_mode: &str) -> Self {
        Self {
            inner: hotpath::mutex!(
                Mutex::new(CollectorInner {
                    skip_reasons: BTreeMap::new(),
                    trace_mode: TraceMode::parse(trace_mode),
                    max_stored_traces: MAX_STORED_TRACES_PER_RUN,
                    max_failure_samples_per_sig: MAX_FAILURE_SAMPLES_PER_SIGNATURE,
                    overall_histogram: new_histogram(),
                    total_steps: 0,
                    passed_steps: 0,
                    failed_steps: 0,
                    min_latency_ms: None,
                    max_latency_ms: 0,
                    sum_latency_ms: 0,
                    step_latencies: BTreeMap::new(),
                    vu_counters: HashMap::new(),
                    active_attempts: HashMap::new(),
                    committed_unrecovered_failures: 0,
                    drained_unrecovered_reported: 0,
                    custom_metrics: BTreeMap::new(),
                    failures: Vec::new(),
                    failure_groups: FailureGroupAggregator::default(),
                    poll_diagnostics: Vec::new(),
                    failure_sig_counts: HashMap::new(),
                    stored_trace_count: 0,
                    step_traces_truncated: false,
                    pending_buckets: BTreeMap::new(),
                    adaptive_window: None,
                    adaptive_unrecovered_baseline: 0,
                }),
                label = "telemetry_collector_inner"
            ),
        }
    }

    /// Overrides the maximum number of persisted `StepResult` rows for this run.
    #[must_use]
    pub fn with_max_stored_traces(self, max_traces: usize) -> Self {
        {
            let mut inner = self.lock_inner();
            inner.max_stored_traces = max_traces;
        }
        self
    }

    /// Enables isolated windowed delta tracking for closed-loop adaptive load control.
    #[must_use]
    pub fn with_adaptive_window(self) -> Self {
        {
            let mut inner = self.lock_inner();
            inner.adaptive_window = Some(AdaptiveWindowAcc::new());
            inner.adaptive_unrecovered_baseline = compute_total_unrecovered(&inner);
        }
        self
    }

    /// Drains the current adaptive-load evaluation window without mutating cumulative histograms.
    #[must_use]
    pub fn take_adaptive_window_snapshot(&self) -> AdaptiveWindowSnapshot {
        let mut inner = self.lock_inner();
        let Some(window) = inner.adaptive_window.replace(AdaptiveWindowAcc::new()) else {
            return AdaptiveWindowSnapshot::default();
        };
        let total_unrecovered = compute_total_unrecovered(&inner);
        let unrecovered_failures =
            total_unrecovered.saturating_sub(inner.adaptive_unrecovered_baseline);
        inner.adaptive_unrecovered_baseline =
            inner.adaptive_unrecovered_baseline.max(total_unrecovered);
        let (p99_ms, error_rate) = if window.samples == 0 {
            (0.0, 0.0)
        } else {
            (
                window.histogram.value_at_quantile(0.99) as f64,
                unrecovered_failures as f64 / window.samples as f64,
            )
        };
        AdaptiveWindowSnapshot {
            samples: window.samples,
            failed_steps: window.failed_steps,
            unrecovered_failures,
            p99_ms,
            error_rate: error_rate.clamp(0.0, 1.0),
        }
    }

    fn lock_inner(&self) -> hotpath::wrap::std::sync::MutexGuard<'_, CollectorInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records a step execution in the streaming histograms and returns `Some(result)`
    /// if the trace row should be persisted under the active `trace_mode` and safety cap.
    pub fn record_step(&self, protocol: &str, result: StepResult) -> Option<StepResult> {
        let mut inner = self.lock_inner();
        let step_label = if result.step_name.is_empty() {
            result.task_id.clone()
        } else {
            result.step_name.clone()
        };
        let proto_label = if protocol.trim().is_empty() {
            "unknown".to_string()
        } else {
            protocol.trim().to_string()
        };

        let is_failed = match &result.status {
            StepStatus::Skipped(reason) => {
                *inner.skip_reasons.entry(reason.clone()).or_default() += 1;
                if !matches!(inner.trace_mode, TraceMode::Full) {
                    return None;
                }
                if inner.stored_trace_count >= inner.max_stored_traces {
                    inner.step_traces_truncated = true;
                    return None;
                }
                inner.stored_trace_count += 1;
                return Some(result);
            }
            StepStatus::Success => {
                inner.passed_steps += 1;
                false
            }
            StepStatus::Failed(reason) => {
                inner.failed_steps += 1;
                inner.failure_groups.record(
                    Some(&step_label),
                    reason,
                    Some(result.vu_id),
                    Some(result.executed_at),
                );
                true
            }
        };
        let _ = inner.overall_histogram.record(result.latency_ms);
        inner.total_steps += 1;
        if let Some(window) = inner.adaptive_window.as_mut() {
            let _ = window.histogram.record(result.latency_ms);
            window.samples += 1;
            if is_failed {
                window.failed_steps += 1;
            }
        }
        inner.min_latency_ms = Some(
            inner
                .min_latency_ms
                .map_or(result.latency_ms, |m| m.min(result.latency_ms)),
        );
        inner.max_latency_ms = inner.max_latency_ms.max(result.latency_ms);
        inner.sum_latency_ms += u128::from(result.latency_ms);

        let step_agg = inner
            .step_latencies
            .entry(step_label.clone())
            .or_insert((0, 0));
        step_agg.0 += u128::from(result.latency_ms);
        step_agg.1 += 1;

        let vu = inner.vu_counters.entry(result.vu_id).or_default();
        if is_failed {
            vu.steps_failed += 1;
        } else {
            vu.steps_passed += 1;
        }
        vu.sum_latency_ms += u128::from(result.latency_ms);

        // Track unrecovered failures per (vu_id, task_id) across iterations with bounded memory.
        let attempt_key = (result.vu_id, result.task_id.clone());
        let prev_failed_to_commit = match inner.active_attempts.get_mut(&attempt_key) {
            Some(entry) => {
                if result.iteration > entry.0 {
                    let prev_failed = entry.2;
                    *entry = (result.iteration, result.retry_attempt, is_failed);
                    prev_failed
                } else {
                    if result.iteration == entry.0 && result.retry_attempt >= entry.1 {
                        *entry = (result.iteration, result.retry_attempt, is_failed);
                    }
                    false
                }
            }
            None => {
                inner.active_attempts.insert(
                    attempt_key,
                    (result.iteration, result.retry_attempt, is_failed),
                );
                false
            }
        };
        if prev_failed_to_commit {
            inner.committed_unrecovered_failures += 1;
        }

        if let Some(sample) = &result.tracked_metric {
            let acc = inner
                .custom_metrics
                .entry(sample.name.clone())
                .or_insert_with(|| MetricAcc::new(sample.is_boolean));
            acc.record(sample.value, sample.is_boolean, &sample.dimensions);
        }

        inner
            .pending_buckets
            .entry((step_label.clone(), proto_label))
            .or_insert_with(PendingBucketAcc::new)
            .record(&result);

        if let Some(diag) = &result.poll_diagnostics
            && inner.poll_diagnostics.len() < MAX_POLL_DIAGNOSTICS
        {
            inner.poll_diagnostics.push(diag.clone());
        }

        match inner.trace_mode {
            TraceMode::Off => None,
            TraceMode::FailuresOnly => {
                let StepStatus::Failed(reason) = &result.status else {
                    return None;
                };
                let sig = normalize_error_signature(&step_label, reason);
                let sig_count = inner.failure_sig_counts.get(&sig).copied().unwrap_or(0);
                if sig_count >= inner.max_failure_samples_per_sig {
                    return None;
                }
                if inner.stored_trace_count >= inner.max_stored_traces {
                    inner.step_traces_truncated = true;
                    return None;
                }
                inner.failure_sig_counts.insert(sig, sig_count + 1);
                inner.stored_trace_count += 1;
                inner.failures.push(FailureDetail {
                    step_name: step_label,
                    task_id: result.task_id.clone(),
                    vu_id: result.vu_id,
                    retry_attempt: result.retry_attempt,
                    reason: reason.clone(),
                    failure_class: result.failure_class.clone(),
                    error_kind: result.error_kind.clone(),
                    poll_diagnostics: result.poll_diagnostics.clone(),
                    context_before: result.context_before.clone(),
                    context_after: result.context_after.clone(),
                });
                Some(result)
            }
            TraceMode::Full => {
                if inner.stored_trace_count >= inner.max_stored_traces {
                    inner.step_traces_truncated = true;
                    return None;
                }
                inner.stored_trace_count += 1;
                if let StepStatus::Failed(reason) = &result.status {
                    inner.failures.push(FailureDetail {
                        step_name: step_label,
                        task_id: result.task_id.clone(),
                        vu_id: result.vu_id,
                        retry_attempt: result.retry_attempt,
                        reason: reason.clone(),
                        failure_class: result.failure_class.clone(),
                        error_kind: result.error_kind.clone(),
                        poll_diagnostics: result.poll_diagnostics.clone(),
                        context_before: result.context_before.clone(),
                        context_after: result.context_after.clone(),
                    });
                }
                Some(result)
            }
        }
    }

    /// Folds completed iteration unrecovered failure status for `vu_id` so `active_attempts`
    /// stays bounded across long-running duration tests.
    pub fn flush_vu_iteration(&self, vu_id: u32) {
        let mut inner = self.lock_inner();
        let keys: Vec<(u32, String)> = inner
            .active_attempts
            .keys()
            .filter(|(v, _)| *v == vu_id)
            .cloned()
            .collect();
        for key in keys {
            if let Some((_, _, failed)) = inner.active_attempts.remove(&key)
                && failed
            {
                inner.committed_unrecovered_failures += 1;
            }
        }
    }

    /// Returns `(passed_steps, failed_steps)` accumulated so far.
    #[must_use]
    pub fn step_totals(&self) -> (usize, usize) {
        let inner = self.lock_inner();
        (inner.passed_steps, inner.failed_steps)
    }

    /// Returns `(steps_passed, steps_failed, avg_latency_ms)` recorded for `vu_id`.
    #[must_use]
    pub fn vu_step_counts(&self, vu_id: u32) -> (usize, usize, f64) {
        let inner = self.lock_inner();
        let Some(c) = inner.vu_counters.get(&vu_id) else {
            return (0, 0, 0.0);
        };
        let total = c.steps_passed + c.steps_failed;
        let avg = if total == 0 {
            0.0
        } else {
            c.sum_latency_ms as f64 / total as f64
        };
        (c.steps_passed, c.steps_failed, avg)
    }

    /// Returns `true` if the per-run trace cap caused `StepResult` rows to be dropped.
    #[must_use]
    pub(crate) fn skip_reasons(&self) -> BTreeMap<String, u64> {
        self.lock_inner()
            .skip_reasons
            .iter()
            .map(|(k, v)| (k.clone(), *v as u64))
            .collect()
    }

    pub(crate) fn merge_skips(&self, counts: BTreeMap<String, u64>) {
        let mut inner = self.lock_inner();
        for (reason, count) in counts {
            *inner.skip_reasons.entry(reason).or_default() += count as usize;
        }
    }

    pub fn is_truncated(&self) -> bool {
        self.lock_inner().step_traces_truncated
    }

    /// Records a non-step VU, circuit-breaker, or business-rule failure into deduplicated groups.
    pub fn record_non_step_failure(
        &self,
        raw_message: &str,
        vu_id: Option<u32>,
        seen_at: Option<DateTime<Utc>>,
    ) {
        self.lock_inner()
            .failure_groups
            .record(None, raw_message, vu_id, seen_at);
    }

    /// Merges pre-aggregated [`FailureGroup`] slices from remote worker shards.
    pub fn merge_failure_groups(&self, groups: &[FailureGroup]) {
        self.lock_inner().failure_groups.merge_groups(groups);
    }

    /// Returns a snapshot of accumulated [`FailureGroup`]s sorted by descending frequency.
    #[must_use]
    pub fn failure_groups(&self) -> Vec<FailureGroup> {
        self.lock_inner().failure_groups.to_groups()
    }

    /// Returns how many `StepResult` trace rows were accepted for persistence.
    #[must_use]
    pub fn stored_trace_count(&self) -> usize {
        self.lock_inner().stored_trace_count
    }

    /// Drains pending per-step histogram and custom-metric deltas for shipping over gRPC.
    ///
    /// # Errors
    /// Returns an error if `HDRHistogram` V2 serialization fails.
    pub fn drain_metric_buckets(
        &self,
        shard_id: &str,
        worker_id: &str,
    ) -> Result<Vec<SerializedMetricBucket>> {
        let mut inner = self.lock_inner();
        let total_unrecovered = compute_total_unrecovered(&inner);
        let mut unrecovered_delta =
            total_unrecovered.saturating_sub(inner.drained_unrecovered_reported) as u64;
        inner.drained_unrecovered_reported =
            inner.drained_unrecovered_reported.max(total_unrecovered);

        let drained = std::mem::take(&mut inner.pending_buckets);
        let mut out = Vec::with_capacity(drained.len());
        let mut serializer = V2DeflateSerializer::new();

        for ((step_name, protocol), bucket) in drained {
            let mut buf = Vec::new();
            serializer
                .serialize(&bucket.histogram, &mut buf)
                .context("failed to serialize HDRHistogram bucket")?;

            let custom_metrics = bucket
                .custom_metrics
                .into_iter()
                .map(|(name, acc)| CustomMetricDelta {
                    name,
                    is_boolean: acc.all_boolean,
                    count: acc.overall.count,
                    sum: acc.overall.sum,
                    min: acc.overall.min,
                    max: acc.overall.max,
                    by_dimension: acc
                        .by_dim
                        .into_iter()
                        .map(|(dimensions, st)| CustomMetricDimensionDelta {
                            dimensions,
                            count: st.count,
                            sum: st.sum,
                            min: st.min,
                            max: st.max,
                        })
                        .collect(),
                })
                .collect();

            let bucket_unrecovered = std::mem::take(&mut unrecovered_delta);
            out.push(SerializedMetricBucket {
                shard_id: shard_id.to_string(),
                worker_id: worker_id.to_string(),
                step_name,
                protocol,
                passed_count: bucket.passed_count,
                failed_count: bucket.failed_count,
                unrecovered_failures: bucket_unrecovered,
                min_latency_ms: bucket.min_latency_ms.unwrap_or(0),
                max_latency_ms: bucket.max_latency_ms,
                sum_latency_ms: bucket.sum_latency_ms,
                histogram_v2_deflate: buf,
                custom_metrics,
            });
        }

        Ok(out)
    }

    /// Merges a [`SerializedMetricBucket`] received from a worker shard into this collector.
    ///
    /// # Errors
    /// Returns an error if the compressed `HDRHistogram` payload is invalid or cannot be merged.
    pub fn merge_serialized_bucket(&self, bucket: &SerializedMetricBucket) -> Result<()> {
        let mut cursor = Cursor::new(&bucket.histogram_v2_deflate);
        let hist: Histogram<u64> = Deserializer::new()
            .deserialize(&mut cursor)
            .context("failed to deserialize HDRHistogram bucket")?;

        let mut inner = self.lock_inner();
        let step_count = (bucket.passed_count + bucket.failed_count) as usize;
        inner
            .overall_histogram
            .add(&hist)
            .context("failed to merge HDRHistogram bucket")?;

        inner.total_steps += step_count;
        inner.passed_steps += bucket.passed_count as usize;
        inner.failed_steps += bucket.failed_count as usize;
        inner.committed_unrecovered_failures += bucket.unrecovered_failures as usize;

        if step_count > 0 {
            inner.min_latency_ms = Some(
                inner
                    .min_latency_ms
                    .map_or(bucket.min_latency_ms, |m| m.min(bucket.min_latency_ms)),
            );
            inner.max_latency_ms = inner.max_latency_ms.max(bucket.max_latency_ms);
            inner.sum_latency_ms += u128::from(bucket.sum_latency_ms);

            let step_agg = inner
                .step_latencies
                .entry(bucket.step_name.clone())
                .or_insert((0, 0));
            step_agg.0 += u128::from(bucket.sum_latency_ms);
            step_agg.1 += step_count;
        }

        for cm in &bucket.custom_metrics {
            let acc = inner
                .custom_metrics
                .entry(cm.name.clone())
                .or_insert_with(|| MetricAcc::new(cm.is_boolean));
            acc.all_boolean &= cm.is_boolean;
            acc.overall.merge(&ScalarStats {
                count: cm.count,
                sum: cm.sum,
                min: cm.min,
                max: cm.max,
            });
            for dim in &cm.by_dimension {
                acc.merge_dim_stats(
                    dim.dimensions.clone(),
                    &ScalarStats {
                        count: dim.count,
                        sum: dim.sum,
                        min: dim.min,
                        max: dim.max,
                    },
                );
            }
        }

        Ok(())
    }

    /// Produces a [`RunSummary`] from the streaming histogram and optional operational metadata.
    #[must_use]
    pub fn to_run_summary(&self, meta: Option<&RunOperationalStats>) -> RunSummary {
        let inner = self.lock_inner();
        let total_steps = inner.total_steps;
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
        let step_traces_truncated =
            inner.step_traces_truncated || meta.is_some_and(|m| m.step_traces_truncated);
        let circuit_breaker = meta.and_then(|m| m.circuit_breaker.clone());

        let throughput_steps_per_sec = meta.map(|m| {
            if total_steps == 0 {
                0.0
            } else {
                total_steps as f64 / (m.elapsed_ms.max(1) as f64 / 1000.0)
            }
        });

        let custom_metrics: Vec<CustomMetricSummary> = inner
            .custom_metrics
            .iter()
            .map(|(name, acc)| acc.clone().finish(name.clone()))
            .collect();

        if total_steps == 0 {
            return RunSummary {
                skipped_steps: inner.skip_reasons.values().sum(),
                skip_reasons: inner.skip_reasons.clone(),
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
                failures: inner.failures.clone(),
                failure_groups: inner.failure_groups.to_groups(),
                poll_diagnostics: inner.poll_diagnostics.clone(),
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
            };
        }

        let unrecovered_failures = compute_total_unrecovered(&inner);
        let avg_latency_ms = inner.sum_latency_ms as f64 / total_steps as f64;
        let error_rate = inner.failed_steps as f64 / total_steps as f64;

        RunSummary {
            skipped_steps: inner.skip_reasons.values().sum(),
            skip_reasons: inner.skip_reasons.clone(),
            total_steps,
            passed_steps: inner.passed_steps,
            failed_steps: inner.failed_steps,
            unrecovered_failures,
            error_rate,
            min_latency_ms: inner.min_latency_ms.unwrap_or(0),
            avg_latency_ms,
            p50_latency_ms: inner.overall_histogram.value_at_quantile(0.50),
            p95_latency_ms: inner.overall_histogram.value_at_quantile(0.95),
            p99_latency_ms: inner.overall_histogram.value_at_quantile(0.99),
            max_latency_ms: inner.max_latency_ms,
            failures: inner.failures.clone(),
            failure_groups: inner.failure_groups.to_groups(),
            poll_diagnostics: inner.poll_diagnostics.clone(),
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

    /// Returns `(step_name, avg_latency_ms)` snapshots across recorded steps for analytical sinks.
    #[must_use]
    pub fn step_latency_snapshots(&self) -> Vec<(String, f64)> {
        let inner = self.lock_inner();
        inner
            .step_latencies
            .iter()
            .map(|(name, (sum_ms, count))| {
                let avg = if *count == 0 {
                    0.0
                } else {
                    *sum_ms as f64 / *count as f64
                };
                (name.clone(), avg)
            })
            .collect()
    }
}

fn new_histogram() -> Histogram<u64> {
    Histogram::<u64>::new(3).expect("sigfig=3 is always valid for HDRHistogram")
}

fn compute_total_unrecovered(inner: &CollectorInner) -> usize {
    let active_failed = inner
        .active_attempts
        .values()
        .filter(|(_, _, failed)| *failed)
        .count();
    inner.committed_unrecovered_failures + active_failed
}

/// Normalizes `(step_name, reason)` to group identical error types cleanly.
#[must_use]
pub fn normalize_error_signature(step_name: &str, reason: &str) -> (String, String) {
    let first_line = reason.lines().next().unwrap_or("").trim();
    let truncated: String = first_line.chars().take(MAX_ERROR_SIGNATURE_LEN).collect();
    (step_name.to_string(), truncated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::state::TrackedMetricSample;
    use chrono::Utc;

    fn make_step(
        vu_id: u32,
        iteration: u64,
        task_id: &str,
        step_name: &str,
        retry_attempt: u32,
        latency_ms: u64,
        status: StepStatus,
    ) -> StepResult {
        StepResult {
            run_id: "run-collector".to_string(),
            vu_id,
            iteration,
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
    fn test_hdr_histogram_merging_across_three_shards_and_zero_latency() {
        let baseline = StepTelemetryCollector::new("off");
        let shards = [
            StepTelemetryCollector::new("off"),
            StepTelemetryCollector::new("off"),
            StepTelemetryCollector::new("off"),
        ];

        for i in 0..300u64 {
            let latency = if i == 0 { 0 } else { (i % 100) * 5 };
            let status = if i % 10 == 0 {
                StepStatus::Failed("boom".to_string())
            } else {
                StepStatus::Success
            };
            let mut r = make_step((i % 3) as u32, i / 3, "t1", "checkout", 1, latency, status);
            r.tracked_metric = Some(TrackedMetricSample {
                name: "orders".to_string(),
                value: 2.0,
                is_boolean: false,
                dimensions: [("region".to_string(), "us-east".to_string())].into(),
            });
            baseline.record_step("https", r.clone());
            shards[(i % 3) as usize].record_step("https", r);
        }

        let merged = StepTelemetryCollector::new("off");
        for (idx, shard) in shards.iter().enumerate() {
            let buckets = shard
                .drain_metric_buckets(&format!("shard-{idx}"), &format!("worker-{idx}"))
                .unwrap();
            assert_eq!(buckets.len(), 1);
            for bucket in &buckets {
                merged.merge_serialized_bucket(bucket).unwrap();
            }
            // Second drain should be empty.
            assert!(
                shard
                    .drain_metric_buckets(&format!("shard-{idx}"), &format!("worker-{idx}"))
                    .unwrap()
                    .is_empty()
            );
        }

        let expected = baseline.to_run_summary(None);
        let actual = merged.to_run_summary(None);
        assert_eq!(actual.total_steps, 300);
        assert_eq!(actual.passed_steps, expected.passed_steps);
        assert_eq!(actual.failed_steps, expected.failed_steps);
        assert_eq!(actual.unrecovered_failures, expected.unrecovered_failures);
        assert_eq!(actual.min_latency_ms, 0);
        assert_eq!(actual.max_latency_ms, expected.max_latency_ms);
        assert!((actual.avg_latency_ms - expected.avg_latency_ms).abs() < 1e-9);
        assert_eq!(actual.p50_latency_ms, expected.p50_latency_ms);
        assert_eq!(actual.p95_latency_ms, expected.p95_latency_ms);
        assert_eq!(actual.p99_latency_ms, expected.p99_latency_ms);
        assert_eq!(actual.custom_metrics.len(), 1);
        assert_eq!(actual.custom_metrics[0].count, 300);
        assert!((actual.custom_metrics[0].sum - 600.0).abs() < 1e-9);
    }

    #[test]
    fn test_trace_mode_off_drops_all_rows_and_preserves_summary() {
        let collector = StepTelemetryCollector::new("off");
        let mut r1 = make_step(0, 0, "t1", "login", 1, 12, StepStatus::Success);
        r1.tracked_metric = Some(TrackedMetricSample {
            name: "login_ok".to_string(),
            value: 1.0,
            is_boolean: true,
            dimensions: HashMap::new(),
        });
        let r2 = make_step(
            0,
            1,
            "t1",
            "login",
            1,
            40,
            StepStatus::Failed("503 service unavailable".to_string()),
        );

        assert!(collector.record_step("https", r1).is_none());
        assert!(collector.record_step("https", r2).is_none());
        assert_eq!(collector.stored_trace_count(), 0);
        assert!(!collector.is_truncated());

        let summary = collector.to_run_summary(None);
        assert_eq!(summary.total_steps, 2);
        assert_eq!(summary.passed_steps, 1);
        assert_eq!(summary.failed_steps, 1);
        assert_eq!(summary.min_latency_ms, 12);
        assert_eq!(summary.max_latency_ms, 40);
        assert_eq!(summary.custom_metrics.len(), 1);
        assert_eq!(summary.custom_metrics[0].name, "login_ok");
    }

    #[test]
    fn test_trace_mode_failures_only_caps_per_error_signature() {
        let collector = StepTelemetryCollector::new("failures_only");

        for i in 0..10u64 {
            let ok = make_step(0, i, "t1", "get_item", 1, 5, StepStatus::Success);
            assert!(collector.record_step("https", ok).is_none());
        }

        let mut kept_err_a = 0;
        let mut kept_err_b = 0;
        for i in 0..10u64 {
            let fa = make_step(
                0,
                i,
                "t2",
                "pay",
                1,
                20,
                StepStatus::Failed("HTTP 500 Internal Server Error".to_string()),
            );
            if collector.record_step("https", fa).is_some() {
                kept_err_a += 1;
            }
            let fb = make_step(
                0,
                i,
                "t3",
                "pay",
                1,
                25,
                StepStatus::Failed("Connection refused".to_string()),
            );
            if collector.record_step("https", fb).is_some() {
                kept_err_b += 1;
            }
        }

        assert_eq!(kept_err_a, MAX_FAILURE_SAMPLES_PER_SIGNATURE);
        assert_eq!(kept_err_b, MAX_FAILURE_SAMPLES_PER_SIGNATURE);
        assert_eq!(collector.stored_trace_count(), 10);
        assert!(!collector.is_truncated());

        let summary = collector.to_run_summary(None);
        assert_eq!(summary.total_steps, 30);
        assert_eq!(summary.passed_steps, 10);
        assert_eq!(summary.failed_steps, 20);
        assert_eq!(summary.failures.len(), 10);
    }

    #[test]
    fn test_trace_mode_full_truncates_at_cap_and_preserves_counts() {
        let collector = StepTelemetryCollector::new("full").with_max_stored_traces(5);

        let mut stored = 0;
        for i in 0..12u64 {
            let r = make_step(0, i, "t1", "ping", 1, 10 + i, StepStatus::Success);
            if collector.record_step("https", r).is_some() {
                stored += 1;
            }
        }

        assert_eq!(stored, 5);
        assert_eq!(collector.stored_trace_count(), 5);
        assert!(collector.is_truncated());

        let summary = collector.to_run_summary(None);
        assert_eq!(summary.total_steps, 12);
        assert_eq!(summary.passed_steps, 12);
        assert!(summary.step_traces_truncated);
    }

    #[test]
    fn test_custom_metric_dimension_cardinality_cap_folds_into_other() {
        let collector = StepTelemetryCollector::new("off");
        for i in 0..250u64 {
            let mut r = make_step(0, i, "t1", "event", 1, 5, StepStatus::Success);
            r.tracked_metric = Some(TrackedMetricSample {
                name: "events".to_string(),
                value: 1.0,
                is_boolean: false,
                dimensions: [("tenant".to_string(), format!("t-{i}"))].into(),
            });
            collector.record_step("https", r);
        }

        let summary = collector.to_run_summary(None);
        let metric = &summary.custom_metrics[0];
        assert_eq!(metric.count, 250);
        assert_eq!(metric.by_dimension.len(), MAX_CUSTOM_METRIC_DIMENSIONS + 1);
        let other = metric
            .by_dimension
            .iter()
            .find(|d| d.dimensions.get(OTHER_DIMENSION_KEY).map(String::as_str) == Some("true"))
            .expect("overflow dimensions must fold into _other");
        assert_eq!(other.count, 50);
    }

    #[test]
    fn test_flush_vu_iteration_bounds_memory_and_preserves_unrecovered_count() {
        let collector = StepTelemetryCollector::new("off");

        // Iteration 0: attempt 1 fails, attempt 2 succeeds -> 0 unrecovered.
        collector.record_step(
            "https",
            make_step(0, 0, "t1", "s1", 1, 10, StepStatus::Failed("503".into())),
        );
        collector.record_step(
            "https",
            make_step(0, 0, "t1", "s1", 2, 11, StepStatus::Success),
        );
        collector.flush_vu_iteration(0);

        // Iteration 1: attempt 1 fails and stays unrecovered.
        collector.record_step(
            "https",
            make_step(0, 1, "t1", "s1", 1, 15, StepStatus::Failed("500".into())),
        );
        collector.flush_vu_iteration(0);

        // Iteration 2: stays active without explicit flush, also fails.
        collector.record_step(
            "https",
            make_step(0, 2, "t1", "s1", 1, 20, StepStatus::Failed("502".into())),
        );

        let summary = collector.to_run_summary(None);
        assert_eq!(summary.total_steps, 4);
        assert_eq!(summary.failed_steps, 3);
        assert_eq!(summary.unrecovered_failures, 2);
        assert_eq!(collector.vu_step_counts(0), (1, 3, 14.0));
    }

    #[test]
    fn test_trace_mode_off_populates_deduplicated_failure_groups() {
        let collector = StepTelemetryCollector::new("off");
        for vu in 0..10u32 {
            let step = make_step(
                vu,
                0,
                "t1",
                "checkout",
                1,
                15,
                StepStatus::Failed(format!(
                    "HTTP 503 Unavailable req=550e8400-e29b-41d4-a716-44665544{:04x}",
                    vu
                )),
            );
            assert!(collector.record_step("https", step).is_none());
        }
        for vu in 10..15u32 {
            let step = make_step(vu, 0, "t1", "checkout", 1, 8, StepStatus::Success);
            assert!(collector.record_step("https", step).is_none());
        }

        let summary = collector.to_run_summary(None);
        assert!(summary.failures.is_empty());
        assert_eq!(summary.passed_steps, 5);
        assert_eq!(summary.failed_steps, 10);
        assert_eq!(summary.failure_groups.len(), 1);
        assert_eq!(summary.failure_groups[0].count, 10);
        assert_eq!(summary.failure_groups[0].affected_vu_count, 10);
        assert_eq!(
            summary.failure_groups[0].step_name.as_deref(),
            Some("checkout")
        );
        assert_eq!(
            summary.failure_groups[0].signature,
            "HTTP 503 Unavailable req=<uuid>"
        );
    }
}
