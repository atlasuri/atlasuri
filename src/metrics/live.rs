use crate::admin::metrics::PrometheusMetrics;
use crate::engine::config::LiveStatsInterval;
use crate::engine::data_source::DataSourceRegistry;
use crate::engine::state::{
    DataFeedProgress, DurationProgress, ExecutionPlan, ResourceUsageStats, RunOperationalStats,
    RunProgress, RunState, VuProgress, VuStats,
};
use crate::engine::storage::{ArtifactStore, ControlPlaneStore, MetricsStore, SqlStore};
use crate::metrics::{FailureGroup, RunSummary, StepTelemetryCollector};
use anyhow::Result;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::broadcast;
use tracing::warn;

/// Callback returning a point-in-time [`ResourceUsageStats`] snapshot without stopping sampling.
pub type ResourceSnapshotFn = Arc<dyn Fn() -> ResourceUsageStats + Send + Sync>;

/// Callback returning a point-in-time [`AdaptiveLoadSummary`] snapshot for live telemetry.
pub type AdaptiveSnapshotFn =
    Arc<dyn Fn() -> crate::engine::adaptive_controller::AdaptiveLoadSummary + Send + Sync>;

/// Live per-shard / per-run metadata serialized inside `shard_live:<shard_id>` run artifacts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ShardLiveMetaArtifact {
    #[serde(default)]
    pub skip_reasons: BTreeMap<String, u64>,
    #[serde(default)]
    pub vu_stats: Vec<VuStats>,
    #[serde(default)]
    pub resources: ResourceUsageStats,
    #[serde(default)]
    pub step_traces_truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failure_groups: Vec<FailureGroup>,
}

#[derive(Debug, Clone)]
struct LiveVuEntry {
    vu_id: u32,
    state: String,
    started_at: DateTime<Utc>,
    completed_at: Option<DateTime<Utc>>,
    elapsed_ms: Option<u64>,
}

/// Thread-safe tracker recording live VU states for both local runs and distributed shards.
#[derive(Debug)]
pub struct LiveVuTracker {
    entries: Mutex<Vec<LiveVuEntry>>,
}

impl LiveVuTracker {
    /// Initializes VU tracking entries for `[vu_start, vu_end)` using initial states.
    #[must_use]
    pub fn new(initial: Vec<(u32, String, DateTime<Utc>)>) -> Self {
        let entries = initial
            .into_iter()
            .map(|(vu_id, state, started_at)| LiveVuEntry {
                vu_id,
                state,
                started_at,
                completed_at: None,
                elapsed_ms: None,
            })
            .collect();
        Self {
            entries: Mutex::new(entries),
        }
    }

    /// Marks `vu_id` as `Running` with its actual launch timestamp.
    pub fn mark_running(&self, vu_id: u32, started_at: DateTime<Utc>) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.iter_mut().find(|e| e.vu_id == vu_id) {
            entry.state = "Running".to_string();
            entry.started_at = started_at;
        }
    }

    /// Marks `vu_id` with its terminal state and timing.
    pub fn mark_finished(
        &self,
        vu_id: u32,
        state: &str,
        started_at: DateTime<Utc>,
        completed_at: DateTime<Utc>,
        elapsed_ms: u64,
    ) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.iter_mut().find(|e| e.vu_id == vu_id) {
            entry.state = state.to_string();
            entry.started_at = started_at;
            entry.completed_at = Some(completed_at);
            entry.elapsed_ms = Some(elapsed_ms);
        }
    }

    /// Builds a live `VuStats` snapshot combined with per-VU step counts from `collector`.
    #[must_use]
    pub fn snapshot_vu_stats(
        &self,
        collector: &StepTelemetryCollector,
        now: DateTime<Utc>,
    ) -> Vec<VuStats> {
        let entries = {
            let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let mut out: Vec<VuStats> = entries
            .into_iter()
            .map(|e| {
                let (passed, failed, avg_latency_ms) = collector.vu_step_counts(e.vu_id);
                let elapsed_ms = e.elapsed_ms.unwrap_or_else(|| {
                    if e.state == "Pending" {
                        0
                    } else {
                        u64::try_from((now - e.started_at).num_milliseconds().max(0)).unwrap_or(0)
                    }
                });
                VuStats {
                    vu_id: e.vu_id,
                    state: e.state,
                    started_at: e.started_at,
                    completed_at: e.completed_at,
                    elapsed_ms,
                    steps_passed: passed,
                    steps_failed: failed,
                    avg_latency_ms,
                }
            })
            .collect();
        out.sort_by_key(|v| v.vu_id);
        out
    }

    /// Summarizes live VU counts across all tracked entries.
    #[must_use]
    pub fn vu_progress(&self) -> VuProgress {
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        summarize_vu_states(guard.iter().map(|e| e.state.as_str()))
    }
}

/// Shared live state handle attached to an active Worker shard for 5s heartbeat reporting.
#[derive(Clone)]
pub struct LiveShardHandle {
    pub collector: Arc<StepTelemetryCollector>,
    pub vu_tracker: Arc<LiveVuTracker>,
    pub resource_snapshot: ResourceSnapshotFn,
    pub active_vu_counter: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl LiveShardHandle {
    /// Captures a serialized [`ShardLiveMetaArtifact`] for heartbeat transport.
    #[must_use]
    pub fn capture_artifact(&self, now: DateTime<Utc>) -> ShardLiveMetaArtifact {
        ShardLiveMetaArtifact {
            skip_reasons: self.collector.skip_reasons(),
            vu_stats: self.vu_tracker.snapshot_vu_stats(&self.collector, now),
            resources: (self.resource_snapshot)(),
            step_traces_truncated: self.collector.is_truncated(),
            failure_groups: self.collector.failure_groups(),
        }
    }
}

/// Active in-process `RunManager` handle registered for immediate live snapshots and SSE push.
pub struct ActiveLiveRun {
    pub run_id: String,
    pub plan: Arc<ExecutionPlan>,
    pub started_at: DateTime<Utc>,
    pub collector: Arc<StepTelemetryCollector>,
    pub vu_tracker: Arc<LiveVuTracker>,
    pub data_sources: Option<Arc<DataSourceRegistry>>,
    pub resource_snapshot: ResourceSnapshotFn,
    pub replayed_from_run_id: Option<String>,
    pub resolved_global_variables: BTreeMap<String, serde_json::Value>,
    pub secret_variable_names: Vec<String>,
    pub adaptive_snapshot: Option<AdaptiveSnapshotFn>,
}

#[derive(Debug, Clone)]
struct RollingSample {
    captured_at: DateTime<Utc>,
    total_steps: usize,
    feed_rows_used: HashMap<String, u64>,
}

/// Process-local registry of active `RunManager` runs and SSE broadcast channels.
pub struct LiveRunRegistry {
    active_runs: hotpath::wrap::std::sync::RwLock<HashMap<String, Arc<ActiveLiveRun>>>,
    channels: hotpath::wrap::std::sync::Mutex<HashMap<String, broadcast::Sender<RunSummary>>>,
    rolling_history: hotpath::wrap::std::sync::Mutex<HashMap<String, VecDeque<RollingSample>>>,
}

impl Default for LiveRunRegistry {
    fn default() -> Self {
        Self {
            active_runs: hotpath::rw_lock!(RwLock::new(HashMap::new()), label = "live_active_runs"),
            channels: hotpath::mutex!(Mutex::new(HashMap::new()), label = "live_sse_channels"),
            rolling_history: hotpath::mutex!(
                Mutex::new(HashMap::new()),
                label = "live_rolling_history"
            ),
        }
    }
}

impl LiveRunRegistry {
    /// Creates an empty live run registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an active local `RunManager` run.
    pub fn register_run(&self, handle: Arc<ActiveLiveRun>) {
        let run_id = handle.run_id.clone();
        let mut guard = self.active_runs.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(run_id, handle);
    }

    /// Unregisters a run upon completion/failure/cancellation and drops rolling history.
    pub fn unregister_run(&self, run_id: &str) {
        {
            let mut guard = self.active_runs.write().unwrap_or_else(|e| e.into_inner());
            guard.remove(run_id);
        }
        {
            let mut hist = self
                .rolling_history
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            hist.remove(run_id);
        }
    }

    /// Returns `true` if `run_id` is currently executing in-process.
    #[must_use]
    pub fn has_active_run(&self, run_id: &str) -> bool {
        let guard = self.active_runs.read().unwrap_or_else(|e| e.into_inner());
        guard.contains_key(run_id)
    }

    /// Subscribes to live/terminal `RunSummary` push events for `run_id`.
    #[must_use]
    pub fn subscribe(&self, run_id: &str) -> broadcast::Receiver<RunSummary> {
        let mut guard = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        let sender = guard
            .entry(run_id.to_string())
            .or_insert_with(|| broadcast::channel(32).0);
        sender.subscribe()
    }

    /// Broadcasts a `RunSummary` snapshot (or terminal summary) to all SSE subscribers.
    pub fn publish(&self, run_id: &str, summary: &RunSummary) {
        let sender_opt = {
            let guard = self.channels.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(run_id).cloned()
        };
        if let Some(sender) = sender_opt {
            let _ = sender.send(summary.clone());
        }
    }

    /// Removes closed broadcast channels for terminal runs with zero remaining subscribers.
    pub fn gc_channel(&self, run_id: &str) {
        let mut guard = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sender) = guard.get(run_id)
            && sender.receiver_count() == 0
        {
            guard.remove(run_id);
        }
    }

    /// Computes a live [`RunSummary`] directly from an active in-process `RunManager`.
    #[must_use]
    pub fn snapshot_local(
        &self,
        run_id: &str,
        interval: LiveStatsInterval,
        now: DateTime<Utc>,
    ) -> Option<RunSummary> {
        let handle = {
            let guard = self.active_runs.read().unwrap_or_else(|e| e.into_inner());
            guard.get(run_id).cloned()
        }?;

        let elapsed_ms =
            u64::try_from((now - handle.started_at).num_milliseconds().max(0)).unwrap_or(0);
        let resources = (handle.resource_snapshot)();
        let vu_stats = handle.vu_tracker.snapshot_vu_stats(&handle.collector, now);
        let vu_progress = summarize_vu_states(vu_stats.iter().map(|v| v.state.as_str()));
        let data_feeds = handle
            .data_sources
            .as_ref()
            .map(|ds| ds.progress_snapshot())
            .unwrap_or_default();

        let meta = RunOperationalStats {
            started_at: handle.started_at,
            completed_at: None,
            elapsed_ms,
            resources,
            vu_stats,
            business_rules: Vec::new(),
            replayed_from_run_id: handle.replayed_from_run_id.clone(),
            resolved_global_variables: handle.resolved_global_variables.clone(),
            secret_variable_names: handle.secret_variable_names.clone(),
            step_traces_truncated: handle.collector.is_truncated(),
            circuit_breaker: None,
        };

        let mut summary = handle.collector.to_run_summary(Some(&meta));
        let current_feed_rows: HashMap<String, u64> = data_feeds
            .iter()
            .map(|f| (f.source_name.clone(), f.rows_used))
            .collect();

        let (rolling_tps, rolling_feed_rates) = self.compute_and_record_rolling(
            run_id,
            now,
            interval,
            elapsed_ms,
            summary.total_steps,
            summary.throughput_steps_per_sec.unwrap_or(0.0),
            &current_feed_rows,
        );

        let progress = compute_run_progress(
            "Running",
            &handle.plan,
            elapsed_ms,
            data_feeds,
            vu_progress,
            &rolling_feed_rates,
        );

        summary.is_live = true;
        summary.snapshot_at = Some(now);
        summary.live_interval = Some(interval.as_str().to_string());
        summary.rolling_throughput_steps_per_sec = Some(rolling_tps);
        summary.progress = Some(progress);
        summary.adaptive_load = handle.adaptive_snapshot.as_ref().map(|f| f());
        Some(summary)
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_and_record_rolling(
        &self,
        run_id: &str,
        now: DateTime<Utc>,
        interval: LiveStatsInterval,
        elapsed_ms: u64,
        total_steps: usize,
        cumulative_tps: f64,
        current_feed_rows: &HashMap<String, u64>,
    ) -> (f64, HashMap<String, f64>) {
        let mut guard = self
            .rolling_history
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let samples = guard.entry(run_id.to_string()).or_default();

        let window = ChronoDuration::from_std(interval.as_duration())
            .unwrap_or_else(|_| ChronoDuration::seconds(60));
        let cutoff = now - window;

        // Choose the sample closest to `now - interval` (or the oldest sample available if run < interval).
        let anchor = samples
            .iter()
            .rev()
            .find(|s| s.captured_at <= cutoff)
            .or_else(|| samples.front());

        let (rolling_tps, rolling_feed_rates) = if let Some(prev) = anchor {
            let dt_ms = (now - prev.captured_at).num_milliseconds();
            if dt_ms >= 200 {
                let dt_secs = dt_ms as f64 / 1000.0;
                let step_delta = total_steps.saturating_sub(prev.total_steps);
                let tps = step_delta as f64 / dt_secs;
                let mut feed_rates = HashMap::new();
                for (src, &cur_rows) in current_feed_rows {
                    let prev_rows = prev.feed_rows_used.get(src).copied().unwrap_or(0);
                    let delta_rows = cur_rows.saturating_sub(prev_rows);
                    if delta_rows > 0 {
                        feed_rates.insert(src.clone(), delta_rows as f64 / dt_secs);
                    }
                }
                (tps, feed_rates)
            } else {
                let mut feed_rates = HashMap::new();
                let secs = (elapsed_ms.max(1) as f64) / 1000.0;
                for (src, &cur_rows) in current_feed_rows {
                    if cur_rows > 0 {
                        feed_rates.insert(src.clone(), cur_rows as f64 / secs);
                    }
                }
                (cumulative_tps, feed_rates)
            }
        } else {
            let mut feed_rates = HashMap::new();
            let secs = (elapsed_ms.max(1) as f64) / 1000.0;
            for (src, &cur_rows) in current_feed_rows {
                if cur_rows > 0 {
                    feed_rates.insert(src.clone(), cur_rows as f64 / secs);
                }
            }
            (cumulative_tps, feed_rates)
        };

        let should_push = samples
            .back()
            .is_none_or(|last| (now - last.captured_at).num_milliseconds() >= 500);
        if should_push {
            samples.push_back(RollingSample {
                captured_at: now,
                total_steps,
                feed_rows_used: current_feed_rows.clone(),
            });
            while samples.len() > 64 {
                samples.pop_front();
            }
        }

        (rolling_tps, rolling_feed_rates)
    }
}

/// Summarizes VU counts across a slice of state strings.
#[must_use]
pub fn summarize_vu_states<'a>(states: impl IntoIterator<Item = &'a str>) -> VuProgress {
    let mut progress = VuProgress::default();
    for state in states {
        progress.total += 1;
        match state {
            "Pending" => progress.pending += 1,
            "Running" => progress.active += 1,
            "Completed" => progress.completed += 1,
            "Failed" | "TimedOut" => progress.failed += 1,
            "Stopped" => progress.stopped += 1,
            "Skipped (CB)" => progress.skipped_cb += 1,
            "Aborted (CB)" => progress.aborted_cb += 1,
            "Cancelled" => progress.cancelled += 1,
            _ => progress.pending += 1,
        }
    }
    progress
}

/// Computes phase, duration progress, data-feed progress, VU progress, and ETA.
#[must_use]
pub fn compute_run_progress(
    state_str: &str,
    plan: &ExecutionPlan,
    elapsed_ms: u64,
    data_feeds: Vec<DataFeedProgress>,
    vus: VuProgress,
    rolling_feed_rates: &HashMap<String, f64>,
) -> RunProgress {
    let ramp_up_ms = plan.config.ramp_up.as_ref().map_or(0, |r| r.duration_ms);
    let duration = plan.config.run_duration_ms.map(|steady_ms| {
        let target_duration_ms = ramp_up_ms.saturating_add(steady_ms);
        let remaining_ms = target_duration_ms.saturating_sub(elapsed_ms);
        let percent_complete = if target_duration_ms == 0 {
            100.0
        } else {
            ((elapsed_ms as f64 / target_duration_ms as f64) * 100.0).clamp(0.0, 100.0)
        };
        DurationProgress {
            elapsed_ms,
            target_duration_ms,
            ramp_up_ms,
            steady_state_ms: steady_ms,
            remaining_ms,
            percent_complete,
        }
    });

    let phase = match state_str {
        "Completed" => "completed",
        "Failed" => "failed",
        "Cancelled" => "cancelled",
        "Queued" => "queued",
        "Submitted" | "Compiling" => "pending",
        _ => {
            if let Some(ref dur) = duration {
                if elapsed_ms < dur.ramp_up_ms {
                    "ramp_up"
                } else if elapsed_ms < dur.target_duration_ms {
                    "steady_state"
                } else {
                    "draining"
                }
            } else if vus.total > 0 && vus.active == 0 && vus.pending == vus.total {
                "pending"
            } else if vus.total > 0
                && vus.active == 0
                && vus.pending == 0
                && (vus.completed + vus.failed + vus.stopped + vus.cancelled) >= vus.total
            {
                "draining"
            } else if ramp_up_ms > 0 && elapsed_ms < ramp_up_ms {
                "ramp_up"
            } else {
                "steady_state"
            }
        }
    }
    .to_string();

    let duration_eta_ms = duration.as_ref().map(|d| d.remaining_ms);
    let mut feed_eta_ms: Option<u64> = None;
    let mut max_finite_feed_pct: Option<f64> = None;

    for feed in &data_feeds {
        if let Some(pct) = feed.percent_complete {
            max_finite_feed_pct = Some(max_finite_feed_pct.map_or(pct, |cur| cur.max(pct)));
        }
        let Some(remaining) = feed.rows_remaining else {
            continue;
        };
        if remaining == 0 {
            feed_eta_ms = Some(0);
            continue;
        }
        let rolling_rate = rolling_feed_rates
            .get(&feed.source_name)
            .copied()
            .filter(|r| r.is_finite() && *r > 0.0);
        let cumulative_rate = if feed.rows_used > 0 && elapsed_ms > 0 {
            Some(feed.rows_used as f64 / (elapsed_ms as f64 / 1000.0))
        } else {
            None
        };
        if let Some(rate) = rolling_rate.or(cumulative_rate) {
            let eta = ((remaining as f64 / rate) * 1000.0).ceil() as u64;
            feed_eta_ms = Some(feed_eta_ms.map_or(eta, |cur| cur.min(eta)));
        }
    }

    let (eta_ms, limiting_factor) = match (duration_eta_ms, feed_eta_ms) {
        (Some(d), Some(f)) => {
            if f <= d {
                (Some(f), Some("data_feed".to_string()))
            } else {
                (Some(d), Some("duration".to_string()))
            }
        }
        (Some(d), None) => (Some(d), Some("duration".to_string())),
        (None, Some(f)) => (Some(f), Some("data_feed".to_string())),
        (None, None) => (None, None),
    };

    let overall_percent = if matches!(state_str, "Completed" | "Failed" | "Cancelled") {
        Some(100.0)
    } else {
        match limiting_factor.as_deref() {
            Some("data_feed") => {
                max_finite_feed_pct.or_else(|| duration.as_ref().map(|d| d.percent_complete))
            }
            Some("duration") => duration.as_ref().map(|d| d.percent_complete),
            _ => {
                if let Some(pct) = max_finite_feed_pct {
                    Some(pct)
                } else if vus.total > 0 {
                    let done = vus.completed + vus.failed + vus.stopped + vus.cancelled;
                    Some(((done as f64 / vus.total as f64) * 100.0).clamp(0.0, 100.0))
                } else {
                    None
                }
            }
        }
    };

    RunProgress {
        phase,
        overall_percent,
        eta_ms,
        limiting_factor,
        duration,
        data_feeds,
        vus,
    }
}

/// Builds a live [`RunSummary`] from persisted SQL state (`metric_buckets`, `run_shards`, `run_artifacts`, `data_feed_leases`).
#[hotpath::measure]
pub async fn build_live_summary_from_store(
    store: &SqlStore,
    run_id: &str,
    interval: LiveStatsInterval,
    now: DateTime<Utc>,
) -> Result<Option<RunSummary>> {
    let Some(plan_json) = store.get_run_async(run_id).await? else {
        return Ok(None);
    };
    let plan: ExecutionPlan = serde_json::from_str(&plan_json)?;

    let raw_state = store
        .get_run_state_async(run_id)
        .await?
        .unwrap_or_else(|| "\"Submitted\"".to_string());
    let run_state: RunState =
        serde_json::from_str(&raw_state).unwrap_or(RunState::Failed(raw_state.clone()));
    let state_label = match &run_state {
        RunState::Submitted => "Submitted",
        RunState::Compiling => "Compiling",
        RunState::Pending => "Pending",
        RunState::Queued => "Queued",
        RunState::Running => "Running",
        RunState::Completed => "Completed",
        RunState::Failed(_) => "Failed",
        RunState::Cancelled => "Cancelled",
    };

    if matches!(
        run_state,
        RunState::Completed | RunState::Failed(_) | RunState::Cancelled
    ) {
        if let Ok(Some(raw_summary)) = store.get_run_summary(run_id)
            && let Ok(parsed) = serde_json::from_str::<RunSummary>(&raw_summary)
            && !parsed.is_live
        {
            return Ok(Some(parsed));
        }
        return Ok(None);
    }

    let existing_meta: Option<RunOperationalStats> = store
        .get_run_meta(run_id)
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str(&s).ok());
    let run_started_at = existing_meta.as_ref().map_or(now, |m| m.started_at);
    let elapsed_ms = u64::try_from((now - run_started_at).num_milliseconds().max(0)).unwrap_or(0);

    let buckets = store.list_metric_buckets(run_id).await?;
    let collector = StepTelemetryCollector::new(&plan.config.trace_mode);
    let interval_chrono = ChronoDuration::from_std(interval.as_duration())
        .unwrap_or_else(|_| ChronoDuration::seconds(60));
    let cutoff = now - interval_chrono;
    let mut window_steps: u64 = 0;

    for b in &buckets {
        if let Ok(sb) = b.to_serialized_bucket() {
            let _ = collector.merge_serialized_bucket(&sb);
        }
        if b.bucket_start >= cutoff {
            window_steps =
                window_steps.saturating_add(b.passed_count.saturating_add(b.failed_count));
        }
    }

    let window_secs = (elapsed_ms as f64 / 1000.0)
        .min(interval.as_duration().as_secs_f64())
        .max(0.001);
    let rolling_tps = window_steps as f64 / window_secs;

    let shards = store.list_run_shards(run_id).await?;
    let artifacts = store.list_run_artifacts(run_id).await?;

    let mut shard_meta_by_id: HashMap<String, ShardLiveMetaArtifact> = HashMap::new();
    for art in &artifacts {
        if let Some(sid) = art.artifact_name.strip_prefix("shard_live:")
            && let Ok(parsed) = serde_json::from_slice::<ShardLiveMetaArtifact>(&art.bytes)
        {
            shard_meta_by_id.insert(sid.to_string(), parsed);
        }
    }
    for art in &artifacts {
        if let Some(sid) = art.artifact_name.strip_prefix("shard_meta:")
            && let Ok(parsed) = serde_json::from_slice::<ShardLiveMetaArtifact>(&art.bytes)
        {
            shard_meta_by_id.insert(sid.to_string(), parsed);
        }
    }

    let mut merged_vu_stats: Vec<VuStats> = Vec::new();
    let mut step_traces_truncated = false;
    let mut agg_res = ResourceUsageStats::default();
    let mut peak_cpu_max = 0.0f64;
    let mut peak_rss_max = 0.0f64;
    let mut avg_cpu_weighted = 0.0f64;
    let mut avg_rss_weighted = 0.0f64;
    let mut total_samples = 0usize;

    for meta in shard_meta_by_id.values() {
        collector.merge_skips(meta.skip_reasons.clone());
        collector.merge_failure_groups(&meta.failure_groups);
        merged_vu_stats.extend(meta.vu_stats.iter().cloned());
        step_traces_truncated |= meta.step_traces_truncated;
        if meta.resources.samples > 0 {
            total_samples += meta.resources.samples;
            avg_cpu_weighted += meta.resources.avg_cpu_pct * (meta.resources.samples as f64);
            avg_rss_weighted += meta.resources.avg_rss_mb * (meta.resources.samples as f64);
        }
        peak_cpu_max = peak_cpu_max.max(meta.resources.peak_cpu_pct);
        peak_rss_max = peak_rss_max.max(meta.resources.peak_rss_mb);
        agg_res.net_rx_bytes = agg_res
            .net_rx_bytes
            .saturating_add(meta.resources.net_rx_bytes);
        agg_res.net_tx_bytes = agg_res
            .net_tx_bytes
            .saturating_add(meta.resources.net_tx_bytes);
    }
    if total_samples > 0 {
        agg_res.avg_cpu_pct = avg_cpu_weighted / (total_samples as f64);
        agg_res.avg_rss_mb = avg_rss_weighted / (total_samples as f64);
        agg_res.peak_cpu_pct = peak_cpu_max;
        agg_res.peak_rss_mb = peak_rss_max;
        agg_res.samples = total_samples;
    }

    // Backfill Pending VU entries for shards that haven't reported yet.
    if merged_vu_stats.is_empty() {
        if let Some(meta) = &existing_meta
            && !meta.vu_stats.is_empty()
        {
            merged_vu_stats = meta.vu_stats.clone();
        } else {
            merged_vu_stats = (0..plan.config.virtual_users)
                .map(|vu_id| VuStats {
                    vu_id,
                    state: if matches!(run_state, RunState::Running) {
                        "Running".to_string()
                    } else {
                        "Pending".to_string()
                    },
                    started_at: run_started_at,
                    completed_at: None,
                    elapsed_ms: 0,
                    steps_passed: 0,
                    steps_failed: 0,
                    avg_latency_ms: 0.0,
                })
                .collect();
        }
    } else if !shards.is_empty() {
        let reported_vus: std::collections::HashSet<u32> =
            merged_vu_stats.iter().map(|v| v.vu_id).collect();
        for s in &shards {
            for vu_id in s.vu_start..s.vu_end {
                if !reported_vus.contains(&vu_id) {
                    merged_vu_stats.push(VuStats {
                        vu_id,
                        state: if s.status == "Failed" {
                            "Failed".to_string()
                        } else if s.status == "Cancelled" {
                            "Cancelled".to_string()
                        } else if s.status == "Completed" {
                            "Completed".to_string()
                        } else {
                            "Pending".to_string()
                        },
                        started_at: s.started_at.unwrap_or(run_started_at),
                        completed_at: s.completed_at,
                        elapsed_ms: 0,
                        steps_passed: 0,
                        steps_failed: 0,
                        avg_latency_ms: 0.0,
                    });
                }
            }
        }
    }
    merged_vu_stats.sort_by_key(|v| v.vu_id);

    let leases = store.list_run_data_feed_leases(run_id).await?;
    let data_feeds: Vec<DataFeedProgress> = leases
        .iter()
        .map(|l| {
            let rows_total = (l.total_scheduled != u64::MAX).then_some(l.total_scheduled);
            let rows_used = rows_total.map_or(l.next_cursor, |t| l.next_cursor.min(t));
            let rows_remaining = rows_total.map(|t| t.saturating_sub(rows_used));
            let percent_complete = rows_total.map(|t| {
                if t == 0 {
                    100.0
                } else {
                    ((rows_used as f64 / t as f64) * 100.0).clamp(0.0, 100.0)
                }
            });
            let exhausted = rows_remaining.is_some_and(|r| r == 0);
            DataFeedProgress {
                source_name: l.source_name.clone(),
                rows_used,
                rows_total,
                rows_remaining,
                percent_complete,
                exhausted,
            }
        })
        .collect();

    let mut rolling_feed_rates = HashMap::new();
    if !data_feeds.is_empty()
        && let Ok(past_snapshots) = store.list_live_snapshots(run_id, 16).await
    {
        let anchor = past_snapshots
            .iter()
            .find(|(ts, _, _)| *ts <= cutoff)
            .or_else(|| past_snapshots.last());
        if let Some((prev_ts, _, prev_json)) = anchor
            && let Ok(prev_summary) = serde_json::from_str::<RunSummary>(prev_json)
            && let Some(prev_prog) = prev_summary.progress
        {
            let dt_ms = (now - *prev_ts).num_milliseconds();
            if dt_ms >= 200 {
                let dt_secs = dt_ms as f64 / 1000.0;
                for cur in &data_feeds {
                    if let Some(prev_f) = prev_prog
                        .data_feeds
                        .iter()
                        .find(|f| f.source_name == cur.source_name)
                    {
                        let delta = cur.rows_used.saturating_sub(prev_f.rows_used);
                        if delta > 0 {
                            rolling_feed_rates
                                .insert(cur.source_name.clone(), delta as f64 / dt_secs);
                        }
                    }
                }
            }
        }
    }

    let vu_progress = summarize_vu_states(merged_vu_stats.iter().map(|v| v.state.as_str()));
    let op_meta = RunOperationalStats {
        started_at: run_started_at,
        completed_at: None,
        elapsed_ms,
        resources: agg_res,
        vu_stats: merged_vu_stats,
        business_rules: Vec::new(),
        replayed_from_run_id: plan.metadata.replayed_from_run_id.clone(),
        resolved_global_variables: existing_meta
            .as_ref()
            .map(|m| m.resolved_global_variables.clone())
            .unwrap_or_default(),
        secret_variable_names: existing_meta
            .as_ref()
            .map(|m| m.secret_variable_names.clone())
            .unwrap_or_default(),
        step_traces_truncated,
        circuit_breaker: None,
    };

    let mut summary = collector.to_run_summary(Some(&op_meta));
    if let Ok(Some(rec)) = store.get_run_artifact(run_id, "adaptive_live").await
        && let Ok(adaptive) =
            serde_json::from_slice::<crate::engine::adaptive_controller::AdaptiveLoadSummary>(
                &rec.bytes,
            )
    {
        summary.adaptive_load = Some(adaptive);
    }
    let progress = compute_run_progress(
        state_label,
        &plan,
        elapsed_ms,
        data_feeds,
        vu_progress,
        &rolling_feed_rates,
    );

    summary.is_live = true;
    summary.snapshot_at = Some(now);
    summary.live_interval = Some(interval.as_str().to_string());
    summary.rolling_throughput_steps_per_sec = Some(rolling_tps);
    summary.progress = Some(progress);

    Ok(Some(summary))
}

/// Refreshes live telemetry gauges (`PrometheusMetrics`) and optionally persists/broadcasts snapshots
/// for all currently active runs. Any persistence or computation error is logged and isolated.
#[hotpath::measure]
pub async fn refresh_active_runs_live_telemetry(
    store: &SqlStore,
    live_registry: &LiveRunRegistry,
    prometheus: &PrometheusMetrics,
    interval: LiveStatsInterval,
    persist_snapshots: bool,
) {
    let now = Utc::now();
    let active_ids = match store.list_active_run_ids_async().await {
        Ok(ids) => ids,
        Err(e) => {
            warn!(error = %e, "failed listing active runs for live telemetry");
            return;
        }
    };

    let mut progress_by_ns_env: BTreeMap<(String, String), f64> = BTreeMap::new();
    let mut remaining_by_ns_source: BTreeMap<(String, String), u64> = BTreeMap::new();

    for run_id in active_ids {
        let Ok(Some(plan_json)) = store.get_run_async(&run_id).await else {
            continue;
        };
        let Ok(plan) = serde_json::from_str::<ExecutionPlan>(&plan_json) else {
            continue;
        };

        let summary_opt = if let Some(local) = live_registry.snapshot_local(&run_id, interval, now)
        {
            Some(local)
        } else {
            match build_live_summary_from_store(store, &run_id, interval, now).await {
                Ok(s) => s,
                Err(e) => {
                    warn!(run_id = %run_id, error = %e, "failed building live summary from store");
                    None
                }
            }
        };

        let Some(summary) = summary_opt else {
            continue;
        };

        if let Some(ref prog) = summary.progress {
            if let Some(pct) = prog.overall_percent {
                let ratio = (pct / 100.0).clamp(0.0, 1.0);
                let key = (plan.namespace.clone(), plan.config.env.clone());
                let entry = progress_by_ns_env.entry(key).or_insert(ratio);
                *entry = (*entry).max(ratio);
            }
            for feed in &prog.data_feeds {
                if let Some(rem) = feed.rows_remaining {
                    let key = (plan.namespace.clone(), feed.source_name.clone());
                    let entry = remaining_by_ns_source.entry(key).or_insert(0);
                    *entry = entry.saturating_add(rem);
                }
            }
        }

        if persist_snapshots {
            if let Ok(summary_json) = serde_json::to_string(&summary) {
                if let Err(e) = store
                    .set_live_summary_if_active(&run_id, &summary_json)
                    .await
                {
                    warn!(run_id = %run_id, error = %e, "failed updating live summary_json");
                }
                if let Err(e) = store
                    .insert_live_snapshot(&run_id, now, interval.as_str(), &summary_json)
                    .await
                {
                    warn!(run_id = %run_id, error = %e, "failed inserting live snapshot row");
                }
            }
            live_registry.publish(&run_id, &summary);
        }
    }

    prometheus.set_live_run_telemetry(progress_by_ns_env, remaining_by_ns_source);
}
