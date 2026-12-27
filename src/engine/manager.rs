use crate::engine::adaptive_controller::{AdaptiveController, WindowSample};
use crate::engine::circuit_breaker::SystemFailureCircuitBreaker;
use crate::engine::config::LiveStatsInterval;
use crate::engine::context::scrub_secret_substrings;
use crate::engine::data_source::{DataFeedLeaseClient, DataSourceRegistry, DistributedFeedSpec};
use crate::engine::feed_store::FeedStore;
use crate::engine::pool::{PoolManager, PoolScope};
use crate::engine::state::{
    CompiledIterations, CompiledRampUp, ExecutionPlan, RampUpStrategy, ResourceUsageStats,
    RunOperationalStats, RunState, VuStats,
};
use crate::engine::storage::sql_store::SqlStore;
use crate::engine::worker::{BoundedTraceBuffer, VuWorker};
use crate::metrics::{
    ActiveLiveRun, FailureGroup, FailureGroupAggregator, LiveRunRegistry, LiveShardHandle,
    LiveVuTracker, MAX_STORED_TRACES_PER_RUN, ResourceSnapshotFn, StepTelemetryCollector,
    evaluate_business_rules, format_run_failed_headline, sanitize_single_line_headline,
    summarize_results_with_meta,
};
use crate::profiles::{
    CompositeSecretResolver, ProfileRegistry, ResolvedVariables, SledProfileStore,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use std::sync::Arc;
use std::time::{Duration, Instant};
use sysinfo::{Networks, Pid, System, get_current_pid};
use tokio::sync::watch;
use tokio::task;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument as _, info};

#[derive(Clone)]
pub struct RunManager {
    pub plan: Arc<ExecutionPlan>,
    pub store: Arc<SqlStore>,
    pub profiles: Option<Arc<ProfileRegistry>>,
    pub resolved_variables: Option<Arc<ResolvedVariables>>,
    pub prometheus: Option<Arc<crate::admin::metrics::PrometheusMetrics>>,
    pub max_stored_traces: Option<usize>,
    pub live_registry: Option<Arc<LiveRunRegistry>>,
    pub live_stats_interval: LiveStatsInterval,
    pub max_active_vus_cap: Option<u32>,
}

struct VuRunOutcome {
    vu_id: u32,
    state: String,
    started_at: DateTime<Utc>,
    completed_at: DateTime<Utc>,
    elapsed_ms: u64,
    error_msg: Option<String>,
    is_hard_error: bool,
}

fn is_distinct_vu_summary_error(msg: &str) -> bool {
    msg.contains("failed iteration(s)") || msg.contains("exhausted (max_uses reached)")
}

struct ResourceSamplerHandle {
    acc: Arc<std::sync::Mutex<ResourceAccumulator>>,
    stop_tx: watch::Sender<bool>,
    join_handle: task::JoinHandle<ResourceUsageStats>,
}

impl ResourceSamplerHandle {
    fn start(sample_interval: Duration) -> Self {
        let acc = Arc::new(std::sync::Mutex::new(ResourceAccumulator::default()));
        let acc_task = Arc::clone(&acc);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let join_handle = task::spawn(async move {
            let pid = get_current_pid().ok();
            let mut sys = System::new();
            let mut networks = Networks::new_with_refreshed_list();

            // Capture baseline resource reading at run start without pre-run network totals.
            {
                let mut guard = acc_task.lock().unwrap_or_else(|e| e.into_inner());
                guard.record(&mut sys, pid, None);
            }

            let mut ticker = tokio::time::interval(sample_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Consume initial immediate tick so the next tick occurs after `sample_interval`.
            ticker.tick().await;

            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            let mut guard = acc_task.lock().unwrap_or_else(|e| e.into_inner());
                            guard.record(&mut sys, pid, Some(&mut networks));
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let mut guard = acc_task.lock().unwrap_or_else(|e| e.into_inner());
                        guard.record(&mut sys, pid, Some(&mut networks));
                    }
                }
            }

            let guard = acc_task.lock().unwrap_or_else(|e| e.into_inner());
            guard.snapshot()
        });

        Self {
            acc,
            stop_tx,
            join_handle,
        }
    }

    fn snapshot_fn(&self) -> ResourceSnapshotFn {
        let acc = Arc::clone(&self.acc);
        Arc::new(move || acc.lock().unwrap_or_else(|e| e.into_inner()).snapshot())
    }

    fn latest_cpu_fraction_fn(&self) -> Arc<dyn Fn() -> f64 + Send + Sync> {
        let acc = Arc::clone(&self.acc);
        Arc::new(move || {
            acc.lock()
                .unwrap_or_else(|e| e.into_inner())
                .last_normalized_cpu
        })
    }

    async fn stop(self) -> ResourceUsageStats {
        let _ = self.stop_tx.send(true);
        self.join_handle.await.unwrap_or_default()
    }
}

#[derive(Default)]
struct ResourceAccumulator {
    cpu_sum: f64,
    peak_cpu_pct: f64,
    rss_sum_mb: f64,
    peak_rss_mb: f64,
    net_rx_bytes: u64,
    net_tx_bytes: u64,
    samples: usize,
    last_normalized_cpu: f64,
}

impl ResourceAccumulator {
    fn record(&mut self, sys: &mut System, pid: Option<Pid>, networks: Option<&mut Networks>) {
        sys.refresh_cpu_usage();
        sys.refresh_memory();

        let (cpu_pct, rss_mb) = if let Some(p) = pid
            && sys.refresh_process(p)
            && let Some(proc_info) = sys.process(p)
        {
            let cpu = f64::from(proc_info.cpu_usage());
            let rss = proc_info.memory() as f64 / (1024.0 * 1024.0);
            (cpu, rss)
        } else {
            let cpu = f64::from(sys.global_cpu_info().cpu_usage());
            let rss = sys.used_memory() as f64 / (1024.0 * 1024.0);
            (cpu, rss)
        };

        let safe_cpu = if cpu_pct.is_finite() && cpu_pct >= 0.0 {
            cpu_pct
        } else {
            0.0
        };
        let safe_rss = if rss_mb.is_finite() && rss_mb >= 0.0 {
            rss_mb
        } else {
            0.0
        };

        self.cpu_sum += safe_cpu;
        self.peak_cpu_pct = self.peak_cpu_pct.max(safe_cpu);
        let num_cpus = sys.cpus().len().max(1) as f64;
        self.last_normalized_cpu = (safe_cpu / (100.0 * num_cpus)).clamp(0.0, 1.0);
        self.rss_sum_mb += safe_rss;
        self.peak_rss_mb = self.peak_rss_mb.max(safe_rss);
        self.samples += 1;

        if let Some(nets) = networks {
            nets.refresh();
            for data in nets.values() {
                self.net_rx_bytes = self.net_rx_bytes.saturating_add(data.received());
                self.net_tx_bytes = self.net_tx_bytes.saturating_add(data.transmitted());
            }
        }
    }

    fn snapshot(&self) -> ResourceUsageStats {
        let denom = self.samples.max(1) as f64;
        ResourceUsageStats {
            avg_cpu_pct: self.cpu_sum / denom,
            peak_cpu_pct: self.peak_cpu_pct,
            avg_rss_mb: self.rss_sum_mb / denom,
            peak_rss_mb: self.peak_rss_mb,
            net_rx_bytes: self.net_rx_bytes,
            net_tx_bytes: self.net_tx_bytes,
            samples: self.samples,
        }
    }
}

fn configured_sample_interval() -> Duration {
    let ms = std::env::var("ATLASURI_RESOURCE_SAMPLE_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|v| v.max(50))
        .unwrap_or(1000);
    Duration::from_millis(ms)
}

fn build_vu_stats(
    outcomes: Vec<VuRunOutcome>,
    collector: &StepTelemetryCollector,
    is_cancelled: bool,
) -> Vec<VuStats> {
    let mut stats: Vec<VuStats> = outcomes
        .into_iter()
        .map(|o| {
            let (passed, failed, avg_latency_ms) = collector.vu_step_counts(o.vu_id);
            let state = if is_cancelled && o.state == "Completed" {
                "Cancelled".to_string()
            } else {
                o.state
            };
            VuStats {
                vu_id: o.vu_id,
                state,
                started_at: o.started_at,
                completed_at: Some(o.completed_at),
                elapsed_ms: o.elapsed_ms,
                steps_passed: passed,
                steps_failed: failed,
                avg_latency_ms,
            }
        })
        .collect();
    stats.sort_by_key(|v| v.vu_id);
    stats
}

struct CancellationWatcherHandle {
    stop_tx: watch::Sender<bool>,
    join_handle: Option<task::JoinHandle<()>>,
}

impl CancellationWatcherHandle {
    fn start(store: Arc<SqlStore>, run_id: String, token: CancellationToken) -> Self {
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let join_handle = task::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        if let Ok(Some(state_json)) = store.get_run_state(&run_id)
                            && state_json.contains("Cancelled")
                        {
                            token.cancel();
                            break;
                        }
                    }
                }
            }
        });
        Self {
            stop_tx,
            join_handle: Some(join_handle),
        }
    }

    async fn stop(mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for CancellationWatcherHandle {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

/// Returns the current multi-threaded Tokio runtime handle, or initializes a
/// dedicated shared multi-threaded runtime when invoked from a `current_thread`
/// runtime (such as Actix-web workers) or a synchronous thread.
#[must_use]
pub fn multi_thread_runtime_handle() -> tokio::runtime::Handle {
    if let Ok(handle) = tokio::runtime::Handle::try_current()
        && handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
    {
        return handle;
    }

    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map(|n| n.get().clamp(2, 16))
            .unwrap_or(4);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("atlasuri-run-mt")
            .enable_all()
            .build()
            .expect("failed to initialize atlasuri multi-threaded run runtime")
    })
    .handle()
    .clone()
}

impl RunManager {
    pub fn new(plan: ExecutionPlan, store: Arc<SqlStore>) -> Self {
        Self {
            plan: Arc::new(plan),
            store,
            profiles: None,
            resolved_variables: None,
            prometheus: None,
            max_stored_traces: None,
            live_registry: None,
            live_stats_interval: LiveStatsInterval::OneMinute,
            max_active_vus_cap: None,
        }
    }

    /// Clamps adaptive active Virtual Users to the server-level concurrency ceiling.
    #[must_use]
    pub fn with_max_active_vus_cap(mut self, cap: u32) -> Self {
        self.max_active_vus_cap = Some(cap.max(1));
        self
    }

    /// Attaches a [`LiveRunRegistry`] for live in-run telemetry snapshots and SSE streaming.
    #[must_use]
    pub fn with_live_registry(mut self, live_registry: Arc<LiveRunRegistry>) -> Self {
        self.live_registry = Some(live_registry);
        self
    }

    /// Configures the default live telemetry snapshot interval for this run.
    #[must_use]
    pub fn with_live_stats_interval(mut self, interval: LiveStatsInterval) -> Self {
        self.live_stats_interval = interval;
        self
    }

    /// Attaches an explicit [`ProfileRegistry`] (with optional CLI/file overlay) for profile resolution.
    #[must_use]
    pub fn with_profiles(mut self, profiles: Arc<ProfileRegistry>) -> Self {
        self.profiles = Some(profiles);
        self
    }

    /// Attaches pre-resolved environment-scoped global variables for this run.
    #[must_use]
    pub fn with_resolved_variables(mut self, resolved_variables: Arc<ResolvedVariables>) -> Self {
        self.resolved_variables = Some(resolved_variables);
        self
    }

    /// Attaches a Prometheus metrics registry for recording finished run and step telemetry.
    #[must_use]
    pub fn with_prometheus(
        mut self,
        prometheus: Arc<crate::admin::metrics::PrometheusMetrics>,
    ) -> Self {
        self.prometheus = Some(prometheus);
        self
    }

    /// Overrides the maximum number of persisted `StepResult` trace rows for this run.
    #[must_use]
    pub fn with_max_stored_traces(mut self, max_stored_traces: usize) -> Self {
        self.max_stored_traces = Some(max_stored_traces);
        self
    }

    fn resolved_max_stored_traces(&self) -> usize {
        self.max_stored_traces.unwrap_or_else(|| {
            std::env::var("ATLASURI_MAX_STORED_TRACES_PER_RUN")
                .ok()
                .and_then(|s| s.trim().parse::<usize>().ok())
                .unwrap_or(MAX_STORED_TRACES_PER_RUN)
        })
    }

    async fn record_startup_failure(
        &self,
        sampler: ResourceSamplerHandle,
        run_started_at: DateTime<Utc>,
        run_instant: Instant,
        reason: String,
        resolved_vars: Option<&ResolvedVariables>,
    ) -> Result<()> {
        let resources = sampler.stop().await;
        let secret_values = resolved_vars.map_or(&[][..], |v| v.secret_values.as_slice());
        let sanitized_reason =
            sanitize_single_line_headline(&scrub_secret_substrings(&reason, secret_values));
        let run_id = &self.plan.run_id;
        let adaptive_cfg = self.plan.config.adaptive.clone();
        let vus = if adaptive_cfg.is_some() {
            self.max_active_vus_cap
                .map_or(self.plan.config.virtual_users, |cap| {
                    self.plan.config.virtual_users.min(cap)
                })
                .max(1)
        } else {
            self.plan.config.virtual_users
        };

        let failed_state = serde_json::to_string(&RunState::Failed(sanitized_reason.clone()))?;
        self.store.set_run_state(run_id, &failed_state)?;

        let run_completed_at = Utc::now();
        let run_elapsed_ms = run_instant.elapsed().as_millis() as u64;
        let vu_stats = (0..vus)
            .map(|vu_id| VuStats {
                vu_id,
                state: "Failed".to_string(),
                started_at: run_started_at,
                completed_at: Some(run_completed_at),
                elapsed_ms: run_elapsed_ms,
                steps_passed: 0,
                steps_failed: 0,
                avg_latency_ms: 0.0,
            })
            .collect();
        let final_meta = RunOperationalStats {
            started_at: run_started_at,
            completed_at: Some(run_completed_at),
            elapsed_ms: run_elapsed_ms,
            resources,
            vu_stats,
            business_rules: Vec::new(),
            replayed_from_run_id: self.plan.metadata.replayed_from_run_id.clone(),
            resolved_global_variables: resolved_vars
                .map(|v| v.non_secret_snapshot.clone())
                .unwrap_or_default(),
            secret_variable_names: resolved_vars
                .map(|v| v.secret_names.clone())
                .unwrap_or_default(),
            step_traces_truncated: false,
            circuit_breaker: None,
        };
        if let Ok(meta_json) = serde_json::to_string(&final_meta) {
            let _ = self.store.set_run_meta(run_id, &meta_json);
        }
        let empty_summary = summarize_results_with_meta(&[], Some(&final_meta));
        if let Ok(summary_json) = serde_json::to_string(&empty_summary) {
            let _ = self.store.set_run_summary(run_id, &summary_json);
        }
        if let Some(prom) = &self.prometheus {
            prom.record_run("failed", &self.plan.namespace, &self.plan.config.env);
        }
        Ok(())
    }

    /// Spawns all virtual users and orchestrates the run.
    ///
    /// Guarantees execution runs on a multi-threaded Tokio runtime even if invoked from
    /// an Actix `current_thread` worker, preventing `block_in_place` panics inside dependencies
    /// such as `simple-ldap::stream::StreamDropWrapper::drop`.
    #[hotpath::measure(future = true)]
    pub async fn execute(&self) -> Result<()> {
        let on_multi_thread = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        if on_multi_thread {
            return self.execute_inner().await;
        }

        let cloned = self.clone();
        let span = tracing::Span::current();
        multi_thread_runtime_handle()
            .spawn(async move { cloned.execute_inner().await }.instrument(span))
            .await
            .map_err(|e| anyhow::anyhow!("RunManager execution task panicked: {e}"))?
    }

    #[tracing::instrument(
        name = "atlasuri.run",
        skip(self),
        fields(
            run_id = %self.plan.run_id,
            namespace = %self.plan.namespace,
            virtual_users = self.plan.config.virtual_users
        )
    )]
    async fn execute_inner(&self) -> Result<()> {
        let run_id = self.plan.run_id.clone();
        let run_started_at = Utc::now();
        let run_instant = Instant::now();
        let adaptive_cfg = self.plan.config.adaptive.clone();
        let vus = if adaptive_cfg.is_some() {
            self.max_active_vus_cap
                .map_or(self.plan.config.virtual_users, |cap| {
                    self.plan.config.virtual_users.min(cap)
                })
                .max(1)
        } else {
            self.plan.config.virtual_users
        };

        // 1. Mark as Running and persist initial operational metadata
        let running_state = serde_json::to_string(&RunState::Running)?;
        self.store.set_run_state(&run_id, &running_state)?;

        let mut initial_vu_entries = Vec::with_capacity(vus as usize);
        let initial_vu_stats: Vec<VuStats> = (0..vus)
            .map(|vu_id| {
                let delay = compute_vu_start_delay(vu_id, vus, self.plan.config.ramp_up.as_ref());
                let state = if delay > Duration::ZERO {
                    "Pending".to_string()
                } else {
                    "Running".to_string()
                };
                initial_vu_entries.push((vu_id, state.clone(), run_started_at));
                VuStats {
                    vu_id,
                    state,
                    started_at: run_started_at,
                    completed_at: None,
                    elapsed_ms: 0,
                    steps_passed: 0,
                    steps_failed: 0,
                    avg_latency_ms: 0.0,
                }
            })
            .collect();
        let vu_tracker = Arc::new(LiveVuTracker::new(initial_vu_entries));
        let initial_meta = RunOperationalStats {
            started_at: run_started_at,
            completed_at: None,
            elapsed_ms: 0,
            resources: ResourceUsageStats::default(),
            vu_stats: initial_vu_stats,
            business_rules: Vec::new(),
            replayed_from_run_id: self.plan.metadata.replayed_from_run_id.clone(),
            resolved_global_variables: self
                .resolved_variables
                .as_ref()
                .map(|v| v.non_secret_snapshot.clone())
                .unwrap_or_default(),
            secret_variable_names: self
                .resolved_variables
                .as_ref()
                .map(|v| v.secret_names.clone())
                .unwrap_or_default(),
            step_traces_truncated: false,
            circuit_breaker: None,
        };
        if let Ok(meta_json) = serde_json::to_string(&initial_meta) {
            let _ = self.store.set_run_meta(&run_id, &meta_json);
        }

        let collector = {
            let base = StepTelemetryCollector::new(&self.plan.config.trace_mode)
                .with_max_stored_traces(self.resolved_max_stored_traces());
            if adaptive_cfg.is_some() {
                Arc::new(base.with_adaptive_window())
            } else {
                Arc::new(base)
            }
        };
        let cancel_token = CancellationToken::new();
        let watcher = CancellationWatcherHandle::start(
            Arc::clone(&self.store),
            run_id.clone(),
            cancel_token.clone(),
        );
        let sampler = ResourceSamplerHandle::start(configured_sample_interval());

        info!(
            run_id = %run_id,
            namespace = %self.plan.namespace,
            virtual_users = vus,
            ramp_up_ms = self.plan.config.ramp_up.as_ref().map_or(0, |r| r.duration_ms),
            run_duration_ms = self.plan.config.run_duration_ms,
            timeout_ms = self.plan.config.timeout_ms,
            "starting test run"
        );

        // 1a. Resolve profile registry, global variables, and fail loudly if any reference is invalid
        let profile_registry = match &self.profiles {
            Some(reg) => Arc::clone(reg),
            None => match SledProfileStore::new(Arc::clone(&self.store)) {
                Ok(sled_profiles) => {
                    Arc::new(ProfileRegistry::new(Some(Arc::new(sled_profiles)), None))
                }
                Err(e) => {
                    return self
                        .record_startup_failure(
                            sampler,
                            run_started_at,
                            run_instant,
                            format!("Failed to initialize profile store: {e}"),
                            None,
                        )
                        .await;
                }
            },
        };

        let resolved_vars = match &self.resolved_variables {
            Some(vars) => Arc::clone(vars),
            None => {
                let secret_resolver = CompositeSecretResolver::with_defaults();
                match profile_registry
                    .resolve_variables(
                        &self.plan.config.env,
                        Some(&self.plan.namespace),
                        &secret_resolver,
                    )
                    .await
                {
                    Ok(vars) => Arc::new(vars),
                    Err(e) => {
                        return self
                            .record_startup_failure(
                                sampler,
                                run_started_at,
                                run_instant,
                                format!("Failed to resolve global variables: {e}"),
                                None,
                            )
                            .await;
                    }
                }
            }
        };

        if (!resolved_vars.non_secret_snapshot.is_empty() || !resolved_vars.secret_names.is_empty())
            && self.resolved_variables.is_none()
        {
            let mut updated_initial = initial_meta;
            updated_initial.resolved_global_variables = resolved_vars.non_secret_snapshot.clone();
            updated_initial.secret_variable_names = resolved_vars.secret_names.clone();
            if let Ok(meta_json) = serde_json::to_string(&updated_initial) {
                let _ = self.store.set_run_meta(&run_id, &meta_json);
            }
        }

        if let Err(e) = crate::engine::compiler::validate_profile_references_with_vars(
            &self.plan,
            &profile_registry,
            Some(resolved_vars.as_ref()),
        ) {
            return self
                .record_startup_failure(
                    sampler,
                    run_started_at,
                    run_instant,
                    format!("Invalid profile reference: {e:#}"),
                    Some(resolved_vars.as_ref()),
                )
                .await;
        }

        let pool_manager = Arc::new(
            PoolManager::new(
                PoolScope::PerRun,
                self.plan.config.env.clone(),
                Arc::clone(&profile_registry),
            )
            .with_resolved_variables(
                Arc::clone(&resolved_vars),
                self.plan.config.strict_variables,
            )
            .with_cosmos_defaults(self.plan.config.cosmos.clone())
            .with_solr_defaults(self.plan.config.solr.clone())
            .with_ldap_defaults(self.plan.config.ldap.clone()),
        );

        let is_until_eof = matches!(
            self.plan.config.iterations,
            Some(CompiledIterations::UntilEof)
        );
        let is_multi_iteration = self.plan.config.run_duration_ms.is_some()
            || adaptive_cfg.is_some()
            || is_until_eof
            || matches!(
                self.plan.config.iterations,
                Some(CompiledIterations::Fixed(n)) if n > 1
            );
        let circuit_breaker = Arc::new(SystemFailureCircuitBreaker::from_config(
            self.plan.config.circuit_breaker.as_ref(),
            is_multi_iteration && self.plan.config.mock_strategy != "required",
        ));

        // 1b. Load external and synthetic data sources before launching VUs
        let data_sources = if self.plan.data_sources.is_empty() {
            None
        } else {
            let feed_store = match FeedStore::from_env(self.store.data_dir()) {
                Ok(fs) => fs,
                Err(e) => {
                    pool_manager.shutdown().await;
                    return self
                        .record_startup_failure(
                            sampler,
                            run_started_at,
                            run_instant,
                            format!("Failed to initialize FeedStore: {e}"),
                            Some(resolved_vars.as_ref()),
                        )
                        .await;
                }
            };
            let empty_artifacts = std::collections::HashMap::new();
            match DataSourceRegistry::load_all_for_run_with_metrics(
                &self.plan.data_sources,
                self.plan.config.strict_variables,
                &self.plan.config.env,
                Some(pool_manager.as_ref()),
                &empty_artifacts,
                Some(self.store.as_ref()),
                Some(&feed_store),
                self.plan.rng_seed,
                self.plan.config.run_duration_ms.is_some(),
                is_until_eof,
                Some(&self.plan.run_id),
                None,
                self.prometheus.clone(),
            )
            .await
            {
                Ok(registry) => Some(Arc::new(registry)),
                Err(e) => {
                    pool_manager.shutdown().await;
                    return self
                        .record_startup_failure(
                            sampler,
                            run_started_at,
                            run_instant,
                            format!("Failed to load data sources: {:#}", e),
                            Some(resolved_vars.as_ref()),
                        )
                        .await;
                }
            }
        };

        // 2. Spawn VU Workers with ramp-up pacing or closed-loop adaptive control
        let adaptive_runtime = adaptive_cfg.as_ref().map(|cfg| {
            let initial_target = cfg.initial_vus.min(vus).max(1) as usize;
            let (target_vu_tx, _target_vu_rx) = watch::channel(initial_target);
            let active_vu_counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let graceful_stop = CancellationToken::new();
            let controller = Arc::new(std::sync::Mutex::new(AdaptiveController::new(
                cfg.clone(),
                vus,
            )));
            (target_vu_tx, active_vu_counter, graceful_stop, controller)
        });
        let adaptive_snapshot = adaptive_runtime.as_ref().map(|(_, _, _, ctrl)| {
            let ctrl = Arc::clone(ctrl);
            Arc::new(move || ctrl.lock().unwrap_or_else(|e| e.into_inner()).summary())
                as crate::metrics::live::AdaptiveSnapshotFn
        });

        if let Some(registry) = &self.live_registry {
            registry.register_run(Arc::new(ActiveLiveRun {
                run_id: run_id.clone(),
                plan: Arc::clone(&self.plan),
                started_at: run_started_at,
                collector: Arc::clone(&collector),
                vu_tracker: Arc::clone(&vu_tracker),
                data_sources: data_sources.clone(),
                resource_snapshot: sampler.snapshot_fn(),
                replayed_from_run_id: self.plan.metadata.replayed_from_run_id.clone(),
                resolved_global_variables: resolved_vars.non_secret_snapshot.clone(),
                secret_variable_names: resolved_vars.secret_names.clone(),
                adaptive_snapshot,
            }));
        }

        let live_snapshot_task = self.live_registry.as_ref().map(|registry| {
            let reg = Arc::clone(registry);
            let store_snap = Arc::clone(&self.store);
            let run_id_snap = run_id.clone();
            let interval = self.live_stats_interval;
            let cancel_snap = cancel_token.clone();
            task::spawn(async move {
                let mut ticker = tokio::time::interval(interval.as_duration());
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = cancel_snap.cancelled() => break,
                        _ = ticker.tick() => {
                            let now = Utc::now();
                            if let Some(summary) = reg.snapshot_local(&run_id_snap, interval, now) {
                                if let Ok(json) = serde_json::to_string(&summary) {
                                    let _ = store_snap.set_live_summary_if_active(&run_id_snap, &json).await;
                                    let _ = store_snap
                                        .insert_live_snapshot(&run_id_snap, now, interval.as_str(), &json)
                                        .await;
                                }
                                reg.publish(&run_id_snap, &summary);
                            }
                        }
                    }
                }
            })
        });

        let run_tokio_start = tokio::time::Instant::now();
        let ramp_up_ms = self
            .plan
            .config
            .ramp_up
            .as_ref()
            .map_or(0, |r| r.duration_ms);
        let run_deadline = self
            .plan
            .config
            .run_duration_ms
            .map(|d| run_tokio_start + Duration::from_millis(ramp_up_ms.saturating_add(d)));
        let hard_timeout_deadline =
            run_tokio_start + Duration::from_millis(self.plan.config.timeout_ms);

        let adaptive_loop_task = adaptive_runtime.as_ref().map(|(tx, active_counter, stop_tok, ctrl)| {
            let cfg = adaptive_cfg
                .as_ref()
                .expect("adaptive_cfg present when adaptive_runtime is Some");
            let interval_dur = Duration::from_millis(cfg.evaluation_interval_ms.max(100));
            let tx = tx.clone();
            let active_counter = Arc::clone(active_counter);
            let stop_tok = stop_tok.clone();
            let ctrl = Arc::clone(ctrl);
            let collector_loop = Arc::clone(&collector);
            let cancel_loop = cancel_token.clone();
            let cb_token_loop = circuit_breaker.trip_token().clone();
            let cpu_fn = sampler.latest_cpu_fraction_fn();
            let run_id_loop = run_id.clone();

            task::spawn(async move {
                let mut ticker = tokio::time::interval(interval_dur);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                // Consume initial immediate tick so first evaluation happens after one window.
                ticker.tick().await;
                let mut last_tick = run_tokio_start;

                loop {
                    tokio::select! {
                        _ = cancel_loop.cancelled() => break,
                        _ = stop_tok.cancelled() => break,
                        _ = cb_token_loop.cancelled() => break,
                        _ = async {
                            match run_deadline {
                                Some(dl) => tokio::time::sleep_until(dl).await,
                                None => std::future::pending::<()>().await,
                            }
                        } => break,
                        _ = tokio::time::sleep_until(hard_timeout_deadline) => break,
                        _ = ticker.tick() => {
                            let now = tokio::time::Instant::now();
                            let elapsed_ms = u64::try_from(
                                now.saturating_duration_since(run_tokio_start).as_millis()
                            ).unwrap_or(u64::MAX);
                            let window_duration_ms = u64::try_from(
                                now.saturating_duration_since(last_tick).as_millis()
                            ).unwrap_or(1).max(1);
                            last_tick = now;

                            let snap = collector_loop.take_adaptive_window_snapshot();
                            let active_vus = active_counter.load(std::sync::atomic::Ordering::Acquire) as u32;
                            let max_worker_cpu = cpu_fn();

                            let decision = {
                                let mut guard = ctrl.lock().unwrap_or_else(|e| e.into_inner());
                                guard.evaluate(WindowSample {
                                    elapsed_ms,
                                    window_duration_ms,
                                    active_vus,
                                    window_samples: snap.samples,
                                    p99_ms: snap.p99_ms,
                                    error_rate: snap.error_rate,
                                    max_worker_cpu,
                                    normalized_rps: None,
                                })
                            };

                            let _ = tx.send(decision.target_vus as usize);
                            info!(
                                run_id = %run_id_loop,
                                elapsed_ms,
                                target_vus = decision.target_vus,
                                active_vus,
                                window_samples = snap.samples,
                                p99_ms = snap.p99_ms,
                                error_rate = snap.error_rate,
                                client_cpu = max_worker_cpu,
                                action = ?decision.action,
                                status = ?decision.status,
                                reason = %decision.reason,
                                "adaptive load tick"
                            );

                            if decision.should_stop {
                                stop_tok.cancel();
                                break;
                            }
                        }
                    }
                }
            })
        });

        let mut handles = Vec::with_capacity(vus as usize);

        for vu_id in 0..vus {
            let plan_clone = self.plan.clone();
            let store_clone = self.store.clone();
            let data_sources_clone = data_sources.clone();
            let pool_manager_clone = pool_manager.clone();
            let resolved_vars_clone = Arc::clone(&resolved_vars);
            let prometheus_clone = self.prometheus.clone();
            let collector_clone = Arc::clone(&collector);
            let cancel_token_clone = cancel_token.clone();
            let cb_clone = Arc::clone(&circuit_breaker);
            let vu_tracker_clone = Arc::clone(&vu_tracker);
            let adaptive_limit_rx = adaptive_runtime.as_ref().map(|(tx, _, _, _)| tx.subscribe());
            let adaptive_active_counter = adaptive_runtime
                .as_ref()
                .map(|(_, counter, _, _)| Arc::clone(counter));
            let adaptive_graceful_stop = adaptive_runtime
                .as_ref()
                .map(|(_, _, stop_tok, _)| stop_tok.clone());
            let parent_span = tracing::Span::current();
            let start_delay =
                compute_vu_start_delay(vu_id, vus, plan_clone.config.ramp_up.as_ref());

            let handle = task::spawn(
                async move {
                    if start_delay > Duration::ZERO {
                        let launch_at = run_tokio_start + start_delay;
                        let exit_state = wait_until_vu_launch(
                            &cancel_token_clone,
                            cb_clone.trip_token(),
                            launch_at,
                            hard_timeout_deadline,
                        )
                        .await;
                        if let Some(early_state) = exit_state {
                            let now = Utc::now();
                            vu_tracker_clone.mark_finished(vu_id, &early_state, now, now, 0);
                            let msg = if early_state == "TimedOut" {
                                Some(format!(
                                    "VU {} timed out during ramp-up after {:?}",
                                    vu_id,
                                    Duration::from_millis(plan_clone.config.timeout_ms)
                                ))
                            } else {
                                None
                            };
                            return VuRunOutcome {
                                vu_id,
                                state: early_state.clone(),
                                started_at: now,
                                completed_at: now,
                                elapsed_ms: 0,
                                is_hard_error: early_state == "TimedOut",
                                error_msg: msg,
                            };
                        }
                    }

                    if cb_clone.is_tripped() {
                        let now = Utc::now();
                        vu_tracker_clone.mark_finished(vu_id, "Skipped (CB)", now, now, 0);
                        return VuRunOutcome {
                            vu_id,
                            state: "Skipped (CB)".to_string(),
                            started_at: now,
                            completed_at: now,
                            elapsed_ms: 0,
                            is_hard_error: false,
                            error_msg: None,
                        };
                    }

                    let vu_started_at = Utc::now();
                    vu_tracker_clone.mark_running(vu_id, vu_started_at);
                    let vu_instant = Instant::now();
                    let mut worker =
                        VuWorker::with_deadline(vu_id, plan_clone, store_clone, run_deadline)
                            .with_data_sources(data_sources_clone)
                            .with_pool_manager(Some(pool_manager_clone))
                            .with_resolved_variables(Some(resolved_vars_clone))
                            .with_prometheus(prometheus_clone)
                            .with_collector(Some(collector_clone.clone()))
                            .with_cancellation(cancel_token_clone)
                            .with_circuit_breaker(Some(cb_clone.clone()))
                            .with_active_vu_limit(adaptive_limit_rx)
                            .with_graceful_stop(adaptive_graceful_stop)
                            .with_active_vu_counter(adaptive_active_counter);

                    let timeout_duration = hard_timeout_deadline
                        .saturating_duration_since(tokio::time::Instant::now());
                    let run_future = worker.run();
                    let outcome = tokio::time::timeout(timeout_duration, run_future).await;
                    let vu_completed_at = Utc::now();
                    let vu_elapsed_ms = vu_instant.elapsed().as_millis() as u64;

                    let vu_outcome = match outcome {
                        Ok(Ok(None)) => VuRunOutcome {
                            vu_id,
                            state: if cb_clone.is_tripped() {
                                let (passed, failed, _) = collector_clone.vu_step_counts(vu_id);
                                if passed + failed == 0 {
                                    "Skipped (CB)".to_string()
                                } else {
                                    "Aborted (CB)".to_string()
                                }
                            } else if worker.stopped_by_exhaustion() {
                                "Stopped".to_string()
                            } else {
                                "Completed".to_string()
                            },
                            started_at: vu_started_at,
                            completed_at: vu_completed_at,
                            elapsed_ms: vu_elapsed_ms,
                            error_msg: None,
                            is_hard_error: false,
                        },
                        Ok(Ok(Some(failure_msg))) => VuRunOutcome {
                            vu_id,
                            state: "Failed".to_string(),
                            started_at: vu_started_at,
                            completed_at: vu_completed_at,
                            elapsed_ms: vu_elapsed_ms,
                            error_msg: Some(failure_msg),
                            is_hard_error: false,
                        },
                        Ok(Err(e)) => VuRunOutcome {
                            vu_id,
                            state: "Failed".to_string(),
                            started_at: vu_started_at,
                            completed_at: vu_completed_at,
                            elapsed_ms: vu_elapsed_ms,
                            error_msg: Some(format!("VU {} failed: {:?}", vu_id, e)),
                            is_hard_error: true,
                        },
                        Err(_) => VuRunOutcome {
                            vu_id,
                            state: "TimedOut".to_string(),
                            started_at: vu_started_at,
                            completed_at: vu_completed_at,
                            elapsed_ms: vu_elapsed_ms,
                            error_msg: Some(format!(
                                "VU {} timed out after {:?}",
                                vu_id,
                                Duration::from_millis(worker.plan.config.timeout_ms)
                            )),
                            is_hard_error: true,
                        },
                    };
                    vu_tracker_clone.mark_finished(
                        vu_id,
                        &vu_outcome.state,
                        vu_started_at,
                        vu_completed_at,
                        vu_elapsed_ms,
                    );
                    vu_outcome
                }
                .instrument(parent_span),
            );
            handles.push(handle);
        }

        // 3. Wait for all VUs to complete and collect worker errors
        let mut outcomes = Vec::with_capacity(handles.len());
        let mut fatal_errors = Vec::new();
        let mut hard_errors = Vec::new();
        for (idx, handle) in handles.into_iter().enumerate() {
            let fallback_vu_id = idx as u32;
            match handle.await {
                Ok(vu_outcome) => {
                    if let Some(msg) = &vu_outcome.error_msg {
                        let scrubbed = scrub_secret_substrings(msg, &resolved_vars.secret_values);
                        let record_non_step = vu_outcome.state == "TimedOut"
                            || vu_outcome.is_hard_error
                            || collector.vu_step_counts(vu_outcome.vu_id).1 == 0
                            || is_distinct_vu_summary_error(&scrubbed);
                        if record_non_step {
                            collector.record_non_step_failure(
                                &scrubbed,
                                Some(vu_outcome.vu_id),
                                Some(vu_outcome.completed_at),
                            );
                        }
                        fatal_errors.push(scrubbed.clone());
                        if vu_outcome.is_hard_error {
                            hard_errors.push(scrubbed);
                        }
                    }
                    outcomes.push(vu_outcome);
                }
                Err(join_err) => {
                    let msg = crate::profiles::redact_text_secrets(
                        &format!("VU task panicked: {}", join_err),
                        &resolved_vars.secret_values,
                    );
                    let completed_at = Utc::now();
                    collector.record_non_step_failure(
                        &msg,
                        Some(fallback_vu_id),
                        Some(completed_at),
                    );
                    fatal_errors.push(msg.clone());
                    hard_errors.push(msg.clone());
                    outcomes.push(VuRunOutcome {
                        vu_id: fallback_vu_id,
                        state: "Failed".to_string(),
                        started_at: run_started_at,
                        completed_at,
                        elapsed_ms: run_instant.elapsed().as_millis() as u64,
                        error_msg: Some(msg),
                        is_hard_error: true,
                    });
                }
            }
        }

        if let Some((_, _, stop_tok, _)) = &adaptive_runtime {
            stop_tok.cancel();
        }
        if let Some(handle) = adaptive_loop_task {
            let _ = handle.await;
        }
        if let Some(handle) = live_snapshot_task {
            handle.abort();
        }
        if let Some(registry) = &self.live_registry {
            registry.unregister_run(&run_id);
        }

        watcher.stop().await;
        let resources = sampler.stop().await;
        pool_manager.shutdown().await;

        // 4. Aggregate step results from streaming HDRHistogram collector & evaluate business rules
        let current_state = self.store.get_run_state(&run_id)?;
        let is_cancelled = cancel_token.is_cancelled()
            || current_state
                .as_deref()
                .is_some_and(|s| s.contains("Cancelled"));

        let adaptive_load_summary = adaptive_runtime.as_ref().map(|(_, _, _, ctrl)| {
            let mut guard = ctrl.lock().unwrap_or_else(|e| e.into_inner());
            let fallback = if is_cancelled {
                "cancelled"
            } else if circuit_breaker.is_tripped() {
                "circuit_breaker_tripped"
            } else {
                "run_completed"
            };
            guard.finalize(fallback);
            guard.summary()
        });

        let run_completed_at = Utc::now();
        let run_elapsed_ms = run_instant.elapsed().as_millis() as u64;
        let vu_stats = build_vu_stats(outcomes, &collector, is_cancelled);
        let step_traces_truncated = collector.is_truncated();
        let circuit_breaker_info = circuit_breaker.trip_snapshot().map(|mut info| {
            info.reason = info
                .reason
                .map(|r| scrub_secret_substrings(&r, &resolved_vars.secret_values));
            info.skipped_vu_count = vu_stats.iter().filter(|v| v.state == "Skipped (CB)").count();
            info.aborted_vu_count = vu_stats.iter().filter(|v| v.state == "Aborted (CB)").count();
            info
        });

        let interim_meta = RunOperationalStats {
            started_at: run_started_at,
            completed_at: Some(run_completed_at),
            elapsed_ms: run_elapsed_ms,
            resources: resources.clone(),
            vu_stats,
            business_rules: Vec::new(),
            replayed_from_run_id: self.plan.metadata.replayed_from_run_id.clone(),
            resolved_global_variables: resolved_vars.non_secret_snapshot.clone(),
            secret_variable_names: resolved_vars.secret_names.clone(),
            step_traces_truncated,
            circuit_breaker: circuit_breaker_info,
        };

        let mut summary_for_rules = collector.to_run_summary(Some(&interim_meta));
        summary_for_rules.adaptive_load = adaptive_load_summary.clone();
        let business_rules = if !is_cancelled
            && let Some(rules) = self
                .plan
                .validation
                .as_ref()
                .and_then(|v| v.business_rules.as_ref())
        {
            evaluate_business_rules(rules, &summary_for_rules)
        } else {
            Vec::new()
        };

        let failed_rule_msgs: Vec<String> = business_rules
            .iter()
            .filter(|r| !r.passed)
            .map(|r| {
                if let Some(err) = &r.error {
                    format!("Business rule '{}' failed: {}", r.name, err)
                } else {
                    format!(
                        "Business rule '{}' failed: actual={} {} threshold={}",
                        r.name,
                        r.actual_value
                            .map_or_else(|| "none".to_string(), |v| format!("{v:.4}")),
                        r.operator.as_deref().unwrap_or("bool"),
                        r.threshold
                            .map_or_else(|| "true".to_string(), |t| format!("{t:.4}"))
                    )
                }
            })
            .collect();

        let cb_tripped_reason = circuit_breaker.tripped_reason().map(|r| {
            let scrubbed = scrub_secret_substrings(&r, &resolved_vars.secret_values);
            collector.record_non_step_failure(&scrubbed, None, Some(run_completed_at));
            scrubbed
        });
        if !is_cancelled
            && cb_tripped_reason.is_some()
            && let Some(prom) = &self.prometheus
        {
            prom.record_circuit_breaker_trip(&self.plan.namespace, &self.plan.config.env);
        }

        let scrubbed_rule_msgs: Vec<String> = failed_rule_msgs
            .into_iter()
            .map(|m| {
                let scrubbed = scrub_secret_substrings(&m, &resolved_vars.secret_values);
                collector.record_non_step_failure(&scrubbed, None, Some(run_completed_at));
                scrubbed
            })
            .collect();

        let sla_gates_run = (is_multi_iteration && !business_rules.is_empty())
            || adaptive_load_summary.is_some();
        let mut priority_msgs = Vec::new();
        if let Some(cb_reason) = &cb_tripped_reason {
            priority_msgs.push(cb_reason.clone());
        }
        priority_msgs.extend(scrubbed_rule_msgs.iter().cloned());

        let mut combined_errors = priority_msgs.clone();
        if sla_gates_run {
            combined_errors.extend(hard_errors.clone());
        } else {
            combined_errors.extend(fatal_errors.clone());
        }

        let terminal_status_str = if is_cancelled {
            "Cancelled".to_string()
        } else if !combined_errors.is_empty() {
            let headline_groups = if sla_gates_run {
                let mut agg = FailureGroupAggregator::default();
                for err in &hard_errors {
                    agg.record(None, err, None, Some(run_completed_at));
                }
                for msg in &priority_msgs {
                    agg.record(None, msg, None, Some(run_completed_at));
                }
                agg.to_groups()
            } else {
                let existing = collector.failure_groups();
                if existing.is_empty() {
                    let mut agg = FailureGroupAggregator::default();
                    for err in &combined_errors {
                        agg.record(None, err, None, Some(run_completed_at));
                    }
                    agg.to_groups()
                } else {
                    existing
                }
            };
            let headline = format_run_failed_headline(
                &interim_meta.vu_stats,
                summary_for_rules.passed_steps,
                summary_for_rules.total_steps,
                &priority_msgs,
                &headline_groups,
            );
            let reason = sanitize_single_line_headline(&scrub_secret_substrings(
                &headline,
                &resolved_vars.secret_values,
            ));
            let failed_state = serde_json::to_string(&RunState::Failed(reason.clone()))?;
            self.store.set_run_state(&run_id, &failed_state)?;
            format!("Failed: {}", reason)
        } else {
            let completed_state = serde_json::to_string(&RunState::Completed)?;
            self.store.set_run_state(&run_id, &completed_state)?;
            "Completed".to_string()
        };

        let final_meta = RunOperationalStats {
            business_rules,
            ..interim_meta
        };
        if let Ok(meta_json) = serde_json::to_string(&final_meta) {
            self.store.set_run_meta(&run_id, &meta_json)?;
        }
        let mut final_summary = collector.to_run_summary(Some(&final_meta));
        final_summary.adaptive_load = adaptive_load_summary;
        if let Ok(summary_json) = serde_json::to_string(&final_summary) {
            self.store.set_run_summary(&run_id, &summary_json)?;
        }
        if let Some(registry) = &self.live_registry {
            registry.publish(&run_id, &final_summary);
        }

        if let Some(prom) = &self.prometheus {
            let state_label = if is_cancelled {
                "cancelled"
            } else if !combined_errors.is_empty() {
                "failed"
            } else {
                "completed"
            };
            prom.record_run(state_label, &self.plan.namespace, &self.plan.config.env);
        }

        // 5. Log terminal run telemetry summary
        info!(
            run_id = %run_id,
            status = %terminal_status_str,
            fatal_vu_errors = fatal_errors.len(),
            elapsed_ms = run_elapsed_ms,
            peak_cpu_pct = resources.peak_cpu_pct,
            peak_rss_mb = resources.peak_rss_mb,
            "test run finished"
        );

        Ok(())
    }
}

/// Self-contained specification for executing a VU range shard without DB access.
pub struct ShardExecutionSpec {
    pub plan: Arc<ExecutionPlan>,
    pub vu_start: u32,
    pub vu_end: u32,
    pub total_vus: u32,
    pub run_start_epoch_ms: i64,
    pub profiles: Arc<ProfileRegistry>,
    pub resolved_variables: Arc<ResolvedVariables>,
    pub artifacts: std::collections::HashMap<String, Vec<u8>>,
    pub distributed_feeds: std::collections::HashMap<String, DistributedFeedSpec>,
    pub lease_client: Option<Arc<dyn DataFeedLeaseClient>>,
    pub collector: Arc<StepTelemetryCollector>,
    pub trace_sink: Arc<BoundedTraceBuffer>,
    pub cancellation: CancellationToken,
    pub live_handle_slot: Option<Arc<std::sync::Mutex<Option<Arc<LiveShardHandle>>>>>,
    pub active_vu_limit: Option<watch::Receiver<usize>>,
    pub graceful_stop: Option<CancellationToken>,
    pub active_vu_counter: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

/// Terminal outcome returned from [`execute_shard_stateless`] for gRPC completion reporting.
#[derive(Debug, Clone)]
pub struct ShardExecutionOutcome {
    pub terminal_status: String,
    pub error_message: Option<String>,
    pub hard_error_message: Option<String>,
    pub vu_stats: Vec<VuStats>,
    pub resources: ResourceUsageStats,
    pub step_traces_truncated: bool,
    pub failure_groups: Vec<FailureGroup>,
}

/// Executes `[vu_start, vu_end)` in memory with zero SQLite/PostgreSQL credentials or connections.
#[hotpath::measure(future = true)]
pub async fn execute_shard_stateless(spec: ShardExecutionSpec) -> Result<ShardExecutionOutcome> {
    let on_multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_multi_thread {
        return execute_shard_stateless_inner(spec).await;
    }

    let span = tracing::Span::current();
    multi_thread_runtime_handle()
        .spawn(async move { execute_shard_stateless_inner(spec).await }.instrument(span))
        .await
        .map_err(|e| anyhow::anyhow!("Shard execution task panicked: {e}"))?
}

async fn execute_shard_stateless_inner(spec: ShardExecutionSpec) -> Result<ShardExecutionOutcome> {
    let run_started_at = Utc::now();
    let run_instant = Instant::now();
    let sampler = ResourceSamplerHandle::start(configured_sample_interval());

    let pool_manager = Arc::new(
        PoolManager::new(
            PoolScope::PerRun,
            spec.plan.config.env.clone(),
            Arc::clone(&spec.profiles),
        )
        .with_resolved_variables(
            Arc::clone(&spec.resolved_variables),
            spec.plan.config.strict_variables,
        )
        .with_cosmos_defaults(spec.plan.config.cosmos.clone())
        .with_solr_defaults(spec.plan.config.solr.clone())
        .with_ldap_defaults(spec.plan.config.ldap.clone()),
    );

    if let Err(e) = crate::engine::compiler::validate_profile_references_with_vars(
        &spec.plan,
        &spec.profiles,
        Some(spec.resolved_variables.as_ref()),
    ) {
        pool_manager.shutdown().await;
        let resources = sampler.stop().await;
        let reason = sanitize_single_line_headline(&scrub_secret_substrings(
            &format!("Invalid profile reference: {e:#}"),
            &spec.resolved_variables.secret_values,
        ));
        spec.collector
            .record_non_step_failure(&reason, None, Some(Utc::now()));
        return Ok(ShardExecutionOutcome {
            terminal_status: "Failed".to_string(),
            error_message: Some(reason.clone()),
            hard_error_message: Some(reason),
            vu_stats: Vec::new(),
            resources,
            step_traces_truncated: spec.collector.is_truncated(),
            failure_groups: spec.collector.failure_groups(),
        });
    }

    let is_until_eof = matches!(
        spec.plan.config.iterations,
        Some(CompiledIterations::UntilEof)
    );
    let is_multi_iteration = spec.plan.config.run_duration_ms.is_some()
        || spec.plan.config.adaptive.is_some()
        || is_until_eof
        || matches!(
            spec.plan.config.iterations,
            Some(CompiledIterations::Fixed(n)) if n > 1
        );
    let circuit_breaker = Arc::new(SystemFailureCircuitBreaker::from_config(
        spec.plan.config.circuit_breaker.as_ref(),
        is_multi_iteration && spec.plan.config.mock_strategy != "required",
    ));

    let data_sources = if spec.plan.data_sources.is_empty() {
        None
    } else {
        let distributed_feeds = spec
            .lease_client
            .as_ref()
            .filter(|_| !spec.distributed_feeds.is_empty())
            .map(|client| (&spec.distributed_feeds, Arc::clone(client)));
        match DataSourceRegistry::load_all_for_run(
            &spec.plan.data_sources,
            spec.plan.config.strict_variables,
            &spec.plan.config.env,
            Some(pool_manager.as_ref()),
            &spec.artifacts,
            None,
            None,
            spec.plan.rng_seed,
            spec.plan.config.run_duration_ms.is_some(),
            is_until_eof,
            Some(&spec.plan.run_id),
            distributed_feeds,
        )
        .await
        {
            Ok(reg) => Some(Arc::new(reg)),
            Err(e) => {
                pool_manager.shutdown().await;
                let resources = sampler.stop().await;
                let reason = sanitize_single_line_headline(&scrub_secret_substrings(
                    &format!("Failed to load data sources: {e:#}"),
                    &spec.resolved_variables.secret_values,
                ));
                spec.collector
                    .record_non_step_failure(&reason, None, Some(Utc::now()));
                return Ok(ShardExecutionOutcome {
                    terminal_status: "Failed".to_string(),
                    error_message: Some(reason.clone()),
                    hard_error_message: Some(reason),
                    vu_stats: Vec::new(),
                    resources,
                    step_traces_truncated: spec.collector.is_truncated(),
                    failure_groups: spec.collector.failure_groups(),
                });
            }
        }
    };

    let now_ms = Utc::now().timestamp_millis();
    let elapsed_since_start = Duration::from_millis(
        u64::try_from((now_ms - spec.run_start_epoch_ms).max(0)).unwrap_or(0),
    );
    let anchor_tokio = tokio::time::Instant::now();
    let ramp_up_ms = spec
        .plan
        .config
        .ramp_up
        .as_ref()
        .map_or(0, |r| r.duration_ms);
    let run_deadline = spec.plan.config.run_duration_ms.map(|d| {
        anchor_tokio
            + Duration::from_millis(ramp_up_ms.saturating_add(d))
                .saturating_sub(elapsed_since_start)
    });
    let hard_timeout_deadline = anchor_tokio + Duration::from_millis(spec.plan.config.timeout_ms);

    let shard_vu_count = spec.vu_end.saturating_sub(spec.vu_start) as usize;
    let initial_shard_vus: Vec<(u32, String, DateTime<Utc>)> = (spec.vu_start..spec.vu_end)
        .map(|vu_id| {
            let delay =
                compute_vu_start_delay(vu_id, spec.total_vus, spec.plan.config.ramp_up.as_ref())
                    .saturating_sub(elapsed_since_start);
            let st = if delay > Duration::ZERO {
                "Pending".to_string()
            } else {
                "Running".to_string()
            };
            (vu_id, st, run_started_at)
        })
        .collect();
    let shard_vu_tracker = Arc::new(LiveVuTracker::new(initial_shard_vus));
    if let Some(slot) = &spec.live_handle_slot {
        let live_handle = Arc::new(LiveShardHandle {
            collector: Arc::clone(&spec.collector),
            vu_tracker: Arc::clone(&shard_vu_tracker),
            resource_snapshot: sampler.snapshot_fn(),
            active_vu_counter: spec.active_vu_counter.clone(),
        });
        *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(live_handle);
    }

    let mut handles = Vec::with_capacity(shard_vu_count);

    for vu_id in spec.vu_start..spec.vu_end {
        let plan_clone = Arc::clone(&spec.plan);
        let data_sources_clone = data_sources.clone();
        let pool_manager_clone = Arc::clone(&pool_manager);
        let resolved_vars_clone = Arc::clone(&spec.resolved_variables);
        let collector_clone = Arc::clone(&spec.collector);
        let trace_sink_clone = Arc::clone(&spec.trace_sink);
        let cancel_token_clone = spec.cancellation.clone();
        let cb_clone = Arc::clone(&circuit_breaker);
        let vu_tracker_clone = Arc::clone(&shard_vu_tracker);
        let adaptive_limit_rx = spec.active_vu_limit.clone();
        let adaptive_graceful_stop = spec.graceful_stop.clone();
        let adaptive_active_counter = spec.active_vu_counter.clone();
        let shard_vu_offset = spec.vu_start;
        let start_delay =
            compute_vu_start_delay(vu_id, spec.total_vus, plan_clone.config.ramp_up.as_ref())
                .saturating_sub(elapsed_since_start);

        let handle = task::spawn(async move {
            if start_delay > Duration::ZERO {
                let launch_at = anchor_tokio + start_delay;
                if let Some(early_state) = wait_until_vu_launch(
                    &cancel_token_clone,
                    cb_clone.trip_token(),
                    launch_at,
                    hard_timeout_deadline,
                )
                .await
                {
                    let now = Utc::now();
                    vu_tracker_clone.mark_finished(vu_id, &early_state, now, now, 0);
                    let msg = if early_state == "TimedOut" {
                        Some(format!(
                            "VU {} timed out during ramp-up after {:?}",
                            vu_id,
                            Duration::from_millis(plan_clone.config.timeout_ms)
                        ))
                    } else {
                        None
                    };
                    return VuRunOutcome {
                        vu_id,
                        state: early_state.clone(),
                        started_at: now,
                        completed_at: now,
                        elapsed_ms: 0,
                        is_hard_error: early_state == "TimedOut",
                        error_msg: msg,
                    };
                }
            }

            if cb_clone.is_tripped() {
                let now = Utc::now();
                vu_tracker_clone.mark_finished(vu_id, "Skipped (CB)", now, now, 0);
                return VuRunOutcome {
                    vu_id,
                    state: "Skipped (CB)".to_string(),
                    started_at: now,
                    completed_at: now,
                    elapsed_ms: 0,
                    is_hard_error: false,
                    error_msg: None,
                };
            }

            let vu_started_at = Utc::now();
            vu_tracker_clone.mark_running(vu_id, vu_started_at);
            let vu_instant = Instant::now();
            let mut worker = VuWorker::new_stateless(
                vu_id,
                Arc::clone(&plan_clone),
                run_deadline,
                collector_clone.clone(),
                trace_sink_clone,
            )
            .with_data_sources(data_sources_clone)
            .with_pool_manager(Some(pool_manager_clone))
            .with_resolved_variables(Some(resolved_vars_clone))
            .with_cancellation(cancel_token_clone)
            .with_circuit_breaker(Some(cb_clone.clone()))
            .with_active_vu_limit(adaptive_limit_rx)
            .with_graceful_stop(adaptive_graceful_stop)
            .with_active_vu_counter(adaptive_active_counter)
            .with_shard_vu_offset(shard_vu_offset);

            let timeout_duration =
                hard_timeout_deadline.saturating_duration_since(tokio::time::Instant::now());
            let outcome = tokio::time::timeout(timeout_duration, worker.run()).await;
            let vu_completed_at = Utc::now();
            let vu_elapsed_ms = vu_instant.elapsed().as_millis() as u64;

            let vu_outcome = match outcome {
                Ok(Ok(None)) => VuRunOutcome {
                    vu_id,
                    state: if cb_clone.is_tripped() {
                        let (passed, failed, _) = collector_clone.vu_step_counts(vu_id);
                        if passed + failed == 0 {
                            "Skipped (CB)".to_string()
                        } else {
                            "Aborted (CB)".to_string()
                        }
                    } else if worker.stopped_by_exhaustion() {
                        "Stopped".to_string()
                    } else {
                        "Completed".to_string()
                    },
                    started_at: vu_started_at,
                    completed_at: vu_completed_at,
                    elapsed_ms: vu_elapsed_ms,
                    error_msg: None,
                    is_hard_error: false,
                },
                Ok(Ok(Some(failure_msg))) => VuRunOutcome {
                    vu_id,
                    state: "Failed".to_string(),
                    started_at: vu_started_at,
                    completed_at: vu_completed_at,
                    elapsed_ms: vu_elapsed_ms,
                    error_msg: Some(failure_msg),
                    is_hard_error: false,
                },
                Ok(Err(e)) => VuRunOutcome {
                    vu_id,
                    state: "Failed".to_string(),
                    started_at: vu_started_at,
                    completed_at: vu_completed_at,
                    elapsed_ms: vu_elapsed_ms,
                    error_msg: Some(format!("VU {} failed: {:?}", vu_id, e)),
                    is_hard_error: true,
                },
                Err(_) => VuRunOutcome {
                    vu_id,
                    state: "TimedOut".to_string(),
                    started_at: vu_started_at,
                    completed_at: vu_completed_at,
                    elapsed_ms: vu_elapsed_ms,
                    error_msg: Some(format!(
                        "VU {} timed out after {:?}",
                        vu_id,
                        Duration::from_millis(worker.plan.config.timeout_ms)
                    )),
                    is_hard_error: true,
                },
            };
            vu_tracker_clone.mark_finished(
                vu_id,
                &vu_outcome.state,
                vu_started_at,
                vu_completed_at,
                vu_elapsed_ms,
            );
            vu_outcome
        });
        handles.push(handle);
    }

    let mut outcomes = Vec::with_capacity(handles.len());
    let mut fatal_errors = Vec::new();
    let mut hard_errors = Vec::new();
    for (idx, handle) in handles.into_iter().enumerate() {
        let fallback_vu_id = spec.vu_start.saturating_add(idx as u32);
        match handle.await {
            Ok(vu_outcome) => {
                if let Some(msg) = &vu_outcome.error_msg {
                    let scrubbed =
                        scrub_secret_substrings(msg, &spec.resolved_variables.secret_values);
                    let record_non_step = vu_outcome.state == "TimedOut"
                        || vu_outcome.is_hard_error
                        || spec.collector.vu_step_counts(vu_outcome.vu_id).1 == 0
                        || is_distinct_vu_summary_error(&scrubbed);
                    if record_non_step {
                        spec.collector.record_non_step_failure(
                            &scrubbed,
                            Some(vu_outcome.vu_id),
                            Some(vu_outcome.completed_at),
                        );
                    }
                    fatal_errors.push(scrubbed.clone());
                    if vu_outcome.is_hard_error {
                        hard_errors.push(scrubbed);
                    }
                }
                outcomes.push(vu_outcome);
            }
            Err(join_err) => {
                let msg = crate::profiles::redact_text_secrets(
                    &format!("VU task panicked: {join_err}"),
                    &spec.resolved_variables.secret_values,
                );
                let completed_at = Utc::now();
                spec.collector.record_non_step_failure(
                    &msg,
                    Some(fallback_vu_id),
                    Some(completed_at),
                );
                fatal_errors.push(msg.clone());
                hard_errors.push(msg.clone());
                outcomes.push(VuRunOutcome {
                    vu_id: fallback_vu_id,
                    state: "Failed".to_string(),
                    started_at: run_started_at,
                    completed_at,
                    elapsed_ms: run_instant.elapsed().as_millis() as u64,
                    error_msg: Some(msg),
                    is_hard_error: true,
                });
            }
        }
    }

    if let Some(slot) = &spec.live_handle_slot {
        *slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
    let resources = sampler.stop().await;
    pool_manager.shutdown().await;

    let is_cancelled = spec.cancellation.is_cancelled();
    let vu_stats = build_vu_stats(outcomes, &spec.collector, is_cancelled);
    let (passed_steps, failed_steps) = spec.collector.step_totals();
    let cb_tripped_reason = circuit_breaker.tripped_reason().map(|r| {
        let scrubbed = scrub_secret_substrings(&r, &spec.resolved_variables.secret_values);
        spec.collector
            .record_non_step_failure(&scrubbed, None, Some(Utc::now()));
        scrubbed
    });
    if let Some(cb_reason) = &cb_tripped_reason {
        fatal_errors.insert(0, cb_reason.clone());
        hard_errors.insert(0, cb_reason.clone());
    }
    let failure_groups = spec.collector.failure_groups();
    let cb_priority: Vec<String> = cb_tripped_reason.into_iter().collect();
    let error_message = (!fatal_errors.is_empty()).then(|| {
        let groups_for_msg = if failure_groups.is_empty() {
            let mut agg = FailureGroupAggregator::default();
            for err in &fatal_errors {
                agg.record(None, err, None, Some(Utc::now()));
            }
            agg.to_groups()
        } else {
            failure_groups.clone()
        };
        sanitize_single_line_headline(&scrub_secret_substrings(
            &format_run_failed_headline(
                &vu_stats,
                passed_steps,
                passed_steps + failed_steps,
                &cb_priority,
                &groups_for_msg,
            ),
            &spec.resolved_variables.secret_values,
        ))
    });
    let hard_error_message = (!hard_errors.is_empty()).then(|| {
        let mut hard_agg = FailureGroupAggregator::default();
        for err in &hard_errors {
            hard_agg.record(None, err, None, Some(Utc::now()));
        }
        let hard_groups = hard_agg.to_groups();
        sanitize_single_line_headline(&scrub_secret_substrings(
            &format_run_failed_headline(
                &vu_stats,
                passed_steps,
                passed_steps + failed_steps,
                &cb_priority,
                &hard_groups,
            ),
            &spec.resolved_variables.secret_values,
        ))
    });
    let sla_gates_run = is_multi_iteration
        && spec
            .plan
            .validation
            .as_ref()
            .and_then(|v| v.business_rules.as_ref())
            .is_some_and(|r| !r.is_empty());

    let terminal_status = if is_cancelled {
        "Cancelled".to_string()
    } else if (!sla_gates_run && error_message.is_some()) || hard_error_message.is_some() {
        "Failed".to_string()
    } else {
        "Completed".to_string()
    };

    Ok(ShardExecutionOutcome {
        terminal_status,
        error_message,
        hard_error_message,
        vu_stats,
        resources,
        step_traces_truncated: spec.collector.is_truncated(),
        failure_groups,
    })
}

/// Computes the startup delay for a virtual user under the configured ramp-up strategy.
#[must_use]
pub fn compute_vu_start_delay(
    vu_id: u32,
    total_vus: u32,
    ramp_up: Option<&CompiledRampUp>,
) -> Duration {
    let Some(ramp) = ramp_up else {
        return Duration::ZERO;
    };
    if total_vus <= 1 || ramp.duration_ms == 0 || vu_id == 0 {
        return Duration::ZERO;
    }

    let vu = vu_id.min(total_vus - 1);
    let delay_ms = match ramp.strategy {
        RampUpStrategy::Linear => {
            ((u128::from(ramp.duration_ms) * u128::from(vu)) / u128::from(total_vus - 1)) as u64
        }
        RampUpStrategy::Step => {
            let num_steps = ramp
                .steps
                .unwrap_or_else(|| total_vus.clamp(1, 5))
                .clamp(1, total_vus);
            if num_steps <= 1 {
                0
            } else {
                let bucket = (u128::from(vu) * u128::from(num_steps)) / u128::from(total_vus);
                ((u128::from(ramp.duration_ms) * bucket) / u128::from(num_steps - 1)) as u64
            }
        }
        RampUpStrategy::NormalDistribution => {
            let p = (f64::from(vu) + 0.5) / f64::from(total_vus);
            let z = standard_normal_inv_cdf(p);
            let z_max = standard_normal_inv_cdf(1.0 - 0.5 / f64::from(total_vus));
            let norm = if z_max <= f64::EPSILON {
                0.0
            } else {
                ((z + z_max) / (2.0 * z_max)).clamp(0.0, 1.0)
            };
            (norm * ramp.duration_ms as f64).round() as u64
        }
    };

    Duration::from_millis(delay_ms)
}

async fn wait_until_vu_launch(
    cancel_token: &CancellationToken,
    cb_trip_token: &CancellationToken,
    launch_at: tokio::time::Instant,
    hard_timeout_deadline: tokio::time::Instant,
) -> Option<String> {
    if cancel_token.is_cancelled() {
        return Some("Cancelled".to_string());
    }
    if cb_trip_token.is_cancelled() {
        return Some("Skipped (CB)".to_string());
    }
    let now = tokio::time::Instant::now();
    if now >= hard_timeout_deadline {
        return Some("TimedOut".to_string());
    }
    if now >= launch_at {
        return None;
    }

    let wake_at = launch_at.min(hard_timeout_deadline);
    tokio::select! {
        biased;
        _ = cancel_token.cancelled() => Some("Cancelled".to_string()),
        _ = cb_trip_token.cancelled() => Some("Skipped (CB)".to_string()),
        _ = tokio::time::sleep_until(wake_at) => {
            if tokio::time::Instant::now() >= hard_timeout_deadline && launch_at > hard_timeout_deadline {
                Some("TimedOut".to_string())
            } else {
                None
            }
        }
    }
}

/// Rational approximation of the standard normal inverse CDF (Acklam's algorithm, error < 1.15e-9).
fn standard_normal_inv_cdf(p: f64) -> f64 {
    const A: [f64; 6] = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239,
    ];
    const B: [f64; 5] = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    const C: [f64; 6] = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838,
        -2.549_732_539_343_734,
        4.374_664_141_464_968,
        2.938_163_982_698_783,
    ];
    const D: [f64; 4] = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996,
        3.754_408_661_907_416,
    ];
    const P_LOW: f64 = 0.02425;
    const P_HIGH: f64 = 1.0 - P_LOW;

    if p <= 0.0 {
        return f64::NEG_INFINITY;
    }
    if p >= 1.0 {
        return f64::INFINITY;
    }

    if p < P_LOW {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p <= P_HIGH {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_vu_start_delay_linear_and_single_vu() {
        let linear = CompiledRampUp {
            strategy: RampUpStrategy::Linear,
            duration_ms: 10_000,
            steps: None,
        };
        assert_eq!(compute_vu_start_delay(0, 1, Some(&linear)), Duration::ZERO);
        assert_eq!(compute_vu_start_delay(0, 5, None), Duration::ZERO);

        let delays: Vec<u128> = (0..5)
            .map(|id| compute_vu_start_delay(id, 5, Some(&linear)).as_millis())
            .collect();
        assert_eq!(delays, vec![0, 2_500, 5_000, 7_500, 10_000]);
    }

    #[test]
    fn test_compute_vu_start_delay_step_variants() {
        let step_explicit = CompiledRampUp {
            strategy: RampUpStrategy::Step,
            duration_ms: 10_000,
            steps: Some(3),
        };
        let delays: Vec<u128> = (0..6)
            .map(|id| compute_vu_start_delay(id, 6, Some(&step_explicit)).as_millis())
            .collect();
        assert_eq!(delays, vec![0, 0, 5_000, 5_000, 10_000, 10_000]);

        // steps > total_vus clamps to total_vus cleanly without exceeding duration_ms
        let clamped = CompiledRampUp {
            strategy: RampUpStrategy::Step,
            duration_ms: 6_000,
            steps: Some(20),
        };
        let clamped_delays: Vec<u128> = (0..4)
            .map(|id| compute_vu_start_delay(id, 4, Some(&clamped)).as_millis())
            .collect();
        assert_eq!(clamped_delays, vec![0, 2_000, 4_000, 6_000]);

        // steps = 1 starts all VUs immediately
        let single_step = CompiledRampUp {
            strategy: RampUpStrategy::Step,
            duration_ms: 5_000,
            steps: Some(1),
        };
        for id in 0..4 {
            assert_eq!(
                compute_vu_start_delay(id, 4, Some(&single_step)),
                Duration::ZERO
            );
        }
    }

    #[test]
    fn test_compute_vu_start_delay_normal_distribution_and_probit_accuracy() {
        assert!((standard_normal_inv_cdf(0.5) - 0.0).abs() < 1e-12);
        assert!((standard_normal_inv_cdf(0.841_344_746) - 1.0).abs() < 1e-6);
        assert!((standard_normal_inv_cdf(0.975) - 1.959_963_984).abs() < 1e-6);
        assert!((standard_normal_inv_cdf(0.99) - 2.326_347_874).abs() < 1e-6);

        let normal = CompiledRampUp {
            strategy: RampUpStrategy::NormalDistribution,
            duration_ms: 10_000,
            steps: None,
        };
        let total = 20;
        let delays: Vec<u64> = (0..total)
            .map(|id| compute_vu_start_delay(id, total, Some(&normal)).as_millis() as u64)
            .collect();

        assert_eq!(delays[0], 0);
        assert_eq!(delays[(total - 1) as usize], 10_000);
        for w in delays.windows(2) {
            assert!(w[0] <= w[1], "delays must be monotonic: {:?}", delays);
        }
        // Normal distribution launches VUs densely near the center (smaller inter-arrival gap at midpoint than tails)
        let tail_gap = delays[1] - delays[0];
        let mid_gap = delays[10] - delays[9];
        assert!(
            mid_gap < tail_gap,
            "expected center gap ({}ms) < tail gap ({}ms)",
            mid_gap,
            tail_gap
        );
    }
}
