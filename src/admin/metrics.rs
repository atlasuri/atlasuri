use crate::admin::server::RunLimiter;
use actix_web::{
    body::MessageBody,
    dev::{ServiceRequest, ServiceResponse},
    middleware::Next,
    web,
};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

const HISTOGRAM_BUCKETS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

const LEASE_HISTOGRAM_BUCKETS: [f64; 12] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
];

const INDEX_BUILD_BUCKETS: [f64; 9] = [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RunMetricKey {
    state: String,
    namespace: String,
    env: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StepMetricKey {
    protocol: String,
    status: String,
    namespace: String,
    step: String,
    env: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StepDurationKey {
    protocol: String,
    namespace: String,
    step: String,
    env: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct HttpMetricKey {
    route: String,
    status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ScheduledRunKey {
    target_type: String,
    outcome: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SuiteRunMetricKey {
    suite: String,
    state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CircuitBreakerTripKey {
    namespace: String,
    env: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct DataFeedRowsLeasedKey {
    namespace: String,
    source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RunProgressKey {
    namespace: String,
    env: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct DataFeedRowsRemainingKey {
    namespace: String,
    source: String,
}

#[derive(Debug, Clone)]
struct IndexBuildHistogramState {
    bucket_counts: [u64; INDEX_BUILD_BUCKETS.len()],
    count: u64,
    sum: f64,
}

impl Default for IndexBuildHistogramState {
    fn default() -> Self {
        Self {
            bucket_counts: [0; INDEX_BUILD_BUCKETS.len()],
            count: 0,
            sum: 0.0,
        }
    }
}

impl IndexBuildHistogramState {
    fn observe(&mut self, value_secs: f64) {
        let clamped = if value_secs.is_finite() && value_secs >= 0.0 {
            value_secs
        } else {
            0.0
        };
        for (idx, bound) in INDEX_BUILD_BUCKETS.iter().enumerate() {
            if clamped <= *bound {
                self.bucket_counts[idx] += 1;
            }
        }
        self.count += 1;
        self.sum += clamped;
    }
}

#[derive(Debug, Clone)]
struct LeaseHistogramState {
    bucket_counts: [u64; LEASE_HISTOGRAM_BUCKETS.len()],
    count: u64,
    sum: f64,
}

impl Default for LeaseHistogramState {
    fn default() -> Self {
        Self {
            bucket_counts: [0; LEASE_HISTOGRAM_BUCKETS.len()],
            count: 0,
            sum: 0.0,
        }
    }
}

impl LeaseHistogramState {
    fn observe(&mut self, value_secs: f64) {
        let clamped = if value_secs.is_finite() && value_secs >= 0.0 {
            value_secs
        } else {
            0.0
        };
        for (idx, bound) in LEASE_HISTOGRAM_BUCKETS.iter().enumerate() {
            if clamped <= *bound {
                self.bucket_counts[idx] += 1;
            }
        }
        self.count += 1;
        self.sum += clamped;
    }
}

#[derive(Debug, Clone)]
struct HistogramState {
    bucket_counts: [u64; HISTOGRAM_BUCKETS.len()],
    count: u64,
    sum: f64,
}

impl Default for HistogramState {
    fn default() -> Self {
        Self {
            bucket_counts: [0; HISTOGRAM_BUCKETS.len()],
            count: 0,
            sum: 0.0,
        }
    }
}

impl HistogramState {
    fn observe(&mut self, value_secs: f64) {
        let clamped = if value_secs.is_finite() && value_secs >= 0.0 {
            value_secs
        } else {
            0.0
        };
        for (idx, bound) in HISTOGRAM_BUCKETS.iter().enumerate() {
            if clamped <= *bound {
                self.bucket_counts[idx] += 1;
            }
        }
        self.count += 1;
        self.sum += clamped;
    }
}

/// Prometheus `0.0.4` metrics registry with bounded label cardinality (no `run_id` labels).
#[derive(Debug, Default)]
pub struct PrometheusMetrics {
    runs_total: RwLock<BTreeMap<RunMetricKey, u64>>,
    steps_total: RwLock<BTreeMap<StepMetricKey, u64>>,
    step_duration_seconds: RwLock<BTreeMap<StepDurationKey, HistogramState>>,
    http_requests_total: RwLock<BTreeMap<HttpMetricKey, u64>>,
    sled_runs_stored: AtomicU64,
    retention_pruned_runs_total: AtomicU64,
    test_cases_total: RwLock<BTreeMap<String, u64>>,
    suites_total: AtomicU64,
    schedules_enabled: AtomicU64,
    scheduled_runs_total: RwLock<BTreeMap<ScheduledRunKey, u64>>,
    suite_runs_total: RwLock<BTreeMap<SuiteRunMetricKey, u64>>,
    process_cpu_percent_bits: AtomicU64,
    process_memory_used_bytes: AtomicU64,
    process_memory_total_bytes: AtomicU64,
    cluster_managers_online: AtomicU64,
    cluster_workers_online: AtomicU64,
    cluster_vu_capacity: AtomicU64,
    cluster_active_vus: AtomicU64,
    cluster_queued_runs: AtomicU64,
    cluster_queued_vus: AtomicU64,
    lost_shards_total: AtomicU64,
    shard_failovers_lease_expired: AtomicU64,
    shard_failovers_worker_draining: AtomicU64,
    shard_rebalances_elastic: AtomicU64,
    shard_rebalances_drain: AtomicU64,
    stale_epoch_rejections_total: AtomicU64,
    cluster_adaptive_headroom_vus: AtomicU64,
    cluster_vu_demand_ratio_bits: AtomicU64,
    cluster_desired_workers: RwLock<BTreeMap<String, u64>>,
    scale_webhook_requests_total: RwLock<BTreeMap<String, u64>>,
    circuit_breaker_trips_total: RwLock<BTreeMap<CircuitBreakerTripKey, u64>>,
    data_feed_rows_leased_total: RwLock<BTreeMap<DataFeedRowsLeasedKey, u64>>,
    data_feed_cache_requests_total: RwLock<BTreeMap<String, u64>>,
    data_feed_lease_duration_seconds: RwLock<BTreeMap<String, LeaseHistogramState>>,
    data_feed_stream_bytes_total: RwLock<BTreeMap<String, u64>>,
    run_progress_ratio: RwLock<BTreeMap<RunProgressKey, f64>>,
    data_feed_rows_remaining: RwLock<BTreeMap<DataFeedRowsRemainingKey, u64>>,
    data_feed_index_bytes: RwLock<BTreeMap<String, u64>>,
    data_feed_index_build_seconds: RwLock<IndexBuildHistogramState>,
    data_feed_sidecar_total: RwLock<BTreeMap<String, u64>>,
    db_pool_max_connections: AtomicU64,
    db_pool_connections_total: AtomicU64,
    db_pool_connections_idle: AtomicU64,
}

impl PrometheusMetrics {
    /// Creates an empty Prometheus metrics registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Increments `atlasuri_runs_total{state,namespace,env}`.
    pub fn record_run(&self, state: &str, namespace: &str, env: &str) {
        let key = RunMetricKey {
            state: state.to_string(),
            namespace: namespace.to_string(),
            env: env.to_string(),
        };
        let mut guard = self.runs_total.write().unwrap_or_else(|e| e.into_inner());
        *guard.entry(key).or_insert(0) += 1;
    }

    /// Increments `atlasuri_steps_total{protocol,status,namespace,step,env}` and observes step latency.
    pub fn record_step(
        &self,
        protocol: &str,
        status: &str,
        namespace: &str,
        step: &str,
        env: &str,
        duration_secs: f64,
    ) {
        let step_key = StepMetricKey {
            protocol: protocol.to_string(),
            status: status.to_string(),
            namespace: namespace.to_string(),
            step: step.to_string(),
            env: env.to_string(),
        };
        {
            let mut guard = self.steps_total.write().unwrap_or_else(|e| e.into_inner());
            *guard.entry(step_key).or_insert(0) += 1;
        }
        let hist_key = StepDurationKey {
            protocol: protocol.to_string(),
            namespace: namespace.to_string(),
            step: step.to_string(),
            env: env.to_string(),
        };
        let mut hguard = self
            .step_duration_seconds
            .write()
            .unwrap_or_else(|e| e.into_inner());
        hguard.entry(hist_key).or_default().observe(duration_secs);
    }

    /// Increments `atlasuri_http_requests_total{route,status}` using a normalized route pattern.
    pub fn record_http_request(&self, route: &str, status: u16) {
        let key = HttpMetricKey {
            route: route.to_string(),
            status: status.to_string(),
        };
        let mut guard = self
            .http_requests_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(key).or_insert(0) += 1;
    }

    /// Adds pruned run count to `atlasuri_retention_pruned_runs_total`.
    pub fn add_retention_pruned(&self, count: u64) {
        if count > 0 {
            self.retention_pruned_runs_total
                .fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Sets `atlasuri_sled_runs_stored`.
    pub fn set_sled_runs_stored(&self, count: u64) {
        self.sled_runs_stored.store(count, Ordering::Relaxed);
    }

    /// Updates SQL storage connection pool gauges (`max_connections`, `total`, `idle`).
    pub fn set_db_pool_metrics(&self, max_connections: u32, total: u32, idle: usize) {
        self.db_pool_max_connections
            .store(u64::from(max_connections), Ordering::Relaxed);
        self.db_pool_connections_total
            .store(u64::from(total), Ordering::Relaxed);
        self.db_pool_connections_idle
            .store(u64::try_from(idle).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Updates `atlasuri_test_cases_total`, `atlasuri_suites_total`, and `atlasuri_schedules_enabled`.
    pub fn set_testcase_inventory(&self, summary: &crate::testcases::store::TestCaseCountsSummary) {
        {
            let mut guard = self
                .test_cases_total
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = summary.test_cases_by_status.clone();
        }
        self.suites_total
            .store(summary.suites_total, Ordering::Relaxed);
        self.schedules_enabled
            .store(summary.schedules_enabled, Ordering::Relaxed);
    }

    /// Increments `atlasuri_scheduled_runs_total{target_type,outcome}`.
    pub fn record_scheduled_run(&self, target_type: &str, outcome: &str) {
        let key = ScheduledRunKey {
            target_type: target_type.to_string(),
            outcome: outcome.to_string(),
        };
        let mut guard = self
            .scheduled_runs_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(key).or_insert(0) += 1;
    }

    /// Increments `atlasuri_suite_runs_total{suite,state}`.
    pub fn record_suite_run(&self, suite: &str, state: &str) {
        let key = SuiteRunMetricKey {
            suite: suite.to_string(),
            state: state.to_string(),
        };
        let mut guard = self
            .suite_runs_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(key).or_insert(0) += 1;
    }

    /// Increments `atlasuri_circuit_breaker_trips_total{namespace,env}`.
    pub fn record_circuit_breaker_trip(&self, namespace: &str, env: &str) {
        let key = CircuitBreakerTripKey {
            namespace: namespace.to_string(),
            env: env.to_string(),
        };
        let mut guard = self
            .circuit_breaker_trips_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(key).or_insert(0) += 1;
    }

    /// Updates `atlasuri_process_*` resource gauges from the background `sysinfo` sampler.
    pub fn set_process_resources(&self, cpu_percent: f64, mem_used: u64, mem_total: u64) {
        let clean_cpu = if cpu_percent.is_finite() {
            cpu_percent
        } else {
            0.0
        };
        self.process_cpu_percent_bits
            .store(clean_cpu.to_bits(), Ordering::Relaxed);
        self.process_memory_used_bytes
            .store(mem_used, Ordering::Relaxed);
        self.process_memory_total_bytes
            .store(mem_total, Ordering::Relaxed);
    }

    /// Updates live cluster gauges from [`crate::cluster::topology::ClusterSummary`].
    pub fn set_cluster_topology(&self, summary: &crate::cluster::topology::ClusterSummary) {
        self.cluster_managers_online
            .store(summary.managers_online as u64, Ordering::Relaxed);
        self.cluster_workers_online
            .store(summary.workers_online as u64, Ordering::Relaxed);
        self.cluster_vu_capacity
            .store(u64::from(summary.total_vu_capacity), Ordering::Relaxed);
        self.cluster_active_vus
            .store(u64::from(summary.active_vus), Ordering::Relaxed);
        self.cluster_queued_runs
            .store(summary.queued_runs as u64, Ordering::Relaxed);
        self.cluster_queued_vus
            .store(summary.queued_vus, Ordering::Relaxed);
    }

    /// Increments `atlasuri_lost_shards_total` when expired shard leases are reaped.
    pub fn record_lost_shards(&self, count: u64) {
        if count > 0 {
            self.lost_shards_total.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Increments `atlasuri_shard_failovers_total{reason="..."}`.
    pub fn record_shard_failover(&self, reason: &str) {
        if reason == "worker_draining" || reason == "worker_draining_sigterm" {
            self.shard_failovers_worker_draining
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.shard_failovers_lease_expired
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Increments `atlasuri_shard_rebalances_total{kind="..."}`.
    pub fn record_shard_rebalance(&self, kind: &str) {
        if kind == "drain_handoff" {
            self.shard_rebalances_drain.fetch_add(1, Ordering::Relaxed);
        } else {
            self.shard_rebalances_elastic
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Increments `atlasuri_stale_epoch_rejections_total`.
    pub fn record_stale_epoch_rejection(&self) {
        self.stale_epoch_rejections_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `atlasuri_data_feed_rows_leased_total{namespace,source}` by `count`.
    pub fn record_data_feed_rows_leased(&self, namespace: &str, source: &str, count: u64) {
        if count == 0 {
            return;
        }
        let key = DataFeedRowsLeasedKey {
            namespace: namespace.to_string(),
            source: source.to_string(),
        };
        let mut guard = self
            .data_feed_rows_leased_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(key).or_insert(0) += count;
    }

    /// Increments `atlasuri_data_feed_cache_requests_total{result}` (`hit_shared`, `hit_local`, `miss`).
    pub fn record_data_feed_cache_request(&self, result: &str, count: u64) {
        if count == 0 {
            return;
        }
        let mut guard = self
            .data_feed_cache_requests_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(result.to_string()).or_insert(0) += count;
    }

    /// Observes database lease update latency in `atlasuri_data_feed_lease_duration_seconds{backend}`.
    pub fn observe_data_feed_lease_duration(&self, backend: &str, duration_secs: f64) {
        let mut guard = self
            .data_feed_lease_duration_seconds
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .entry(backend.to_string())
            .or_default()
            .observe(duration_secs);
    }

    /// Increments `atlasuri_data_feed_stream_bytes_total{direction}` (`tx` or `rx`).
    pub fn record_data_feed_stream_bytes(&self, direction: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut guard = self
            .data_feed_stream_bytes_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(direction.to_string()).or_insert(0) += bytes;
    }

    /// Sets `atlasuri_data_feed_index_bytes{format}` (`raw` or `elias_fano`).
    pub fn set_data_feed_index_bytes(&self, format: &str, bytes: u64) {
        let mut guard = self
            .data_feed_index_bytes
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.insert(format.to_string(), bytes);
    }

    /// Observes index build/rebuild duration in `atlasuri_data_feed_index_build_seconds`.
    pub fn observe_data_feed_index_build(&self, duration_secs: f64) {
        let mut guard = self
            .data_feed_index_build_seconds
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.observe(duration_secs);
    }

    /// Increments `atlasuri_data_feed_sidecar_total{result}` (`hit`, `miss`, `corrupt`, `version_mismatch`).
    pub fn record_data_feed_sidecar(&self, result: &str, count: u64) {
        if count == 0 {
            return;
        }
        let mut guard = self
            .data_feed_sidecar_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(result.to_string()).or_insert(0) += count;
    }

    /// Replaces active-run `atlasuri_run_progress_ratio{namespace,env}` and
    /// `atlasuri_data_feed_rows_remaining{namespace,source}` gauges (bounded labels, no `run_id`).
    pub fn set_live_run_telemetry(
        &self,
        progress_by_ns_env: BTreeMap<(String, String), f64>,
        remaining_by_ns_source: BTreeMap<(String, String), u64>,
    ) {
        {
            let mut guard = self
                .run_progress_ratio
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = progress_by_ns_env
                .into_iter()
                .map(|((namespace, env), ratio)| {
                    (
                        RunProgressKey { namespace, env },
                        if ratio.is_finite() {
                            ratio.clamp(0.0, 1.0)
                        } else {
                            0.0
                        },
                    )
                })
                .collect();
        }
        {
            let mut guard = self
                .data_feed_rows_remaining
                .write()
                .unwrap_or_else(|e| e.into_inner());
            *guard = remaining_by_ns_source
                .into_iter()
                .map(|((namespace, source), rem)| {
                    (DataFeedRowsRemainingKey { namespace, source }, rem)
                })
                .collect();
        }
    }

    /// Updates Stage 5 autoscaler demand gauges across all pools.
    pub fn update_autoscaler_demand(
        &self,
        adaptive_headroom_vus: u64,
        vu_demand_ratio: f64,
        desired_workers_by_pool: &BTreeMap<String, u32>,
    ) {
        self.cluster_adaptive_headroom_vus
            .store(adaptive_headroom_vus, Ordering::Relaxed);
        let safe_ratio = if vu_demand_ratio.is_finite() && vu_demand_ratio >= 0.0 {
            vu_demand_ratio
        } else {
            0.0
        };
        self.cluster_vu_demand_ratio_bits
            .store(safe_ratio.to_bits(), Ordering::Relaxed);
        let mut guard = self
            .cluster_desired_workers
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.clear();
        for (pool, desired) in desired_workers_by_pool {
            guard.insert(pool.clone(), u64::from(*desired));
        }
    }

    /// Increments `atlasuri_scale_webhook_requests_total{outcome}`.
    pub fn record_scale_webhook_outcome(&self, outcome: &str) {
        let mut guard = self
            .scale_webhook_requests_total
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard.entry(outcome.to_string()).or_insert(0) += 1;
    }

    /// Renders all metrics in Prometheus text exposition format (`0.0.4`).
    #[must_use]
    #[hotpath::measure]
    pub fn render(&self, limiter: &RunLimiter) -> String {
        let mut out = String::with_capacity(2048);

        let active_runs = limiter.active_runs();
        let active_vus = limiter.active_vus();
        write_gauge(
            &mut out,
            "atlasuri_active_runs",
            "Current number of active test runs",
            active_runs,
        );
        write_gauge(
            &mut out,
            "atlasuri_active_vus",
            "Current number of active Virtual Users",
            active_vus,
        );
        write_gauge(
            &mut out,
            "atlasuri_max_concurrent_runs",
            "Configured maximum concurrent test runs",
            limiter.max_concurrent_runs(),
        );
        write_gauge(
            &mut out,
            "atlasuri_max_active_vus",
            "Configured maximum concurrent active Virtual Users",
            limiter.max_active_vus(),
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_runs_total Total finished test runs by state, namespace, and env"
        );
        let _ = writeln!(out, "# TYPE atlasuri_runs_total counter");
        for (k, v) in self
            .runs_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_runs_total{{state=\"{}\",namespace=\"{}\",env=\"{}\"}} {}",
                escape_label_value(&k.state),
                escape_label_value(&k.namespace),
                escape_label_value(&k.env),
                v
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_steps_total Total executed steps by protocol, status, namespace, step, and env"
        );
        let _ = writeln!(out, "# TYPE atlasuri_steps_total counter");
        for (k, v) in self
            .steps_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_steps_total{{protocol=\"{}\",status=\"{}\",namespace=\"{}\",step=\"{}\",env=\"{}\"}} {}",
                escape_label_value(&k.protocol),
                escape_label_value(&k.status),
                escape_label_value(&k.namespace),
                escape_label_value(&k.step),
                escape_label_value(&k.env),
                v
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_step_duration_seconds Step execution latency distribution in seconds"
        );
        let _ = writeln!(out, "# TYPE atlasuri_step_duration_seconds histogram");
        for (k, hist) in self
            .step_duration_seconds
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let proto = escape_label_value(&k.protocol);
            let ns = escape_label_value(&k.namespace);
            let step = escape_label_value(&k.step);
            let env = escape_label_value(&k.env);
            for (idx, bound) in HISTOGRAM_BUCKETS.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "atlasuri_step_duration_seconds_bucket{{protocol=\"{proto}\",namespace=\"{ns}\",step=\"{step}\",env=\"{env}\",le=\"{bound}\"}} {}",
                    hist.bucket_counts[idx]
                );
            }
            let _ = writeln!(
                out,
                "atlasuri_step_duration_seconds_bucket{{protocol=\"{proto}\",namespace=\"{ns}\",step=\"{step}\",env=\"{env}\",le=\"+Inf\"}} {}",
                hist.count
            );
            let _ = writeln!(
                out,
                "atlasuri_step_duration_seconds_sum{{protocol=\"{proto}\",namespace=\"{ns}\",step=\"{step}\",env=\"{env}\"}} {:.6}",
                hist.sum
            );
            let _ = writeln!(
                out,
                "atlasuri_step_duration_seconds_count{{protocol=\"{proto}\",namespace=\"{ns}\",step=\"{step}\",env=\"{env}\"}} {}",
                hist.count
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_http_requests_total Total HTTP requests handled by the Atlasuri admin server"
        );
        let _ = writeln!(out, "# TYPE atlasuri_http_requests_total counter");
        for (k, v) in self
            .http_requests_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_http_requests_total{{route=\"{}\",status=\"{}\"}} {}",
                escape_label_value(&k.route),
                escape_label_value(&k.status),
                v
            );
        }

        write_gauge(
            &mut out,
            "atlasuri_sled_runs_stored",
            "Number of test runs currently stored in Sled",
            self.sled_runs_stored.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_retention_pruned_runs_total Total runs removed by Sled retention pruning"
        );
        let _ = writeln!(out, "# TYPE atlasuri_retention_pruned_runs_total counter");
        let _ = writeln!(
            out,
            "atlasuri_retention_pruned_runs_total {}",
            self.retention_pruned_runs_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_circuit_breaker_trips_total Total runs stopped by system-failure moving-window circuit breaker"
        );
        let _ = writeln!(out, "# TYPE atlasuri_circuit_breaker_trips_total counter");
        for (k, v) in self
            .circuit_breaker_trips_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_circuit_breaker_trips_total{{namespace=\"{}\",env=\"{}\"}} {}",
                escape_label_value(&k.namespace),
                escape_label_value(&k.env),
                v
            );
        }

        let cpu_pct = f64::from_bits(self.process_cpu_percent_bits.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "# HELP atlasuri_process_cpu_percent Latest sampled atlasuri process CPU usage percentage"
        );
        let _ = writeln!(out, "# TYPE atlasuri_process_cpu_percent gauge");
        let _ = writeln!(out, "atlasuri_process_cpu_percent {:.4}", cpu_pct);

        write_gauge(
            &mut out,
            "atlasuri_process_memory_used_bytes",
            "Latest sampled atlasuri process resident memory (RSS) in bytes",
            self.process_memory_used_bytes.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_process_memory_total_bytes",
            "Latest sampled total system memory in bytes",
            self.process_memory_total_bytes.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_test_cases_total Number of managed test cases by status"
        );
        let _ = writeln!(out, "# TYPE atlasuri_test_cases_total gauge");
        for (status, count) in self
            .test_cases_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_test_cases_total{{status=\"{}\"}} {}",
                escape_label_value(status),
                count
            );
        }

        write_gauge(
            &mut out,
            "atlasuri_suites_total",
            "Number of configured test suites",
            self.suites_total.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_schedules_enabled",
            "Number of currently enabled execution schedules",
            self.schedules_enabled.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_scheduled_runs_total Total scheduler evaluation outcomes by target type and outcome"
        );
        let _ = writeln!(out, "# TYPE atlasuri_scheduled_runs_total counter");
        for (k, v) in self
            .scheduled_runs_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_scheduled_runs_total{{target_type=\"{}\",outcome=\"{}\"}} {}",
                escape_label_value(&k.target_type),
                escape_label_value(&k.outcome),
                v
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_suite_runs_total Total finished suite runs by suite name and state"
        );
        let _ = writeln!(out, "# TYPE atlasuri_suite_runs_total counter");
        for (k, v) in self
            .suite_runs_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_suite_runs_total{{suite=\"{}\",state=\"{}\"}} {}",
                escape_label_value(&k.suite),
                escape_label_value(&k.state),
                v
            );
        }

        write_gauge(
            &mut out,
            "atlasuri_managers_online",
            "Number of currently online Atlasuri managers",
            self.cluster_managers_online.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_workers_online",
            "Number of currently online Atlasuri workers",
            self.cluster_workers_online.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_cluster_vu_capacity",
            "Total non-offline cluster VU capacity across workers",
            self.cluster_vu_capacity.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_cluster_active_vus",
            "Current active VUs running across cluster workers",
            self.cluster_active_vus.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_queued_runs",
            "Number of runs waiting in the FIFO cluster queue",
            self.cluster_queued_runs.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_queued_vus",
            "Total requested VUs across runs waiting in the FIFO cluster queue",
            self.cluster_queued_vus.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_cluster_adaptive_headroom_vus",
            "Additional VUs needed by active adaptive runs approaching worker or CPU capacity",
            self.cluster_adaptive_headroom_vus.load(Ordering::Relaxed),
        );
        let demand_ratio =
            f64::from_bits(self.cluster_vu_demand_ratio_bits.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "# HELP atlasuri_cluster_vu_demand_ratio Ratio of total VU demand (active + queued + adaptive headroom) to cluster capacity"
        );
        let _ = writeln!(out, "# TYPE atlasuri_cluster_vu_demand_ratio gauge");
        let _ = writeln!(out, "atlasuri_cluster_vu_demand_ratio {demand_ratio:.4}");
        {
            let desired = self
                .cluster_desired_workers
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let _ = writeln!(
                out,
                "# HELP atlasuri_cluster_desired_workers Desired number of worker replicas per pool for KEDA/HPA scaling"
            );
            let _ = writeln!(out, "# TYPE atlasuri_cluster_desired_workers gauge");
            for (pool, val) in desired.iter() {
                let esc = escape_label_value(pool);
                let _ = writeln!(out, "atlasuri_cluster_desired_workers{{pool=\"{esc}\"}} {val}");
            }
        }
        {
            let outcomes = self
                .scale_webhook_requests_total
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let _ = writeln!(
                out,
                "# HELP atlasuri_scale_webhook_requests_total Total scale webhook notifications by outcome"
            );
            let _ = writeln!(out, "# TYPE atlasuri_scale_webhook_requests_total counter");
            for key in ["ok", "error", "throttled"] {
                let val = outcomes.get(key).copied().unwrap_or(0);
                let _ = writeln!(
                    out,
                    "atlasuri_scale_webhook_requests_total{{outcome=\"{key}\"}} {val}"
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP atlasuri_lost_shards_total Total shards failed due to expired worker leases"
        );
        let _ = writeln!(out, "# TYPE atlasuri_lost_shards_total counter");
        let _ = writeln!(
            out,
            "atlasuri_lost_shards_total {}",
            self.lost_shards_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_shard_failovers_total Total shard failovers triggered by worker lease expiry or graceful drain"
        );
        let _ = writeln!(out, "# TYPE atlasuri_shard_failovers_total counter");
        let _ = writeln!(
            out,
            "atlasuri_shard_failovers_total{{reason=\"lease_expired\"}} {}",
            self.shard_failovers_lease_expired.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "atlasuri_shard_failovers_total{{reason=\"worker_draining\"}} {}",
            self.shard_failovers_worker_draining.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_shard_rebalances_total Total elastic scale-out or drain handoff shard rebalance events"
        );
        let _ = writeln!(out, "# TYPE atlasuri_shard_rebalances_total counter");
        let _ = writeln!(
            out,
            "atlasuri_shard_rebalances_total{{kind=\"elastic_scale_out\"}} {}",
            self.shard_rebalances_elastic.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "atlasuri_shard_rebalances_total{{kind=\"drain_handoff\"}} {}",
            self.shard_rebalances_drain.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_stale_epoch_rejections_total Total stale-epoch worker payloads rejected by fencing"
        );
        let _ = writeln!(out, "# TYPE atlasuri_stale_epoch_rejections_total counter");
        let _ = writeln!(
            out,
            "atlasuri_stale_epoch_rejections_total {}",
            self.stale_epoch_rejections_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_rows_leased_total Total data feed rows leased to workers by namespace and source"
        );
        let _ = writeln!(out, "# TYPE atlasuri_data_feed_rows_leased_total counter");
        for (k, v) in self
            .data_feed_rows_leased_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_data_feed_rows_leased_total{{namespace=\"{}\",source=\"{}\"}} {}",
                escape_label_value(&k.namespace),
                escape_label_value(&k.source),
                v
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_cache_requests_total Worker data feed cache lookups by result"
        );
        let _ = writeln!(
            out,
            "# TYPE atlasuri_data_feed_cache_requests_total counter"
        );
        for (result, v) in self
            .data_feed_cache_requests_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_data_feed_cache_requests_total{{result=\"{}\"}} {}",
                escape_label_value(result),
                v
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_lease_duration_seconds Database lease batch claim latency in seconds"
        );
        let _ = writeln!(
            out,
            "# TYPE atlasuri_data_feed_lease_duration_seconds histogram"
        );
        for (backend, hist) in self
            .data_feed_lease_duration_seconds
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let be = escape_label_value(backend);
            for (idx, bound) in LEASE_HISTOGRAM_BUCKETS.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "atlasuri_data_feed_lease_duration_seconds_bucket{{backend=\"{be}\",le=\"{bound}\"}} {}",
                    hist.bucket_counts[idx]
                );
            }
            let _ = writeln!(
                out,
                "atlasuri_data_feed_lease_duration_seconds_bucket{{backend=\"{be}\",le=\"+Inf\"}} {}",
                hist.count
            );
            let _ = writeln!(
                out,
                "atlasuri_data_feed_lease_duration_seconds_sum{{backend=\"{be}\"}} {:.6}",
                hist.sum
            );
            let _ = writeln!(
                out,
                "atlasuri_data_feed_lease_duration_seconds_count{{backend=\"{be}\"}} {}",
                hist.count
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_stream_bytes_total Total bytes streamed for data feeds by direction"
        );
        let _ = writeln!(out, "# TYPE atlasuri_data_feed_stream_bytes_total counter");
        for (direction, v) in self
            .data_feed_stream_bytes_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_data_feed_stream_bytes_total{{direction=\"{}\"}} {}",
                escape_label_value(direction),
                v
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_run_progress_ratio Current progress ratio (0.0-1.0) for active test runs by namespace and env"
        );
        let _ = writeln!(out, "# TYPE atlasuri_run_progress_ratio gauge");
        for (k, ratio) in self
            .run_progress_ratio
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_run_progress_ratio{{namespace=\"{}\",env=\"{}\"}} {:.4}",
                escape_label_value(&k.namespace),
                escape_label_value(&k.env),
                ratio
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_rows_remaining Remaining scheduled rows across active runs by namespace and source"
        );
        let _ = writeln!(out, "# TYPE atlasuri_data_feed_rows_remaining gauge");
        for (k, rem) in self
            .data_feed_rows_remaining
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_data_feed_rows_remaining{{namespace=\"{}\",source=\"{}\"}} {}",
                escape_label_value(&k.namespace),
                escape_label_value(&k.source),
                rem
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_index_bytes Memory footprint of active MappedDataSource byte-offset index by format"
        );
        let _ = writeln!(out, "# TYPE atlasuri_data_feed_index_bytes gauge");
        for (fmt, b) in self
            .data_feed_index_bytes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_data_feed_index_bytes{{format=\"{}\"}} {}",
                escape_label_value(fmt),
                b
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_index_build_seconds Time spent scanning and building Elias-Fano dataset indices in seconds"
        );
        let _ = writeln!(
            out,
            "# TYPE atlasuri_data_feed_index_build_seconds histogram"
        );
        {
            let hist = self
                .data_feed_index_build_seconds
                .read()
                .unwrap_or_else(|e| e.into_inner());
            for (idx, bound) in INDEX_BUILD_BUCKETS.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "atlasuri_data_feed_index_build_seconds_bucket{{le=\"{bound}\"}} {}",
                    hist.bucket_counts[idx]
                );
            }
            let _ = writeln!(
                out,
                "atlasuri_data_feed_index_build_seconds_bucket{{le=\"+Inf\"}} {}",
                hist.count
            );
            let _ = writeln!(
                out,
                "atlasuri_data_feed_index_build_seconds_sum {:.6}",
                hist.sum
            );
            let _ = writeln!(
                out,
                "atlasuri_data_feed_index_build_seconds_count {}",
                hist.count
            );
        }

        let _ = writeln!(
            out,
            "# HELP atlasuri_data_feed_sidecar_total Data feed Elias-Fano sidecar load outcomes"
        );
        let _ = writeln!(out, "# TYPE atlasuri_data_feed_sidecar_total counter");
        for (result, cnt) in self
            .data_feed_sidecar_total
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            let _ = writeln!(
                out,
                "atlasuri_data_feed_sidecar_total{{result=\"{}\"}} {}",
                escape_label_value(result),
                cnt
            );
        }

        write_gauge(
            &mut out,
            "atlasuri_db_pool_max_connections",
            "Configured maximum SQL storage pool connections for this node",
            self.db_pool_max_connections.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_db_pool_connections_total",
            "Current total connections open in the SQL storage pool",
            self.db_pool_connections_total.load(Ordering::Relaxed),
        );
        write_gauge(
            &mut out,
            "atlasuri_db_pool_connections_idle",
            "Current idle connections in the SQL storage pool",
            self.db_pool_connections_idle.load(Ordering::Relaxed),
        );

        out
    }
}

fn write_gauge(out: &mut String, name: &str, help: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    let _ = writeln!(out, "{name} {value}");
}

/// Escapes Prometheus label values according to the `0.0.4` text exposition format.
#[must_use]
pub fn escape_label_value(raw: &str) -> String {
    let mut escaped = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
    escaped
}

/// Actix-web middleware recording normalized HTTP route counts into [`PrometheusMetrics`].
#[hotpath::measure]
pub async fn http_metrics_middleware(
    req: ServiceRequest,
    next: Next<impl MessageBody + 'static>,
) -> actix_web::Result<ServiceResponse<impl MessageBody>> {
    let prom_opt = req
        .app_data::<web::Data<crate::admin::server::AppState>>()
        .map(|s| Arc::clone(&s.prometheus));
    let res = next.call(req).await?;
    if let Some(prom) = prom_opt {
        let route = res
            .request()
            .match_pattern()
            .unwrap_or_else(|| "/unmatched".to_string());
        prom.record_http_request(&route, res.status().as_u16());
    }
    Ok(res)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_label_value() {
        assert_eq!(escape_label_value("a\\b\"c\nd"), "a\\\\b\\\"c\\nd");
    }

    #[test]
    fn test_prometheus_exposition_buckets_labels_and_cardinality() {
        let prom = PrometheusMetrics::new();
        let limiter = RunLimiter::new(10, 500);

        prom.record_run("completed", "orders/\"read\"\nfast", "dev");
        prom.record_step(
            "http",
            "success",
            "orders/\"read\"\nfast",
            "get\"order\nstep",
            "dev",
            0.008,
        );
        prom.record_step(
            "http",
            "failed",
            "orders/\"read\"\nfast",
            "get\"order\nstep",
            "dev",
            0.120,
        );
        prom.record_http_request("/api/v1/tests/runs/{run_id}", 200);
        prom.add_retention_pruned(3);
        prom.set_sled_runs_stored(7);
        prom.set_process_resources(12.5, 1024, 4096);
        prom.record_data_feed_rows_leased("orders", "customers", 5000);
        prom.record_data_feed_cache_request("hit_local", 2);
        prom.record_data_feed_cache_request("miss", 1);
        prom.observe_data_feed_lease_duration("postgres", 0.002);
        prom.record_data_feed_stream_bytes("tx", 65536);
        prom.record_data_feed_stream_bytes("rx", 65536);
        prom.set_data_feed_index_bytes("elias_fano", 4400);
        prom.observe_data_feed_index_build(0.012);
        prom.record_data_feed_sidecar("hit", 3);
        prom.record_data_feed_sidecar("corrupt", 1);

        let body = prom.render(&limiter);
        assert!(body.contains("# TYPE atlasuri_runs_total counter"));
        assert!(body.contains("atlasuri_max_concurrent_runs 10"));
        assert!(body.contains("atlasuri_max_active_vus 500"));
        assert!(body.contains(
            "atlasuri_runs_total{state=\"completed\",namespace=\"orders/\\\"read\\\"\\nfast\",env=\"dev\"} 1"
        ));
        assert!(body.contains(
            "atlasuri_steps_total{protocol=\"http\",status=\"success\",namespace=\"orders/\\\"read\\\"\\nfast\",step=\"get\\\"order\\nstep\",env=\"dev\"} 1"
        ));
        assert!(body.contains(
            "atlasuri_steps_total{protocol=\"http\",status=\"failed\",namespace=\"orders/\\\"read\\\"\\nfast\",step=\"get\\\"order\\nstep\",env=\"dev\"} 1"
        ));
        // 0.008 falls into le=0.01..+Inf (count=1); 0.120 falls into le=0.25..+Inf (total count=2)
        assert!(body.contains("le=\"0.005\"} 0"));
        assert!(body.contains("le=\"0.01\"} 1"));
        assert!(body.contains("le=\"0.25\"} 2"));
        assert!(body.contains("le=\"+Inf\"} 2"));
        assert!(body.contains(
            "atlasuri_step_duration_seconds_count{protocol=\"http\",namespace=\"orders/\\\"read\\\"\\nfast\",step=\"get\\\"order\\nstep\",env=\"dev\"} 2"
        ));
        assert!(body.contains(
            "atlasuri_http_requests_total{route=\"/api/v1/tests/runs/{run_id}\",status=\"200\"} 1"
        ));
        assert!(body.contains("atlasuri_sled_runs_stored 7"));
        assert!(body.contains("atlasuri_retention_pruned_runs_total 3"));
        assert!(body.contains("atlasuri_process_cpu_percent 12.5000"));
        assert!(body.contains(
            "atlasuri_data_feed_rows_leased_total{namespace=\"orders\",source=\"customers\"} 5000"
        ));
        assert!(body.contains("atlasuri_data_feed_cache_requests_total{result=\"hit_local\"} 2"));
        assert!(body.contains("atlasuri_data_feed_cache_requests_total{result=\"miss\"} 1"));
        assert!(
            body.contains(
                "atlasuri_data_feed_lease_duration_seconds_count{backend=\"postgres\"} 1"
            )
        );
        assert!(body.contains("atlasuri_data_feed_stream_bytes_total{direction=\"tx\"} 65536"));
        assert!(body.contains("atlasuri_data_feed_stream_bytes_total{direction=\"rx\"} 65536"));
        assert!(body.contains("atlasuri_data_feed_index_bytes{format=\"elias_fano\"} 4400"));
        assert!(body.contains("atlasuri_data_feed_index_build_seconds_count 1"));
        assert!(body.contains("atlasuri_data_feed_sidecar_total{result=\"hit\"} 3"));
        assert!(body.contains("atlasuri_data_feed_sidecar_total{result=\"corrupt\"} 1"));
        assert!(
            !body.contains("run_id="),
            "run_id must never appear as a metric label"
        );
    }
}
