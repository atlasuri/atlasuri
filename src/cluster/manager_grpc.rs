#![allow(clippy::result_large_err)]

use crate::admin::metrics::PrometheusMetrics;
use crate::cluster::coordinator::ClusterCoordinator;
use crate::cluster::placement::{compute_effective_available_vus, compute_headroom_factor};
use crate::cluster::proto::{
    ClaimShardRequest, ClaimShardResponse, ClusterService, CompleteShardRequest,
    CompleteShardResponse, DataChunk, DataFeedManifest, DataSourceStreamRequest,
    DeregisterWorkerRequest, DeregisterWorkerResponse, HeartbeatAndReportRequest,
    HeartbeatAndReportResponse, LeaseDataBatchRequest, LeaseDataBatchResponse, MetricBucketProto,
    RegisterWorkerRequest, RegisterWorkerResponse, RowSpanProto, ShardArtifact, ShardCommand,
    StepTraceProto, WorkerFeedMetricsDelta, verify_worker_token,
};
use crate::cluster::{
    HEARTBEAT_INTERVAL_SECS, SHARD_LEASE_TIMEOUT_SECS, SOFT_AFFINITY_RECLAIM_SECS,
    WORKER_OVERLOAD_THRESHOLD_PCT,
};
use crate::engine::compiler::scrub_plan_for_storage;
use crate::engine::context::{VuContext, scrub_secret_substrings};
use crate::engine::data_source::{
    DEFAULT_LEASE_BATCH_SIZE, OnExhausted, SamplingMode, derive_source_seed, effective_csv_options,
    effective_exhaustion_policy,
};
use crate::engine::feed_store::{
    FeedStore, FeedStoreError, validate_dataset_name, validate_sha256,
};
use crate::engine::mapped_data_source::MappedSchedule;
use crate::engine::state::{
    CompiledIterations, ExecutionPlan, ResourceUsageStats, RunOperationalStats, RunState,
    StepResult, StepStatus, VuStats,
};
use crate::engine::storage::{
    ArtifactStore, ControlPlaneStore, DataFeedLeaseRecord, MetricBucketRecord, MetricsStore,
    SqlStore, StepTraceRecord, WorkerRecord,
};
use crate::metrics::{
    FailureDetail, FailureGroup, FailureGroupAggregator, MAX_STORED_TRACES_PER_RUN,
    StepTelemetryCollector, evaluate_business_rules, format_run_failed_headline,
    sanitize_single_line_headline,
};
use crate::profiles::{
    CompositeSecretResolver, ProfileRegistry, ProfilesFile, ResolvedVariables, SledProfileStore,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

/// Run-scoped decrypted profile bundle & resolved variables shipped to a Worker claiming a shard.
///
/// Never includes `DATABASE_URL` or `ATLASURI_MASTER_KEY`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunScopedBundle {
    pub profiles: ProfilesFile,
    pub resolved_variables: ResolvedVariables,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ShardMetaArtifact {
    #[serde(default)]
    skip_reasons: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    vu_stats: Vec<VuStats>,
    #[serde(default)]
    resources: ResourceUsageStats,
    #[serde(default)]
    step_traces_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hard_error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    failure_groups: Vec<FailureGroup>,
}

/// Prepares CSV/JSON `data_sources` into `FeedStore`, inserts `data_feed_leases`, persists plan/YAML/meta, and queues the run FIFO.
pub async fn enqueue_distributed_run(
    store: &SqlStore,
    exec_plan: &ExecutionPlan,
    resolved_vars: &ResolvedVariables,
    raw_yaml: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    let feed_store = FeedStore::from_env(store.data_dir())
        .context("Failed to initialize FeedStore for distributed run")?;
    enqueue_distributed_run_with_feed_store(
        store,
        &feed_store,
        exec_plan,
        resolved_vars,
        raw_yaml,
        now,
    )
    .await
}

/// Prepares CSV/JSON `data_sources` using an explicit [`FeedStore`], persists leases & plan, and queues the run FIFO.
pub async fn enqueue_distributed_run_with_feed_store(
    store: &SqlStore,
    feed_store: &FeedStore,
    exec_plan: &ExecutionPlan,
    resolved_vars: &ResolvedVariables,
    raw_yaml: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    let run_id = &exec_plan.run_id;
    let is_duration_run = exec_plan.config.run_duration_ms.is_some();
    let is_until_eof = matches!(
        exec_plan.config.iterations,
        Some(CompiledIterations::UntilEof)
    );
    let mut pending_leases: Vec<DataFeedLeaseRecord> = Vec::new();

    if !exec_plan.data_sources.is_empty() {
        let env_ctx = VuContext::new("artifact-uploader".to_string(), 0);
        for ds in &exec_plan.data_sources {
            let Some(src_kind) = ds.source.as_deref() else {
                continue;
            };
            let kind_lower = src_kind.trim().to_ascii_lowercase();
            if kind_lower != "csv" && kind_lower != "json" {
                continue;
            }
            let name = ds.name.trim();
            let raw_path = ds.path.as_deref().unwrap_or("");
            let after_globals = resolved_vars
                .interpolate_str(raw_path, exec_plan.config.strict_variables)
                .with_context(|| {
                    format!(
                        "Unresolved global variable in data_sources.{}.path ({raw_path})",
                        name
                    )
                })?;
            let path = if exec_plan.config.strict_variables {
                env_ctx.try_interpolate(&after_globals).with_context(|| {
                    format!(
                        "Unresolved variable in data_sources.{}.path ({raw_path})",
                        name
                    )
                })?
            } else {
                env_ctx.interpolate(&after_globals)
            };

            let csv_options = effective_csv_options(ds)?;
            let (sha256, format_hint) = if let Some(dataset_ref) = path.strip_prefix("dataset://") {
                let dataset_key = validate_dataset_name(dataset_ref).map_err(|e| {
                    anyhow::anyhow!("Invalid dataset:// URI on data_source '{}': {}", name, e)
                })?;
                let rec = store.get_data_source(&dataset_key).await?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "Registered dataset '{}' referenced by data_source '{}' was not found",
                        dataset_key,
                        name
                    )
                })?;
                (rec.sha256, rec.format)
            } else {
                let ingested = feed_store
                    .ingest_local_file_with_options(
                        Path::new(&path),
                        &kind_lower,
                        csv_options.clone(),
                    )
                    .await
                    .with_context(|| {
                        format!("Failed to ingest {kind_lower} data_source '{name}' at '{path}'")
                    })?;
                (ingested.sha256, ingested.format.as_str().to_string())
            };

            let sampling = SamplingMode::parse(ds.sampling.as_deref())?;
            let (max_uses, _) = effective_exhaustion_policy(ds, is_duration_run, is_until_eof)?;
            let source_seed = derive_source_seed(exec_plan.rng_seed, ds.seed, name);
            let sample_size = ds.sample_size;
            let mapped = feed_store
                .open_mapped_with_self_heal(&sha256, &format_hint, csv_options, None)
                .await?;
            let sched = MappedSchedule::new(
                Arc::new(mapped),
                sampling,
                sample_size,
                max_uses,
                source_seed,
            )?;
            let total_scheduled = sched.total_scheduled();

            pending_leases.push(DataFeedLeaseRecord {
                run_id: run_id.clone(),
                source_name: name.to_string(),
                file_sha256: sha256,
                rng_seed: source_seed,
                next_cursor: 0,
                total_scheduled,
                updated_at: now,
            });
        }
    }

    let storage_plan = scrub_plan_for_storage(exec_plan, &resolved_vars.secret_values);
    let plan_json = serde_json::to_string(&storage_plan)?;
    store.store_run_async(run_id, &plan_json).await?;
    let scrubbed_yaml =
        crate::engine::context::scrub_secret_substrings(raw_yaml, &resolved_vars.secret_values);
    store.store_run_yaml(run_id, &scrubbed_yaml)?;

    for lease in &pending_leases {
        store.upsert_data_feed_lease(lease).await?;
    }

    let initial_vu_stats = (0..exec_plan.config.virtual_users)
        .map(|vu_id| VuStats {
            vu_id,
            state: "Pending".to_string(),
            started_at: now,
            completed_at: None,
            elapsed_ms: 0,
            steps_passed: 0,
            steps_failed: 0,
            avg_latency_ms: 0.0,
        })
        .collect();
    let initial_meta = RunOperationalStats {
        started_at: now,
        completed_at: None,
        elapsed_ms: 0,
        resources: ResourceUsageStats::default(),
        vu_stats: initial_vu_stats,
        business_rules: Vec::new(),
        replayed_from_run_id: exec_plan.metadata.replayed_from_run_id.clone(),
        resolved_global_variables: resolved_vars.non_secret_snapshot.clone(),
        secret_variable_names: resolved_vars.secret_names.clone(),
        step_traces_truncated: false,
        circuit_breaker: None,
    };
    if let Ok(meta_json) = serde_json::to_string(&initial_meta) {
        let _ = store.set_run_meta(run_id, &meta_json);
    }

    store.enqueue_run_with_state(run_id, now).await?;
    Ok(())
}

#[derive(Clone)]
struct CachedScheduleEntry {
    namespace: String,
    schedule: Arc<MappedSchedule>,
}

/// Manager-side gRPC `ClusterService` implementation backing remote and embedded workers.
#[derive(Clone)]
pub struct ManagerGrpcService {
    pub store: Arc<SqlStore>,
    pub profiles: Arc<SledProfileStore>,
    pub coordinator: ClusterCoordinator,
    pub worker_token: Option<String>,
    pub prometheus: Option<Arc<PrometheusMetrics>>,
    pub max_stored_traces: usize,
    pub feed_store: Arc<FeedStore>,
    pub live_registry: Option<Arc<crate::metrics::LiveRunRegistry>>,
    schedule_cache: Arc<tokio::sync::RwLock<HashMap<(String, String), CachedScheduleEntry>>>,
}

impl ManagerGrpcService {
    #[must_use]
    pub fn new(
        store: Arc<SqlStore>,
        profiles: Arc<SledProfileStore>,
        coordinator: ClusterCoordinator,
        worker_token: Option<String>,
        prometheus: Option<Arc<PrometheusMetrics>>,
    ) -> Self {
        let max_stored_traces = std::env::var("ATLASURI_MAX_STORED_TRACES_PER_RUN")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(MAX_STORED_TRACES_PER_RUN);
        let feed_store = FeedStore::from_env(store.data_dir()).unwrap_or_else(|e| {
            warn!("FeedStore env config invalid ({e}); falling back to local feeds dir");
            FeedStore::new(
                store.data_dir().join("feeds"),
                crate::engine::feed_store::DEFAULT_MAX_FEED_BYTES,
                None,
            )
            .expect("local feeds directory must be writable")
        });
        Self {
            store,
            profiles,
            coordinator,
            worker_token: worker_token
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty()),
            prometheus,
            max_stored_traces,
            feed_store: Arc::new(feed_store),
            live_registry: None,
            schedule_cache: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        }
    }

    /// Overrides the [`FeedStore`] used for dataset hydration and gRPC streaming.
    #[must_use]
    pub fn with_feed_store(mut self, feed_store: Arc<FeedStore>) -> Self {
        self.feed_store = feed_store;
        self
    }

    /// Attaches a [`crate::metrics::LiveRunRegistry`] so distributed finalization pushes terminal SSE events.
    #[must_use]
    pub fn with_live_registry(
        mut self,
        live_registry: Arc<crate::metrics::LiveRunRegistry>,
    ) -> Self {
        self.live_registry = Some(live_registry);
        self
    }

    fn apply_worker_feed_metrics(&self, delta: Option<WorkerFeedMetricsDelta>) {
        let Some(prom) = &self.prometheus else {
            return;
        };
        let Some(d) = delta else {
            return;
        };
        prom.record_data_feed_cache_request("hit_shared", d.cache_hit_shared);
        prom.record_data_feed_cache_request("hit_local", d.cache_hit_local);
        prom.record_data_feed_cache_request("miss", d.cache_miss);
        prom.record_data_feed_stream_bytes("rx", d.stream_rx_bytes);
        prom.record_data_feed_sidecar("hit", d.sidecar_hit);
        prom.record_data_feed_sidecar("miss", d.sidecar_miss);
        prom.record_data_feed_sidecar("corrupt", d.sidecar_corrupt);
        prom.record_data_feed_sidecar("version_mismatch", d.sidecar_version_mismatch);
    }

    async fn get_or_rebuild_schedule(
        &self,
        run_id: &str,
        source_name: &str,
    ) -> Result<CachedScheduleEntry, Status> {
        let key = (run_id.to_string(), source_name.to_string());
        if let Some(entry) = self.schedule_cache.read().await.get(&key).cloned() {
            return Ok(entry);
        }

        let lease = self
            .store
            .get_data_feed_lease(run_id, source_name)
            .await
            .map_err(|e| Status::internal(format!("failed loading data feed lease: {e}")))?
            .ok_or_else(|| {
                Status::not_found(format!(
                    "data feed lease not found for run '{}' source '{}'",
                    run_id, source_name
                ))
            })?;

        let plan_json = self
            .store
            .get_run_async(run_id)
            .await
            .map_err(|e| Status::internal(format!("failed loading run plan: {e}")))?
            .ok_or_else(|| Status::not_found(format!("plan for run '{run_id}' not found")))?;
        let plan: ExecutionPlan = serde_json::from_str(&plan_json)
            .map_err(|e| Status::internal(format!("corrupt plan JSON: {e}")))?;

        let ds_def = plan
            .data_sources
            .iter()
            .find(|d| d.name.trim() == source_name)
            .ok_or_else(|| {
                Status::not_found(format!(
                    "data source '{}' missing from plan '{}'",
                    source_name, run_id
                ))
            })?;

        let is_duration_run = plan.config.run_duration_ms.is_some();
        let is_until_eof = matches!(plan.config.iterations, Some(CompiledIterations::UntilEof));
        let format_hint = ds_def
            .source
            .as_deref()
            .unwrap_or("csv")
            .trim()
            .to_ascii_lowercase();
        let sampling = SamplingMode::parse(ds_def.sampling.as_deref())
            .map_err(|e| Status::internal(format!("invalid sampling config: {e}")))?;
        let (max_uses, _) = effective_exhaustion_policy(ds_def, is_duration_run, is_until_eof)
            .map_err(|e| Status::internal(format!("invalid exhaustion policy: {e}")))?;
        let csv_options = effective_csv_options(ds_def)
            .map_err(|e| Status::internal(format!("invalid CSV options: {e}")))?;
        let sample_size = ds_def.sample_size;
        let rng_seed = lease.rng_seed;

        let mapped = self
            .feed_store
            .open_mapped_with_self_heal(
                &lease.file_sha256,
                &format_hint,
                csv_options,
                self.prometheus.clone(),
            )
            .await
            .map_err(|e| match e {
                FeedStoreError::NotFound(m) => Status::not_found(m),
                FeedStoreError::InvalidInput(m) => Status::invalid_argument(m),
                other => Status::internal(format!("failed hydrating feed blob: {other}")),
            })?;

        let schedule =
            MappedSchedule::new(Arc::new(mapped), sampling, sample_size, max_uses, rng_seed)
                .map_err(|e| Status::internal(format!("failed building feed schedule: {e}")))?;

        let entry = CachedScheduleEntry {
            namespace: plan.namespace,
            schedule: Arc::new(schedule),
        };
        let mut guard = self.schedule_cache.write().await;
        let stored = guard.entry(key).or_insert_with(|| entry.clone());
        Ok(stored.clone())
    }

    fn auth<T>(&self, req: &Request<T>) -> Result<(), Status> {
        verify_worker_token(req.metadata(), self.worker_token.as_deref())
    }

    async fn persist_telemetry_batch(
        &self,
        buckets: &[MetricBucketProto],
        traces: &[StepTraceProto],
    ) -> Result<(), Status> {
        for b in buckets {
            let bucket_start = Utc
                .timestamp_millis_opt(b.bucket_start_ms)
                .single()
                .unwrap_or_else(Utc::now);
            let rec = MetricBucketRecord {
                run_id: b.run_id.clone(),
                shard_id: b.shard_id.clone(),
                worker_id: b.worker_id.clone(),
                bucket_start,
                step_name: b.step_name.clone(),
                protocol: b.protocol.clone(),
                passed_count: b.passed_count,
                failed_count: b.failed_count,
                unrecovered_failures: b.unrecovered_failures,
                min_latency_ms: b.min_latency_ms,
                max_latency_ms: b.max_latency_ms,
                sum_latency_ms: b.sum_latency_ms,
                histogram_bytes: b.histogram_v2_deflate.clone(),
                custom_metrics_json: b.custom_metrics_json.clone(),
                vu_stats_json: "[]".to_string(),
            };
            self.store
                .insert_metric_bucket(&rec)
                .await
                .map_err(|e| Status::internal(format!("failed to persist metric bucket: {e}")))?;
        }

        if !traces.is_empty() {
            // Enforce server-side cap across shards per run_id cleanly.
            let mut counts: std::collections::HashMap<String, usize> =
                std::collections::HashMap::new();
            for t in traces {
                let existing = match counts.get(&t.run_id) {
                    Some(&c) => c,
                    None => {
                        let c = self
                            .store
                            .list_step_traces(&t.run_id)
                            .await
                            .map(|v| v.len())
                            .unwrap_or(0);
                        counts.insert(t.run_id.clone(), c);
                        c
                    }
                };
                if existing >= self.max_stored_traces {
                    continue;
                }
                let executed_at = Utc
                    .timestamp_millis_opt(t.executed_at_ms)
                    .single()
                    .unwrap_or_else(Utc::now);
                let rec = StepTraceRecord {
                    run_id: t.run_id.clone(),
                    trace_key: t.trace_key.clone(),
                    vu_id: t.vu_id,
                    iteration: t.iteration,
                    task_id: t.task_id.clone(),
                    step_name: t.step_name.clone(),
                    retry_attempt: t.retry_attempt,
                    status: t.status.clone(),
                    latency_ms: t.latency_ms,
                    executed_at,
                    result_json: t.result_json.clone(),
                };
                self.store
                    .insert_step_trace(&rec)
                    .await
                    .map_err(|e| Status::internal(format!("failed to persist step trace: {e}")))?;
                if let Some(c) = counts.get_mut(&t.run_id) {
                    *c += 1;
                }
            }
        }
        Ok(())
    }

    async fn try_finalize_run(&self, run_id: &str, now: DateTime<Utc>) -> Result<bool, Status> {
        let shards =
            self.store.list_run_shards(run_id).await.map_err(|e| {
                Status::internal(format!("failed to list shards for {run_id}: {e}"))
            })?;
        if shards.is_empty()
            || !shards
                .iter()
                .all(|s| matches!(s.status.as_str(), "Completed" | "Failed" | "Cancelled"))
        {
            return Ok(false);
        }

        let lease_key = format!("finalize:{run_id}");
        let acquired = self
            .store
            .try_acquire_lease(&lease_key, &self.coordinator.manager_id, 30, now)
            .await
            .map_err(|e| Status::internal(format!("finalize lease check failed: {e}")))?;
        if !acquired {
            return Ok(false);
        }

        // Do not overwrite an already-terminal run state unless it is still Pending/Running/Queued/Submitted.
        let existing_state = self
            .store
            .get_run_state_async(run_id)
            .await
            .map_err(|e| Status::internal(format!("failed to read run state: {e}")))?
            .and_then(|raw| serde_json::from_str::<RunState>(&raw).ok());
        let is_already_cancelled = matches!(existing_state, Some(RunState::Cancelled));
        if matches!(
            existing_state,
            Some(RunState::Completed | RunState::Failed(_))
        ) {
            return Ok(true);
        }

        let Some(plan_json) = self
            .store
            .get_run_async(run_id)
            .await
            .map_err(|e| Status::internal(format!("failed to load run plan: {e}")))?
        else {
            return Err(Status::not_found(format!("run '{run_id}' plan not found")));
        };
        let plan: ExecutionPlan = serde_json::from_str(&plan_json)
            .map_err(|e| Status::internal(format!("corrupt plan JSON: {e}")))?;

        let existing_meta: Option<RunOperationalStats> = self
            .store
            .get_run_meta(run_id)
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok());
        let run_started_at = existing_meta.as_ref().map_or(now, |m| m.started_at);
        let run_elapsed_ms =
            u64::try_from((now - run_started_at).num_milliseconds().max(0)).unwrap_or(0);

        let buckets = self
            .store
            .list_metric_buckets(run_id)
            .await
            .map_err(|e| Status::internal(format!("failed to list metric buckets: {e}")))?;
        let collector = StepTelemetryCollector::new(&plan.config.trace_mode)
            .with_max_stored_traces(self.max_stored_traces);
        for b in &buckets {
            let sb = b
                .to_serialized_bucket()
                .map_err(|e| Status::internal(format!("invalid metric bucket payload: {e}")))?;
            collector
                .merge_serialized_bucket(&sb)
                .map_err(|e| Status::internal(format!("failed merging metric bucket: {e}")))?;
        }

        let artifacts = self
            .store
            .list_run_artifacts(run_id)
            .await
            .map_err(|e| Status::internal(format!("failed to load shard artifacts: {e}")))?;
        let mut merged_vu_stats = Vec::new();
        let mut step_traces_truncated = false;
        let mut shard_hard_errors = Vec::new();
        let mut shard_fatal_errors = Vec::new();
        let mut agg_res = ResourceUsageStats::default();
        let mut peak_cpu_max = 0.0f64;
        let mut peak_rss_max = 0.0f64;
        let mut avg_cpu_weighted = 0.0f64;
        let mut avg_rss_weighted = 0.0f64;
        let mut total_samples = 0usize;

        for art in artifacts {
            if !art.artifact_name.starts_with("shard_meta:") {
                continue;
            }
            if let Ok(meta) = serde_json::from_slice::<ShardMetaArtifact>(&art.bytes) {
                collector.merge_skips(meta.skip_reasons);
                collector.merge_failure_groups(&meta.failure_groups);
                merged_vu_stats.extend(meta.vu_stats);
                step_traces_truncated |= meta.step_traces_truncated;
                if let Some(h) = meta.hard_error_message
                    && !h.trim().is_empty()
                {
                    shard_hard_errors.push(h);
                }
                if meta.resources.samples > 0 {
                    total_samples += meta.resources.samples;
                    avg_cpu_weighted +=
                        meta.resources.avg_cpu_pct * (meta.resources.samples as f64);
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
        }
        if total_samples > 0 {
            agg_res.avg_cpu_pct = avg_cpu_weighted / (total_samples as f64);
            agg_res.avg_rss_mb = avg_rss_weighted / (total_samples as f64);
            agg_res.peak_cpu_pct = peak_cpu_max;
            agg_res.peak_rss_mb = peak_rss_max;
            agg_res.samples = total_samples;
        }
        merged_vu_stats.sort_by_key(|v| v.vu_id);

        for s in &shards {
            if s.status == "Failed" {
                let msg = s
                    .error_message
                    .clone()
                    .filter(|m| !m.trim().is_empty())
                    .unwrap_or_else(|| format!("Shard {} failed", s.shard_id));
                shard_fatal_errors.push(msg);
            }
        }

        let traces = self
            .store
            .list_step_traces(run_id)
            .await
            .map_err(|e| Status::internal(format!("failed to read step traces: {e}")))?;
        if traces.len() >= self.max_stored_traces {
            step_traces_truncated = true;
        }
        let mut trace_failures = Vec::new();
        let mut trace_poll_diagnostics = Vec::new();
        for tr in &traces {
            if let Ok(sr) = serde_json::from_str::<StepResult>(&tr.result_json)
                && let StepStatus::Failed(reason) = sr.status
            {
                if let Some(diag) = &sr.poll_diagnostics
                    && trace_poll_diagnostics.len()
                        < crate::metrics::collector::MAX_POLL_DIAGNOSTICS
                {
                    trace_poll_diagnostics.push(diag.clone());
                }
                trace_failures.push(FailureDetail {
                    step_name: sr.step_name,
                    task_id: sr.task_id,
                    vu_id: sr.vu_id,
                    retry_attempt: sr.retry_attempt,
                    reason,
                    failure_class: sr.failure_class,
                    error_kind: sr.error_kind,
                    poll_diagnostics: sr.poll_diagnostics,
                    context_before: sr.context_before,
                    context_after: sr.context_after,
                });
            }
        }

        let interim_meta = RunOperationalStats {
            started_at: run_started_at,
            completed_at: Some(now),
            elapsed_ms: run_elapsed_ms,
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

        let any_cancelled = is_already_cancelled || shards.iter().any(|s| s.status == "Cancelled");
        let summary_for_rules = collector.to_run_summary(Some(&interim_meta));
        let business_rules = if !any_cancelled
            && let Some(rules) = plan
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

        let scrubbed_rule_msgs: Vec<String> = failed_rule_msgs
            .into_iter()
            .map(|m| {
                let scrubbed = scrub_secret_substrings(&m, &[]);
                collector.record_non_step_failure(&scrubbed, None, Some(now));
                scrubbed
            })
            .collect();

        let sla_gates_duration =
            plan.config.run_duration_ms.is_some() && !business_rules.is_empty();
        let mut combined_errors = if sla_gates_duration {
            shard_hard_errors.clone()
        } else {
            shard_fatal_errors.clone()
        };
        combined_errors.extend(scrubbed_rule_msgs.iter().cloned());

        let final_state = if !combined_errors.is_empty() && !is_already_cancelled {
            let headline_groups = if sla_gates_duration {
                let mut agg = FailureGroupAggregator::default();
                for err in &shard_hard_errors {
                    agg.record(None, err, None, Some(now));
                }
                for msg in &scrubbed_rule_msgs {
                    agg.record(None, msg, None, Some(now));
                }
                agg.to_groups()
            } else {
                let existing = collector.failure_groups();
                if existing.is_empty() {
                    let mut agg = FailureGroupAggregator::default();
                    for err in &combined_errors {
                        agg.record(None, err, None, Some(now));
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
                &scrubbed_rule_msgs,
                &headline_groups,
            );
            let scrubbed = sanitize_single_line_headline(&scrub_secret_substrings(&headline, &[]));
            RunState::Failed(scrubbed)
        } else if any_cancelled {
            RunState::Cancelled
        } else {
            RunState::Completed
        };

        let state_label = match &final_state {
            RunState::Completed => "completed",
            RunState::Cancelled => "cancelled",
            _ => "failed",
        };
        let state_json = serde_json::to_string(&final_state)
            .map_err(|e| Status::internal(format!("state serialization error: {e}")))?;
        self.store
            .set_run_state_async(run_id, &state_json)
            .await
            .map_err(|e| Status::internal(format!("failed to persist final run state: {e}")))?;

        let final_meta = RunOperationalStats {
            business_rules,
            ..interim_meta
        };
        if let Ok(meta_json) = serde_json::to_string(&final_meta) {
            let _ = self.store.set_run_meta(run_id, &meta_json);
        }
        let mut final_summary = collector.to_run_summary(Some(&final_meta));
        if final_summary.failures.is_empty() && !trace_failures.is_empty() {
            final_summary.failures = trace_failures;
        }
        if final_summary.poll_diagnostics.is_empty() && !trace_poll_diagnostics.is_empty() {
            final_summary.poll_diagnostics = trace_poll_diagnostics;
        }
        final_summary.step_traces_truncated |= step_traces_truncated;
        if let Ok(summary_json) = serde_json::to_string(&final_summary) {
            let _ = self.store.set_run_summary(run_id, &summary_json);
        }
        if let Some(reg) = &self.live_registry {
            reg.publish(run_id, &final_summary);
        }
        if let Some(prom) = &self.prometheus {
            prom.record_run(state_label, &plan.namespace, &plan.config.env);
        }

        info!(
            run_id = %run_id,
            manager_id = %self.coordinator.manager_id,
            status = state_label,
            shards = shards.len(),
            "finalized distributed run across worker shards"
        );
        Ok(true)
    }
}

#[async_trait]
impl ClusterService for ManagerGrpcService {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        let worker_id = req.worker_id.trim().to_string();
        if worker_id.is_empty() {
            return Err(Status::invalid_argument("worker_id must not be empty"));
        }
        if req.max_vus == 0 {
            return Err(Status::invalid_argument("max_vus must be >= 1"));
        }

        let safe_cpu = sanitize_pct(req.cpu_pct);
        let safe_mem_used = req.mem_used_mb.max(0.0);
        let safe_mem_total = req.mem_total_mb.max(0.0);
        let mem_pct = if safe_mem_total > 0.0 && safe_mem_used.is_finite() {
            sanitize_pct((safe_mem_used / safe_mem_total) * 100.0)
        } else {
            0.0
        };
        let accepting_work =
            safe_cpu < WORKER_OVERLOAD_THRESHOLD_PCT && mem_pct < WORKER_OVERLOAD_THRESHOLD_PCT;
        let effective_available_vus =
            compute_effective_available_vus(req.max_vus, safe_cpu, mem_pct, accepting_work);
        let now = Utc::now();
        let existing_started = self
            .store
            .list_workers()
            .await
            .ok()
            .and_then(|ws| ws.into_iter().find(|w| w.worker_id == worker_id))
            .map_or(now, |w| w.started_at);

        let record = WorkerRecord {
            worker_id,
            manager_id: self.coordinator.manager_id.clone(),
            hostname: if req.hostname.trim().is_empty() {
                "unknown".to_string()
            } else {
                req.hostname
            },
            kind: if req.kind.trim().is_empty() {
                "remote".to_string()
            } else {
                req.kind
            },
            version: if req.version.trim().is_empty() {
                env!("CARGO_PKG_VERSION").to_string()
            } else {
                req.version
            },
            status: "Online".to_string(),
            max_vus: req.max_vus,
            active_vus: 0,
            available_vus: req.max_vus,
            effective_available_vus,
            active_shards: 0,
            cpu_pct: safe_cpu,
            mem_used_mb: safe_mem_used,
            mem_total_mb: safe_mem_total,
            mem_pct,
            accepting_work,
            tags_json: if req.tags_json.trim().is_empty() {
                "{}".to_string()
            } else {
                req.tags_json
            },
            started_at: existing_started,
            last_heartbeat_at: now,
        };
        self.store
            .upsert_worker(&record)
            .await
            .map_err(|e| Status::internal(format!("failed to register worker: {e}")))?;

        Ok(Response::new(RegisterWorkerResponse {
            manager_id: self.coordinator.manager_id.clone(),
            heartbeat_interval_ms: HEARTBEAT_INTERVAL_SECS * 1000,
            lease_timeout_ms: u64::try_from(SHARD_LEASE_TIMEOUT_SECS * 1000).unwrap_or(30_000),
        }))
    }

    async fn claim_shard(
        &self,
        request: Request<ClaimShardRequest>,
    ) -> Result<Response<ClaimShardResponse>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        let worker_id = req.worker_id.trim();
        if worker_id.is_empty() {
            return Err(Status::invalid_argument("worker_id must not be empty"));
        }

        if !req.accepting_work
            || req.available_vus == 0
            || !req.cpu_pct.is_finite()
            || !req.mem_pct.is_finite()
            || req.cpu_pct >= WORKER_OVERLOAD_THRESHOLD_PCT
            || req.mem_pct >= WORKER_OVERLOAD_THRESHOLD_PCT
            || compute_headroom_factor(req.cpu_pct, req.mem_pct) <= 0.0
        {
            return Ok(Response::new(ClaimShardResponse {
                has_shard: false,
                ..Default::default()
            }));
        }

        let now = Utc::now();
        let lease_expires_at = now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS);
        let soft_affinity_cutoff = now - ChronoDuration::seconds(SOFT_AFFINITY_RECLAIM_SECS);
        let Some(shard) = self
            .store
            .claim_next_shard(
                worker_id,
                &self.coordinator.manager_id,
                req.available_vus,
                lease_expires_at,
                soft_affinity_cutoff,
                now,
            )
            .await
            .map_err(|e| Status::internal(format!("claim_next_shard failed: {e}")))?
        else {
            return Ok(Response::new(ClaimShardResponse {
                has_shard: false,
                ..Default::default()
            }));
        };

        let Some(plan_json) = self
            .store
            .get_run_async(&shard.run_id)
            .await
            .map_err(|e| Status::internal(format!("failed to load run plan: {e}")))?
        else {
            return Err(Status::not_found(format!(
                "plan for run '{}' not found",
                shard.run_id
            )));
        };
        let plan: ExecutionPlan = serde_json::from_str(&plan_json)
            .map_err(|e| Status::internal(format!("corrupt plan JSON: {e}")))?;

        let exported_profiles = self
            .profiles
            .export_env_profiles_file(&plan.config.env)
            .map_err(|e| Status::internal(format!("failed exporting env profiles: {e}")))?;
        let registry = ProfileRegistry::new(Some(Arc::clone(&self.profiles)), None);
        let secret_resolver = CompositeSecretResolver::with_defaults();
        let resolved_variables = registry
            .resolve_variables(&plan.config.env, Some(&plan.namespace), &secret_resolver)
            .await
            .map_err(|e| Status::internal(format!("failed resolving run variables: {e}")))?;
        let bundle = RunScopedBundle {
            profiles: exported_profiles,
            resolved_variables,
        };
        let scoped_bundle_json = serde_json::to_string(&bundle)
            .map_err(|e| Status::internal(format!("failed serializing scoped bundle: {e}")))?;

        let raw_artifacts = self
            .store
            .list_run_artifacts(&shard.run_id)
            .await
            .map_err(|e| Status::internal(format!("failed loading run artifacts: {e}")))?;
        let mut artifacts = Vec::new();
        for art in raw_artifacts {
            if !art.artifact_name.starts_with("ds:") {
                continue;
            }
            let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(&art.bytes)
                .map_err(|e| Status::internal(format!("artifact compression error: {e}")))?;
            let compressed = enc.finish().map_err(|e| {
                Status::internal(format!("artifact compression finalize error: {e}"))
            })?;
            artifacts.push(ShardArtifact {
                artifact_name: art.artifact_name,
                content_type: art.content_type,
                compressed_bytes: compressed,
                uncompressed_size: u64::try_from(art.uncompressed_size).unwrap_or(0),
            });
        }

        let leases = self
            .store
            .list_run_data_feed_leases(&shard.run_id)
            .await
            .map_err(|e| Status::internal(format!("failed loading data feed leases: {e}")))?;
        let lease_by_name: HashMap<String, DataFeedLeaseRecord> = leases
            .into_iter()
            .map(|l| (l.source_name.clone(), l))
            .collect();
        let is_duration_run = plan.config.run_duration_ms.is_some();
        let is_until_eof = matches!(plan.config.iterations, Some(CompiledIterations::UntilEof));
        let mut data_feeds = Vec::new();
        for ds in &plan.data_sources {
            let name = ds.name.trim();
            let Some(lease) = lease_by_name.get(name) else {
                continue;
            };
            let format = ds
                .source
                .as_deref()
                .unwrap_or("csv")
                .trim()
                .to_ascii_lowercase();
            let byte_size = self
                .feed_store
                .blob_path(&lease.file_sha256)
                .ok()
                .and_then(|p| std::fs::metadata(p).ok())
                .map_or(0, |m| m.len());
            let lease_batch_size =
                u32::try_from(ds.lease_batch_size.unwrap_or(DEFAULT_LEASE_BATCH_SIZE))
                    .unwrap_or(u32::MAX);
            let (_, eff_on_exhausted) =
                effective_exhaustion_policy(ds, is_duration_run, is_until_eof)
                    .unwrap_or((None, OnExhausted::StopVu));
            let csv_opts = effective_csv_options(ds).unwrap_or_default();
            let columns_json = csv_opts
                .columns
                .as_ref()
                .and_then(|c| serde_json::to_string(c).ok())
                .unwrap_or_default();
            data_feeds.push(DataFeedManifest {
                source_name: name.to_string(),
                sha256: lease.file_sha256.clone(),
                format,
                byte_size,
                lease_batch_size,
                on_exhausted: eff_on_exhausted.as_str().to_string(),
                headerless: !csv_opts.has_header,
                columns_json,
            });
        }

        let run_start_epoch_ms = self
            .store
            .get_run_meta(&shard.run_id)
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str::<RunOperationalStats>(&s).ok())
            .map_or_else(
                || now.timestamp_millis(),
                |m| m.started_at.timestamp_millis(),
            );

        Ok(Response::new(ClaimShardResponse {
            has_shard: true,
            shard_id: shard.shard_id,
            run_id: shard.run_id,
            shard_index: shard.shard_index,
            total_shards: shard.total_shards,
            vu_start: shard.vu_start,
            vu_end: shard.vu_end,
            total_vus: plan.config.virtual_users,
            run_start_epoch_ms,
            plan_json,
            scoped_bundle_json,
            artifacts,
            max_stored_traces: u32::try_from(self.max_stored_traces).unwrap_or(u32::MAX),
            data_feeds,
        }))
    }

    async fn heartbeat_and_report(
        &self,
        request: Request<HeartbeatAndReportRequest>,
    ) -> Result<Response<HeartbeatAndReportResponse>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        let worker_id = req.worker_id.trim().to_string();
        if worker_id.is_empty() {
            return Err(Status::invalid_argument("worker_id must not be empty"));
        }
        let now = Utc::now();

        let existing = self
            .store
            .list_workers()
            .await
            .ok()
            .and_then(|ws| ws.into_iter().find(|w| w.worker_id == worker_id));
        let is_already_offline = existing
            .as_ref()
            .is_some_and(|w| w.status.eq_ignore_ascii_case("offline"));
        let is_draining = existing
            .as_ref()
            .is_some_and(|w| w.status.eq_ignore_ascii_case("draining"));

        if !is_already_offline {
            let max_vus = existing.as_ref().map_or_else(
                || req.active_vus.saturating_add(req.available_vus).max(1),
                |w| w.max_vus,
            );
            let safe_cpu = sanitize_pct(req.cpu_pct);
            let safe_mem_pct = sanitize_pct(req.mem_pct);
            let eff_vus = compute_effective_available_vus(
                req.available_vus,
                safe_cpu,
                safe_mem_pct,
                req.accepting_work,
            );
            let status = if is_draining && !req.accepting_work {
                "Draining".to_string()
            } else if !req.accepting_work
                || req.available_vus == 0
                || safe_cpu >= WORKER_OVERLOAD_THRESHOLD_PCT
                || safe_mem_pct >= WORKER_OVERLOAD_THRESHOLD_PCT
            {
                "Saturated".to_string()
            } else {
                "Online".to_string()
            };

            let record = WorkerRecord {
                worker_id: worker_id.clone(),
                manager_id: self.coordinator.manager_id.clone(),
                hostname: existing
                    .as_ref()
                    .map_or_else(|| "unknown".to_string(), |w| w.hostname.clone()),
                kind: existing
                    .as_ref()
                    .map_or_else(|| "remote".to_string(), |w| w.kind.clone()),
                version: existing.as_ref().map_or_else(
                    || env!("CARGO_PKG_VERSION").to_string(),
                    |w| w.version.clone(),
                ),
                status,
                max_vus,
                active_vus: req.active_vus,
                available_vus: req.available_vus,
                effective_available_vus: eff_vus,
                active_shards: req.active_shards,
                cpu_pct: safe_cpu,
                mem_used_mb: req.mem_used_mb.max(0.0),
                mem_total_mb: req.mem_total_mb.max(0.0),
                mem_pct: safe_mem_pct,
                accepting_work: req.accepting_work,
                tags_json: existing
                    .as_ref()
                    .map_or_else(|| "{}".to_string(), |w| w.tags_json.clone()),
                started_at: existing.as_ref().map_or(now, |w| w.started_at),
                last_heartbeat_at: now,
            };
            self.store
                .upsert_worker(&record)
                .await
                .map_err(|e| Status::internal(format!("failed to update worker heartbeat: {e}")))?;
        }

        self.apply_worker_feed_metrics(req.feed_metrics);
        self.persist_telemetry_batch(&req.metric_buckets, &req.step_traces)
            .await?;

        for live in &req.shard_live_states {
            let vu_stats: Vec<VuStats> = if live.vu_stats_json.trim().is_empty() {
                Vec::new()
            } else {
                serde_json::from_str(&live.vu_stats_json).unwrap_or_default()
            };
            let resources: ResourceUsageStats = if live.resource_stats_json.trim().is_empty() {
                ResourceUsageStats::default()
            } else {
                serde_json::from_str(&live.resource_stats_json).unwrap_or_default()
            };
            let failure_groups: Vec<FailureGroup> = if live.failure_groups_json.trim().is_empty() {
                Vec::new()
            } else {
                serde_json::from_str(&live.failure_groups_json).unwrap_or_default()
            };
            let artifact = crate::metrics::ShardLiveMetaArtifact {
                skip_reasons: live.skip_reasons.clone(),
                vu_stats,
                resources,
                step_traces_truncated: live.step_traces_truncated,
                failure_groups,
            };
            if let Ok(bytes) = serde_json::to_vec(&artifact)
                && let Err(e) = self
                    .store
                    .put_run_artifact(
                        &live.run_id,
                        &format!("shard_live:{}", live.shard_id),
                        "application/json",
                        &bytes,
                    )
                    .await
            {
                warn!(
                    run_id = %live.run_id,
                    shard_id = %live.shard_id,
                    error = %e,
                    "failed persisting live shard state artifact"
                );
            }
        }

        let lease_expires_at = now + ChronoDuration::seconds(SHARD_LEASE_TIMEOUT_SECS);
        let decisions = self
            .store
            .renew_shard_leases(&worker_id, &req.active_shard_ids, lease_expires_at, now)
            .await
            .map_err(|e| Status::internal(format!("renew_shard_leases failed: {e}")))?;
        let commands = decisions
            .into_iter()
            .map(|(shard_id, should_cancel)| ShardCommand {
                shard_id,
                should_cancel,
            })
            .collect();

        Ok(Response::new(HeartbeatAndReportResponse {
            manager_id: self.coordinator.manager_id.clone(),
            server_time_ms: now.timestamp_millis(),
            commands,
        }))
    }

    async fn complete_shard(
        &self,
        request: Request<CompleteShardRequest>,
    ) -> Result<Response<CompleteShardResponse>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        let now = Utc::now();

        self.apply_worker_feed_metrics(req.feed_metrics);
        self.persist_telemetry_batch(&req.final_metric_buckets, &req.final_step_traces)
            .await?;

        let vu_stats: Vec<VuStats> = if req.vu_stats_json.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&req.vu_stats_json).unwrap_or_default()
        };
        let resources: ResourceUsageStats = if req.resource_stats_json.trim().is_empty() {
            ResourceUsageStats::default()
        } else {
            serde_json::from_str(&req.resource_stats_json).unwrap_or_default()
        };
        let failure_groups: Vec<FailureGroup> = if req.failure_groups_json.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&req.failure_groups_json).unwrap_or_default()
        };
        let shard_meta = ShardMetaArtifact {
            skip_reasons: req.skip_reasons,
            vu_stats,
            resources,
            step_traces_truncated: req.step_traces_truncated,
            hard_error_message: (!req.hard_error_message.trim().is_empty())
                .then_some(req.hard_error_message.clone()),
            failure_groups,
        };
        if let Ok(meta_bytes) = serde_json::to_vec(&shard_meta) {
            self.store
                .put_run_artifact(
                    &req.run_id,
                    &format!("shard_meta:{}", req.shard_id),
                    "application/json",
                    &meta_bytes,
                )
                .await
                .map_err(|e| {
                    Status::internal(format!("failed storing shard meta artifact: {e}"))
                })?;
        }

        let err_opt = (!req.error_message.trim().is_empty()).then_some(req.error_message.as_str());
        let updated = self
            .store
            .complete_shard(
                &req.shard_id,
                &req.worker_id,
                &req.terminal_status,
                err_opt,
                now,
            )
            .await
            .map_err(|e| Status::internal(format!("complete_shard failed: {e}")))?;

        let run_finalized = if updated.is_some() {
            self.try_finalize_run(&req.run_id, now).await?
        } else {
            warn!(
                shard_id = %req.shard_id,
                worker_id = %req.worker_id,
                "complete_shard ignored: shard not owned by worker or already absent"
            );
            false
        };

        Ok(Response::new(CompleteShardResponse {
            acknowledged: updated.is_some(),
            run_finalized,
        }))
    }

    async fn deregister_worker(
        &self,
        request: Request<DeregisterWorkerRequest>,
    ) -> Result<Response<DeregisterWorkerResponse>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        let worker_id = req.worker_id.trim();
        if worker_id.is_empty() {
            return Err(Status::invalid_argument("worker_id must not be empty"));
        }
        let now = Utc::now();
        let released_queued_shards = self
            .store
            .release_worker_queued_shards(worker_id, now)
            .await
            .unwrap_or(0);
        if req.draining {
            if let Ok(workers) = self.store.list_workers().await
                && let Some(mut w) = workers.into_iter().find(|w| w.worker_id == worker_id)
            {
                w.manager_id = self.coordinator.manager_id.clone();
                w.status = "Draining".to_string();
                w.accepting_work = false;
                w.effective_available_vus = 0;
                w.last_heartbeat_at = now;
                let _ = self.store.upsert_worker(&w).await;
            }
        } else {
            let _ = self.store.mark_worker_offline(worker_id, now).await;
        }
        info!(
            worker_id,
            draining = req.draining,
            released_queued_shards,
            "worker deregistered via gRPC"
        );
        Ok(Response::new(DeregisterWorkerResponse {
            acknowledged: true,
        }))
    }

    type StreamDataSourceStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<DataChunk, Status>> + Send + 'static>>;

    async fn stream_data_source(
        &self,
        request: Request<DataSourceStreamRequest>,
    ) -> Result<Response<Self::StreamDataSourceStream>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        validate_sha256(&req.sha256).map_err(|e| Status::invalid_argument(e.to_string()))?;

        let local_path = if req.sidecar {
            match self.feed_store.ensure_local_sidecar(&req.sha256).await {
                Ok(Some(p)) => p,
                Ok(None) => {
                    return Err(Status::not_found(format!("{}.ef.v1", req.sha256)));
                }
                Err(FeedStoreError::NotFound(m)) => return Err(Status::not_found(m)),
                Err(FeedStoreError::InvalidInput(m)) => return Err(Status::invalid_argument(m)),
                Err(other) => {
                    return Err(Status::internal(format!(
                        "failed hydrating data source sidecar: {other}"
                    )));
                }
            }
        } else {
            self.feed_store
                .ensure_local(&req.sha256)
                .await
                .map_err(|e| match e {
                    FeedStoreError::NotFound(m) => Status::not_found(m),
                    FeedStoreError::InvalidInput(m) => Status::invalid_argument(m),
                    other => Status::internal(format!("failed hydrating data source: {other}")),
                })?
        };

        let mut file = tokio::fs::File::open(&local_path)
            .await
            .map_err(|e| Status::internal(format!("failed opening data source blob: {e}")))?;
        let file_len = file
            .metadata()
            .await
            .map_err(|e| Status::internal(format!("failed stating data source blob: {e}")))?
            .len();
        if req.offset_bytes > file_len {
            return Err(Status::out_of_range(format!(
                "offset_bytes {} exceeds file length {}",
                req.offset_bytes, file_len
            )));
        }
        if req.offset_bytes > 0 {
            file.seek(std::io::SeekFrom::Start(req.offset_bytes))
                .await
                .map_err(|e| Status::internal(format!("failed seeking data source blob: {e}")))?;
        }

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<DataChunk, Status>>(8);
        let prom = self.prometheus.clone();
        let mut offset = req.offset_bytes;
        tokio::spawn(async move {
            const CHUNK_SIZE: usize = 64 * 1024;
            let mut buf = vec![0u8; CHUNK_SIZE];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let next_offset = offset.saturating_add(u64::try_from(n).unwrap_or(0));
                        let eof = next_offset >= file_len;
                        if let Some(p) = &prom {
                            p.record_data_feed_stream_bytes("tx", u64::try_from(n).unwrap_or(0));
                        }
                        if tx
                            .send(Ok(DataChunk {
                                data: buf[..n].to_vec(),
                                offset_bytes: offset,
                                eof,
                            }))
                            .await
                            .is_err()
                        {
                            break;
                        }
                        offset = next_offset;
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!("feed read error: {e}"))))
                            .await;
                        break;
                    }
                }
            }
        });

        let stream: Self::StreamDataSourceStream = Box::pin(ReceiverStream::new(rx));
        Ok(Response::new(stream))
    }

    async fn lease_data_batch(
        &self,
        request: Request<LeaseDataBatchRequest>,
    ) -> Result<Response<LeaseDataBatchResponse>, Status> {
        self.auth(&request)?;
        let req = request.into_inner();
        let run_id = req.run_id.trim();
        let source_name = req.source_name.trim();
        if run_id.is_empty() || source_name.is_empty() {
            return Err(Status::invalid_argument(
                "run_id and source_name must not be empty",
            ));
        }

        let entry = self.get_or_rebuild_schedule(run_id, source_name).await?;
        let batch_size = req.batch_size.max(1);
        let claim = self
            .store
            .claim_data_feed_batch(run_id, source_name, batch_size, self.prometheus.as_deref())
            .await
            .map_err(|e| Status::internal(format!("claim_data_feed_batch failed: {e}")))?;

        let row_spans = entry
            .schedule
            .slice_spans(claim.start_cursor, claim.end_cursor);
        if let Some(prom) = &self.prometheus {
            prom.record_data_feed_rows_leased(
                &entry.namespace,
                source_name,
                u64::try_from(row_spans.len()).unwrap_or(0),
            );
        }

        let spans = row_spans
            .into_iter()
            .map(|s| RowSpanProto {
                start_byte: s.start,
                byte_len: s.len,
            })
            .collect();
        let remaining = if claim.total_scheduled == u64::MAX {
            u64::MAX
        } else {
            claim.total_scheduled.saturating_sub(claim.end_cursor)
        };

        Ok(Response::new(LeaseDataBatchResponse {
            spans,
            exhausted: claim.exhausted,
            remaining,
        }))
    }
}

/// Starts the Tonic HTTP/2 gRPC server for `ClusterService` on `listener` until `cancel` triggers.
pub async fn serve_manager_grpc(
    listener: TcpListener,
    service: ManagerGrpcService,
    cancel: CancellationToken,
) -> Result<()> {
    let incoming = TcpListenerStream::new(listener);
    tonic::transport::Server::builder()
        .add_service(crate::cluster::proto::ClusterServiceServer::new(service))
        .serve_with_incoming_shutdown(incoming, cancel.cancelled())
        .await
        .context("Cluster gRPC server failed")
}

fn sanitize_pct(v: f64) -> f64 {
    if v.is_finite() {
        v.clamp(0.0, 100.0)
    } else {
        0.0
    }
}

/// Checks whether a `RunScopedBundle` JSON string contains any forbidden control-plane secrets.
#[must_use]
pub fn bundle_contains_forbidden_keys(bundle_json: &str) -> bool {
    let forbidden: HashSet<&str> = ["DATABASE_URL", "ATLASURI_MASTER_KEY"]
        .into_iter()
        .collect();
    forbidden.iter().any(|k| bundle_json.contains(k))
}
