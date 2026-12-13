use crate::cluster::manager_grpc::RunScopedBundle;
use crate::cluster::proto::{
    ClaimShardRequest, ClusterServiceClient, CompleteShardRequest, DeregisterWorkerRequest,
    HeartbeatAndReportRequest, MetricBucketProto, RegisterWorkerRequest, StepTraceProto,
};
use crate::cluster::{HEARTBEAT_INTERVAL_SECS, WORKER_OVERLOAD_THRESHOLD_PCT, local_hostname};
use crate::engine::manager::{ShardExecutionSpec, execute_shard_stateless};
use crate::engine::state::{ExecutionPlan, StepResult, StepStatus};
use crate::engine::worker::{BoundedTraceBuffer, DEFAULT_WORKER_TRACE_BUFFER_BYTES};
use crate::metrics::StepTelemetryCollector;
use crate::profiles::{FileProfileLoader, ProfileRegistry};
use anyhow::{Context, Result};
use chrono::Utc;
use flate2::read::GzDecoder;
use std::collections::HashMap;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Optional hook supplying `(cpu_pct, mem_used_mb, mem_total_mb)` for deterministic resource tests.
pub type ResourceSampleHook = Arc<dyn Fn() -> (f64, f64, f64) + Send + Sync>;

/// Configuration for [`WorkerAgent`] connecting to a `Manager` over gRPC.
#[derive(Clone)]
pub struct WorkerAgentConfig {
    pub worker_id: String,
    pub manager_url: String,
    pub kind: String,
    pub max_vus: u32,
    pub worker_token: Option<String>,
    pub heartbeat_interval: Duration,
    pub poll_interval: Duration,
    pub dead_man_timeout: Duration,
    pub trace_buffer_max_bytes: usize,
    pub resource_override: Option<ResourceSampleHook>,
}

impl std::fmt::Debug for WorkerAgentConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerAgentConfig")
            .field("worker_id", &self.worker_id)
            .field("manager_url", &self.manager_url)
            .field("kind", &self.kind)
            .field("max_vus", &self.max_vus)
            .field(
                "worker_token",
                &self.worker_token.as_ref().map(|_| "<redacted>"),
            )
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("poll_interval", &self.poll_interval)
            .field("dead_man_timeout", &self.dead_man_timeout)
            .field("trace_buffer_max_bytes", &self.trace_buffer_max_bytes)
            .field("resource_override", &self.resource_override.is_some())
            .finish()
    }
}

impl WorkerAgentConfig {
    #[must_use]
    pub fn remote_default(manager_url: String, max_vus: u32) -> Self {
        let raw = Uuid::new_v4().simple().to_string();
        Self {
            worker_id: format!("{}-worker-{}", local_hostname(), &raw[..8]),
            manager_url,
            kind: "remote".to_string(),
            max_vus: max_vus.max(1),
            worker_token: None,
            heartbeat_interval: Duration::from_secs(HEARTBEAT_INTERVAL_SECS),
            poll_interval: Duration::from_millis(250),
            dead_man_timeout: Duration::from_secs(30),
            trace_buffer_max_bytes: DEFAULT_WORKER_TRACE_BUFFER_BYTES,
            resource_override: None,
        }
    }
}

struct ActiveShardEntry {
    run_id: String,
    shard_id: String,
    collector: Arc<StepTelemetryCollector>,
    trace_sink: Arc<BoundedTraceBuffer>,
    cancel_token: CancellationToken,
}

/// Stateless remote or embedded VU worker agent driven purely by Manager gRPC RPCs.
pub struct WorkerAgent {
    config: WorkerAgentConfig,
}

impl WorkerAgent {
    #[must_use]
    pub fn new(config: WorkerAgentConfig) -> Self {
        Self { config }
    }

    fn sample_resources(&self, sys: &mut sysinfo::System) -> (f64, f64, f64, f64) {
        if let Some(hook) = &self.config.resource_override {
            let (cpu, mem_used, mem_total) = hook();
            let cpu_pct = sanitize_pct(cpu);
            let mem_used_mb = mem_used.max(0.0);
            let mem_total_mb = mem_total.max(0.0);
            let mem_pct = if mem_total_mb > 0.0 {
                sanitize_pct((mem_used_mb / mem_total_mb) * 100.0)
            } else {
                0.0
            };
            return (cpu_pct, mem_used_mb, mem_total_mb, mem_pct);
        }
        sys.refresh_cpu_usage();
        sys.refresh_memory();
        let cpu_pct = sanitize_pct(f64::from(sys.global_cpu_info().cpu_usage()));
        if let Some((used_mb, total_mb, mem_pct)) = read_linux_cgroup_memory() {
            return (cpu_pct, used_mb, total_mb, mem_pct);
        }
        let used_mb = sys.used_memory() as f64 / (1024.0 * 1024.0);
        let total_mb = sys.total_memory() as f64 / (1024.0 * 1024.0);
        let mem_pct = if total_mb > 0.0 {
            sanitize_pct((used_mb / total_mb) * 100.0)
        } else {
            0.0
        };
        (cpu_pct, used_mb, total_mb, mem_pct)
    }

    /// Runs worker registration, 5s telemetry heartbeats, dead-man switch, shard claiming, and drain.
    pub async fn run(&self, cancel: CancellationToken) -> Result<()> {
        let client = connect_and_register(&self.config, &cancel).await?;
        let Some(client) = client else {
            // Cancelled before initial registration succeeded.
            return Ok(());
        };

        let active_shards: Arc<Mutex<HashMap<String, ActiveShardEntry>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let active_vus = Arc::new(AtomicU32::new(0));
        let draining = Arc::new(AtomicBool::new(false));
        let last_manager_contact = Arc::new(Mutex::new(Instant::now()));

        let hostname = local_hostname();
        let version = env!("CARGO_PKG_VERSION").to_string();
        let _ = (&hostname, &version);

        // Heartbeat & Dead-Man's Switch task
        let hb_client = client.clone();
        let hb_cfg = self.config.clone();
        let hb_shards = Arc::clone(&active_shards);
        let hb_active_vus = Arc::clone(&active_vus);
        let hb_draining = Arc::clone(&draining);
        let hb_last_contact = Arc::clone(&last_manager_contact);
        let hb_cancel = cancel.clone();
        let hb_agent = WorkerAgent::new(self.config.clone());
        let hb_handle = tokio::spawn(async move {
            let mut sys = sysinfo::System::new();
            let mut ticker = tokio::time::interval(hb_cfg.heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    _ = hb_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let (cpu_pct, mem_used_mb, mem_total_mb, mem_pct) = hb_agent.sample_resources(&mut sys);
                        let cur_active_vus = hb_active_vus.load(Ordering::SeqCst);
                        let avail_vus = hb_cfg.max_vus.saturating_sub(cur_active_vus);
                        let is_draining = hb_draining.load(Ordering::SeqCst);
                        let accepting_work = !is_draining
                            && cpu_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                            && mem_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                            && avail_vus > 0;

                        let snapshot: Vec<(String, String, Arc<StepTelemetryCollector>, Arc<BoundedTraceBuffer>)> = {
                            let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                            guard
                                .values()
                                .map(|e| {
                                    (
                                        e.run_id.clone(),
                                        e.shard_id.clone(),
                                        Arc::clone(&e.collector),
                                        Arc::clone(&e.trace_sink),
                                    )
                                })
                                .collect()
                        };

                        let active_shard_count = u32::try_from(snapshot.len()).unwrap_or(u32::MAX);
                        let active_shard_ids: Vec<String> =
                            snapshot.iter().map(|(_, sid, _, _)| sid.clone()).collect();
                        let now_ms = Utc::now().timestamp_millis();

                        let mut metric_buckets = Vec::new();
                        let mut step_traces = Vec::new();
                        for (run_id, shard_id, collector, trace_sink) in snapshot {
                            if let Ok(drained) = collector.drain_metric_buckets(&shard_id, &hb_cfg.worker_id) {
                                for sb in drained {
                                    metric_buckets.push(to_metric_bucket_proto(&run_id, now_ms, sb));
                                }
                            }
                            for (trace_key, sr) in trace_sink.drain_batch(500) {
                                step_traces.push(to_step_trace_proto(&run_id, trace_key, sr));
                            }
                        }

                        let req = HeartbeatAndReportRequest {
                            worker_id: hb_cfg.worker_id.clone(),
                            active_vus: cur_active_vus,
                            available_vus: avail_vus,
                            active_shards: active_shard_count,
                            cpu_pct,
                            mem_used_mb,
                            mem_total_mb,
                            mem_pct,
                            accepting_work,
                            active_shard_ids,
                            metric_buckets,
                            step_traces,
                        };

                        let hb_rpc_timeout = hb_cfg
                            .heartbeat_interval
                            .clamp(Duration::from_secs(3), Duration::from_secs(5));
                        let hb_outcome =
                            tokio::time::timeout(hb_rpc_timeout, hb_client.heartbeat_and_report(req))
                                .await;
                        match hb_outcome {
                            Ok(Ok(resp)) => {
                                *hb_last_contact.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
                                let inner = resp.into_inner();
                                for cmd in inner.commands {
                                    if cmd.should_cancel {
                                        let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                                        if let Some(entry) = guard.get(&cmd.shard_id) {
                                            info!(worker_id = %hb_cfg.worker_id, shard_id = %cmd.shard_id, "cancelling active shard per manager directive");
                                            entry.cancel_token.cancel();
                                        }
                                    }
                                }
                            }
                            failure => {
                                match failure {
                                    Ok(Err(e)) => {
                                        warn!(worker_id = %hb_cfg.worker_id, error = %e, "worker heartbeat RPC failed");
                                    }
                                    Err(_) => {
                                        warn!(
                                            worker_id = %hb_cfg.worker_id,
                                            timeout_secs = hb_rpc_timeout.as_secs(),
                                            "worker heartbeat RPC timed out"
                                        );
                                    }
                                    Ok(Ok(_)) => unreachable!(),
                                }
                                let elapsed = hb_last_contact
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .elapsed();
                                if elapsed >= hb_cfg.dead_man_timeout {
                                    error!(
                                        worker_id = %hb_cfg.worker_id,
                                        elapsed_secs = elapsed.as_secs_f64(),
                                        "manager dead-man's switch triggered; halting all active shard VUs"
                                    );
                                    let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                                    for entry in guard.values() {
                                        entry.cancel_token.cancel();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        // Main Shard Claim Loop
        let mut sys = sysinfo::System::new();
        let mut poll_ticker = tokio::time::interval(self.config.poll_interval);
        poll_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = poll_ticker.tick() => {
                    if draining.load(Ordering::SeqCst) {
                        continue;
                    }
                    let cur_active = active_vus.load(Ordering::SeqCst);
                    let avail = self.config.max_vus.saturating_sub(cur_active);
                    if avail == 0 {
                        continue;
                    }
                    let (cpu_pct, _, _, mem_pct) = self.sample_resources(&mut sys);
                    let accepting = cpu_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                        && mem_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                        && avail > 0;
                    if !accepting {
                        continue;
                    }

                    match tokio::time::timeout(
                        Duration::from_secs(5),
                        client.claim_shard(ClaimShardRequest {
                            worker_id: self.config.worker_id.clone(),
                            available_vus: avail,
                            cpu_pct,
                            mem_pct,
                            accepting_work: true,
                        }),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            *last_manager_contact.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
                            let claim = resp.into_inner();
                            if !claim.has_shard {
                                continue;
                            }
                            let vu_count = claim.vu_end.saturating_sub(claim.vu_start);
                            let plan: ExecutionPlan = match serde_json::from_str(&claim.plan_json) {
                                Ok(p) => p,
                                Err(e) => {
                                    error!(shard_id = %claim.shard_id, "invalid plan_json in ClaimShard: {e}");
                                    let _ = complete_shard_failure(
                                        &client,
                                        &self.config.worker_id,
                                        &claim.shard_id,
                                        &claim.run_id,
                                        format!("Corrupt plan_json: {e}"),
                                    ).await;
                                    continue;
                                }
                            };
                            let bundle: RunScopedBundle = match serde_json::from_str(&claim.scoped_bundle_json) {
                                Ok(b) => b,
                                Err(e) => {
                                    error!(shard_id = %claim.shard_id, "invalid scoped_bundle_json in ClaimShard: {e}");
                                    let _ = complete_shard_failure(
                                        &client,
                                        &self.config.worker_id,
                                        &claim.shard_id,
                                        &claim.run_id,
                                        format!("Corrupt scoped_bundle_json: {e}"),
                                    ).await;
                                    continue;
                                }
                            };
                            let overlay = match FileProfileLoader::from_profiles_file(bundle.profiles) {
                                Ok(o) => Arc::new(o),
                                Err(e) => {
                                    let _ = complete_shard_failure(
                                        &client,
                                        &self.config.worker_id,
                                        &claim.shard_id,
                                        &claim.run_id,
                                        format!("Invalid scoped profiles overlay: {e}"),
                                    ).await;
                                    continue;
                                }
                            };
                            let mut artifacts = HashMap::with_capacity(claim.artifacts.len());
                            for art in claim.artifacts {
                                if let Ok(decompressed) = gunzip_bytes(&art.compressed_bytes) {
                                    artifacts.insert(art.artifact_name, decompressed);
                                }
                            }

                            let collector = Arc::new(
                                StepTelemetryCollector::new(&plan.config.trace_mode)
                                    .with_max_stored_traces(claim.max_stored_traces as usize),
                            );
                            let trace_sink = Arc::new(BoundedTraceBuffer::new(self.config.trace_buffer_max_bytes));
                            let shard_cancel = CancellationToken::new();

                            active_vus.fetch_add(vu_count, Ordering::SeqCst);
                            {
                                let mut guard = active_shards.lock().unwrap_or_else(|e| e.into_inner());
                                guard.insert(
                                    claim.shard_id.clone(),
                                    ActiveShardEntry {
                                        run_id: claim.run_id.clone(),
                                        shard_id: claim.shard_id.clone(),
                                        collector: Arc::clone(&collector),
                                        trace_sink: Arc::clone(&trace_sink),
                                        cancel_token: shard_cancel.clone(),
                                    },
                                );
                            }

                            let shard_client = client.clone();
                            let worker_id_clone = self.config.worker_id.clone();
                            let active_shards_clone = Arc::clone(&active_shards);
                            let active_vus_clone = Arc::clone(&active_vus);
                            let shard_id = claim.shard_id;
                            let run_id = claim.run_id;

                            tokio::spawn(async move {
                                let spec = ShardExecutionSpec {
                                    plan: Arc::new(plan),
                                    vu_start: claim.vu_start,
                                    vu_end: claim.vu_end,
                                    total_vus: claim.total_vus,
                                    run_start_epoch_ms: claim.run_start_epoch_ms,
                                    profiles: Arc::new(ProfileRegistry::new(None, Some(overlay))),
                                    resolved_variables: Arc::new(bundle.resolved_variables),
                                    artifacts,
                                    collector: Arc::clone(&collector),
                                    trace_sink: Arc::clone(&trace_sink),
                                    cancellation: shard_cancel,
                                };
                                let exec_res = execute_shard_stateless(spec).await;

                                let now_ms = Utc::now().timestamp_millis();
                                let final_metric_buckets = collector
                                    .drain_metric_buckets(&shard_id, &worker_id_clone)
                                    .unwrap_or_default()
                                    .into_iter()
                                    .map(|sb| to_metric_bucket_proto(&run_id, now_ms, sb))
                                    .collect();
                                let final_step_traces = trace_sink
                                    .drain_batch(10_000)
                                    .into_iter()
                                    .map(|(k, sr)| to_step_trace_proto(&run_id, k, sr))
                                    .collect();

                                let complete_req = match exec_res {
                                    Ok(out) => CompleteShardRequest { skip_reasons:collector.skip_reasons(),
                                        worker_id: worker_id_clone.clone(),
                                        shard_id: shard_id.clone(),
                                        run_id: run_id.clone(),
                                        terminal_status: out.terminal_status,
                                        error_message: out.error_message.unwrap_or_default(),
                                        hard_error_message: out.hard_error_message.unwrap_or_default(),
                                        vu_stats_json: serde_json::to_string(&out.vu_stats).unwrap_or_else(|_| "[]".to_string()),
                                        resource_stats_json: serde_json::to_string(&out.resources).unwrap_or_else(|_| "{}".to_string()),
                                        step_traces_truncated: out.step_traces_truncated,
                                        final_metric_buckets,
                                        final_step_traces,
                                    },
                                    Err(e) => CompleteShardRequest { skip_reasons:collector.skip_reasons(),
                                        worker_id: worker_id_clone.clone(),
                                        shard_id: shard_id.clone(),
                                        run_id: run_id.clone(),
                                        terminal_status: "Failed".to_string(),
                                        error_message: format!("Shard execution error: {e:#}"),
                                        hard_error_message: format!("Shard execution error: {e:#}"),
                                        vu_stats_json: "[]".to_string(),
                                        resource_stats_json: "{}".to_string(),
                                        step_traces_truncated: collector.is_truncated(),
                                        final_metric_buckets,
                                        final_step_traces,
                                    },
                                };

                                for attempt in 0..3 {
                                    if shard_client.complete_shard(complete_req.clone()).await.is_ok() {
                                        break;
                                    }
                                    if attempt < 2 {
                                        sleep(Duration::from_millis(150)).await;
                                    }
                                }

                                active_shards_clone
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&shard_id);
                                active_vus_clone.fetch_sub(vu_count, Ordering::SeqCst);
                            });
                        }
                        Ok(Err(e)) => {
                            warn!(worker_id = %self.config.worker_id, error = %e, "claim_shard RPC failed");
                        }
                        Err(_) => {
                            warn!(worker_id = %self.config.worker_id, "claim_shard RPC timed out");
                        }
                    }
                }
            }
        }

        // Graceful SIGTERM / shutdown drain
        draining.store(true, Ordering::SeqCst);
        let _ = client
            .deregister_worker(DeregisterWorkerRequest {
                worker_id: self.config.worker_id.clone(),
                draining: true,
            })
            .await;

        {
            let guard = active_shards.lock().unwrap_or_else(|e| e.into_inner());
            for entry in guard.values() {
                entry.cancel_token.cancel();
            }
        }
        let drain_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < drain_deadline {
            if active_shards
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }

        hb_handle.abort();
        let _ = client
            .deregister_worker(DeregisterWorkerRequest {
                worker_id: self.config.worker_id.clone(),
                draining: false,
            })
            .await;

        Ok(())
    }
}

async fn connect_and_register(
    config: &WorkerAgentConfig,
    cancel: &CancellationToken,
) -> Result<Option<ClusterServiceClient>> {
    let mut sys = sysinfo::System::new();
    let agent = WorkerAgent::new(config.clone());
    loop {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let endpoint = tonic::transport::Endpoint::from_shared(config.manager_url.clone())
            .with_context(|| format!("invalid manager URL '{}'", config.manager_url))?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(15))
            .tcp_keepalive(Some(Duration::from_secs(5)))
            .http2_keep_alive_interval(Duration::from_secs(5))
            .keep_alive_timeout(Duration::from_secs(3))
            .keep_alive_while_idle(true);
        match endpoint.connect().await {
            Ok(channel) => {
                let client = ClusterServiceClient::new(channel)
                    .with_worker_token(config.worker_token.clone());
                let (cpu_pct, mem_used_mb, mem_total_mb, _) = agent.sample_resources(&mut sys);
                let req = RegisterWorkerRequest {
                    worker_id: config.worker_id.clone(),
                    hostname: local_hostname(),
                    kind: config.kind.clone(),
                    version: env!("CARGO_PKG_VERSION").to_string(),
                    max_vus: config.max_vus,
                    cpu_pct,
                    mem_used_mb,
                    mem_total_mb,
                    tags_json: "{}".to_string(),
                };
                match client.register_worker(req).await {
                    Ok(_) => return Ok(Some(client)),
                    Err(e) => {
                        if e.code() == tonic::Code::Unauthenticated
                            || e.code() == tonic::Code::InvalidArgument
                        {
                            return Err(anyhow::anyhow!("worker registration rejected: {e}"));
                        }
                        warn!(worker_id = %config.worker_id, error = %e, "register_worker failed; retrying");
                    }
                }
            }
            Err(e) => {
                warn!(worker_id = %config.worker_id, manager_url = %config.manager_url, error = %e, "failed to connect to manager gRPC; retrying");
            }
        }
        tokio::select! {
            _ = cancel.cancelled() => return Ok(None),
            _ = sleep(Duration::from_millis(250)) => {}
        }
    }
}

async fn complete_shard_failure(
    client: &ClusterServiceClient,
    worker_id: &str,
    shard_id: &str,
    run_id: &str,
    reason: String,
) -> Result<()> {
    let _ = client
        .complete_shard(CompleteShardRequest {
            skip_reasons: Default::default(),
            worker_id: worker_id.to_string(),
            shard_id: shard_id.to_string(),
            run_id: run_id.to_string(),
            terminal_status: "Failed".to_string(),
            error_message: reason.clone(),
            hard_error_message: reason,
            vu_stats_json: "[]".to_string(),
            resource_stats_json: "{}".to_string(),
            step_traces_truncated: false,
            final_metric_buckets: Vec::new(),
            final_step_traces: Vec::new(),
        })
        .await;
    Ok(())
}

fn to_metric_bucket_proto(
    run_id: &str,
    bucket_start_ms: i64,
    b: crate::metrics::SerializedMetricBucket,
) -> MetricBucketProto {
    MetricBucketProto {
        run_id: run_id.to_string(),
        shard_id: b.shard_id,
        worker_id: b.worker_id,
        bucket_start_ms,
        step_name: b.step_name,
        protocol: b.protocol,
        passed_count: b.passed_count,
        failed_count: b.failed_count,
        unrecovered_failures: b.unrecovered_failures,
        min_latency_ms: b.min_latency_ms,
        max_latency_ms: b.max_latency_ms,
        sum_latency_ms: b.sum_latency_ms,
        histogram_v2_deflate: b.histogram_v2_deflate,
        custom_metrics_json: serde_json::to_string(&b.custom_metrics)
            .unwrap_or_else(|_| "[]".to_string()),
    }
}

fn to_step_trace_proto(run_id: &str, trace_key: String, sr: StepResult) -> StepTraceProto {
    let status = match &sr.status {
        StepStatus::Skipped(reason) => format!("Skipped:{reason}"),
        StepStatus::Success => "Success".to_string(),
        StepStatus::Failed(msg) => format!("Failed:{msg}"),
    };
    let result_json = serde_json::to_string(&sr).unwrap_or_else(|_| "{}".to_string());
    StepTraceProto {
        run_id: run_id.to_string(),
        trace_key,
        vu_id: sr.vu_id,
        iteration: sr.iteration,
        task_id: sr.task_id,
        step_name: sr.step_name,
        retry_attempt: sr.retry_attempt,
        status,
        latency_ms: sr.latency_ms,
        executed_at_ms: sr.executed_at.timestamp_millis(),
        result_json,
    }
}

fn gunzip_bytes(data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(data);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

fn read_linux_cgroup_memory() -> Option<(f64, f64, f64)> {
    let cur_raw = std::fs::read_to_string("/sys/fs/cgroup/memory.current").ok()?;
    let max_raw = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
    let cur_bytes: u64 = cur_raw.trim().parse().ok()?;
    let max_bytes: u64 = max_raw.trim().parse().ok()?;
    if max_bytes == 0 {
        return None;
    }
    let used_mb = cur_bytes as f64 / (1024.0 * 1024.0);
    let total_mb = max_bytes as f64 / (1024.0 * 1024.0);
    let pct = sanitize_pct((cur_bytes as f64 / max_bytes as f64) * 100.0);
    Some((used_mb, total_mb, pct))
}

fn sanitize_pct(v: f64) -> f64 {
    if v.is_finite() {
        v.clamp(0.0, 100.0)
    } else {
        0.0
    }
}
