use crate::cluster::autoscaler::{
    AutoscalerConfig, ClusterDemandReport, ScaleWebhookClient, compute_cluster_demand,
};
use crate::cluster::placement::{
    PlacementDecision, compute_effective_available_vus, plan_run_shards_for_pool,
    worker_matches_pool,
};
use crate::cluster::{
    HEARTBEAT_INTERVAL_SECS, LEADER_LEASE_TTL_SECS, LEASE_AUTOSCALER, LEASE_DISPATCHER,
    LEASE_REAPER, NODE_OFFLINE_AFTER_SECS, WORKER_OVERLOAD_THRESHOLD_PCT,
};
use crate::engine::state::{
    CompiledIterations, ExecutionPlan, FunctionalRetryPolicy, RunPriority, RunState,
};
use crate::engine::storage::{
    ArtifactStore, ControlPlaneStore, ManagerRecord, RunShardRecord, SqlStore, WorkerRecord,
};
use crate::metrics::{RebalanceEvent, RebalanceSummary};
use anyhow::Result;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

/// Summary of one reaper pass on the cluster reaper leader.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReapReport {
    pub acquired_lease: bool,
    pub workers_marked_offline: usize,
    pub shards_reaped: usize,
    pub runs_failed: usize,
}

/// Summary of one FIFO dispatcher tick on the cluster dispatcher leader.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DispatchReport {
    pub acquired_lease: bool,
    pub runs_dispatched: usize,
    pub shards_created: usize,
    pub remaining_queued_runs: usize,
    pub remaining_queued_vus: u64,
}

/// Shared coordinator driving manager/embedded-worker heartbeats, FIFO shard placement, and reaping.
#[derive(Clone)]
pub struct ClusterCoordinator {
    pub store: Arc<SqlStore>,
    pub manager_id: String,
    pub hostname: String,
    pub http_addr: String,
    pub grpc_addr: String,
    pub mode: String,
    pub version: String,
    pub is_scheduler_leader: Arc<AtomicBool>,
    pub started_at: DateTime<Utc>,
    pub prometheus: Option<Arc<crate::admin::metrics::PrometheusMetrics>>,
    pub autoscaler: Option<Arc<ScaleWebhookClient>>,
    pub autoscaler_config: Option<AutoscalerConfig>,
    pub adaptive_headroom_fn: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    pub limiter_max_vus: Option<u64>,
}

impl ClusterCoordinator {
    #[must_use]
    pub fn new(
        store: Arc<SqlStore>,
        manager_id: String,
        hostname: String,
        http_addr: String,
        grpc_addr: String,
        manager_only: bool,
    ) -> Self {
        Self {
            store,
            manager_id,
            hostname,
            http_addr,
            grpc_addr,
            mode: if manager_only {
                "manager_only".to_string()
            } else {
                "standalone".to_string()
            },
            version: env!("CARGO_PKG_VERSION").to_string(),
            is_scheduler_leader: Arc::new(AtomicBool::new(false)),
            started_at: Utc::now(),
            prometheus: None,
            autoscaler: None,
            autoscaler_config: None,
            adaptive_headroom_fn: None,
            limiter_max_vus: None,
        }
    }

    /// Attaches a Prometheus metrics registry for recording lost shard counts.
    #[must_use]
    pub fn with_prometheus(
        mut self,
        prometheus: Arc<crate::admin::metrics::PrometheusMetrics>,
    ) -> Self {
        self.prometheus = Some(prometheus);
        self
    }

    /// Attaches autoscaler demand calculation settings and optional signed webhook client.
    #[must_use]
    pub fn with_autoscaler(
        mut self,
        config: AutoscalerConfig,
        client: Option<Arc<ScaleWebhookClient>>,
    ) -> Self {
        self.autoscaler_config = Some(config);
        self.autoscaler = client;
        self
    }

    /// Attaches a callback reporting extra VUs needed by active adaptive runs.
    #[must_use]
    pub fn with_adaptive_headroom_fn(
        mut self,
        f: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Self {
        self.adaptive_headroom_fn = Some(f);
        self
    }

    /// Attaches the server's `RunLimiter.max_active_vus()` cap to clamp `desired_workers`.
    #[must_use]
    pub fn with_limiter_max_vus(mut self, max_vus: u64) -> Self {
        self.limiter_max_vus = Some(max_vus);
        self
    }

    /// Upserts this manager's liveness and resource telemetry into `managers`.
    pub async fn heartbeat_manager_once(
        &self,
        cpu_pct: f64,
        rss_mb: f64,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let record = ManagerRecord {
            manager_id: self.manager_id.clone(),
            hostname: self.hostname.clone(),
            http_addr: self.http_addr.clone(),
            grpc_addr: self.grpc_addr.clone(),
            mode: self.mode.clone(),
            version: self.version.clone(),
            status: "Online".to_string(),
            is_scheduler_leader: self.is_scheduler_leader.load(Ordering::SeqCst),
            cpu_pct: sanitize_pct(cpu_pct),
            rss_mb: if rss_mb.is_finite() {
                rss_mb.max(0.0)
            } else {
                0.0
            },
            started_at: self.started_at,
            last_heartbeat_at: now,
        };
        self.store.upsert_manager(&record).await
    }

    /// Gracefully marks this manager `Offline` and releases any held leader leases on shutdown.
    pub async fn deregister_self(&self, now: DateTime<Utc>) -> Result<()> {
        self.is_scheduler_leader.store(false, Ordering::SeqCst);
        let marked_offline = self
            .store
            .mark_manager_offline(&self.manager_id, now)
            .await?;
        let released_leases = self
            .store
            .release_leases_by_holder(&self.manager_id)
            .await?;
        info!(
            manager_id = %self.manager_id,
            marked_offline,
            released_leases,
            "manager gracefully deregistered"
        );
        Ok(())
    }

    /// Upserts the colocated embedded worker (`kind = 'embedded'`) linked to this manager.
    #[allow(clippy::too_many_arguments)]
    pub async fn heartbeat_embedded_worker_once(
        &self,
        worker_id: &str,
        max_vus: u32,
        active_vus: u32,
        active_shards: u32,
        cpu_pct: f64,
        mem_used_mb: f64,
        mem_total_mb: f64,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let safe_cpu = sanitize_pct(cpu_pct);
        let safe_mem_used = if mem_used_mb.is_finite() {
            mem_used_mb.max(0.0)
        } else {
            0.0
        };
        let safe_mem_total = if mem_total_mb.is_finite() {
            mem_total_mb.max(0.0)
        } else {
            0.0
        };
        let mem_pct = if safe_mem_total > 0.0 {
            sanitize_pct((safe_mem_used / safe_mem_total) * 100.0)
        } else {
            0.0
        };
        let available_vus = max_vus.saturating_sub(active_vus);
        let accepting_work = safe_cpu < WORKER_OVERLOAD_THRESHOLD_PCT
            && mem_pct < WORKER_OVERLOAD_THRESHOLD_PCT
            && available_vus > 0;
        let effective_available_vus =
            compute_effective_available_vus(available_vus, safe_cpu, mem_pct, accepting_work);
        let status = if accepting_work {
            "Online".to_string()
        } else {
            "Saturated".to_string()
        };

        let record = WorkerRecord {
            worker_id: worker_id.to_string(),
            manager_id: self.manager_id.clone(),
            hostname: self.hostname.clone(),
            kind: "embedded".to_string(),
            version: self.version.clone(),
            status,
            max_vus,
            active_vus,
            available_vus,
            effective_available_vus,
            active_shards,
            cpu_pct: safe_cpu,
            mem_used_mb: safe_mem_used,
            mem_total_mb: safe_mem_total,
            mem_pct,
            accepting_work,
            tags_json: "{}".to_string(),
            started_at: self.started_at,
            last_heartbeat_at: now,
        };
        self.store.upsert_worker(&record).await
    }

    /// Executes one lease-guarded cluster reap pass marking offline workers, failing over
    /// eligible lost shards, enforcing zero-worker grace deadlines, and failing terminal runs.
    pub async fn reap_once(&self, now: DateTime<Utc>) -> Result<ReapReport> {
        let acquired = self
            .store
            .try_acquire_lease(LEASE_REAPER, &self.manager_id, LEADER_LEASE_TTL_SECS, now)
            .await?;
        if !acquired {
            return Ok(ReapReport::default());
        }

        let offline_before = now - ChronoDuration::seconds(NODE_OFFLINE_AFTER_SECS);
        let _managers_marked_offline = self
            .store
            .mark_stale_managers_offline(offline_before)
            .await?;
        let workers_marked_offline = self
            .store
            .mark_stale_workers_offline(offline_before)
            .await?;

        let mut failed_runs = HashSet::new();
        let mut runs_failed = 0usize;
        let mut shards_reaped = 0usize;

        // 1. Fail shards whose requeue_grace_timeout deadline elapsed with zero healthy workers.
        let overdue = self.store.list_overdue_requeued_shards(now).await?;
        for shard in &overdue {
            let msg = format!(
                "Shard {} timed out waiting for a healthy worker (requeue_grace_timeout exceeded)",
                shard.shard_id
            );
            let _ = self.store.fail_shard(&shard.shard_id, &msg, now).await?;
            shards_reaped += 1;
            if failed_runs.insert(shard.run_id.clone())
                && self.fail_run_if_active(&shard.run_id, &msg).await?
            {
                runs_failed += 1;
            }
        }

        // 2. Inspect expired Claimed/Running shards and either failover or fail loudly.
        let expired_shards = self.store.list_expired_running_shards(now).await?;
        for shard in &expired_shards {
            let outcome = self
                .handle_lost_shard(shard, "lease_expired", now)
                .await?;
            match outcome {
                LostShardOutcome::Requeued { .. } => {
                    // Shard requeued cleanly with bumped shard_epoch.
                }
                LostShardOutcome::Failed { reason } => {
                    shards_reaped += 1;
                    if failed_runs.insert(shard.run_id.clone())
                        && self.fail_run_if_active(&shard.run_id, &reason).await?
                    {
                        runs_failed += 1;
                    }
                }
                LostShardOutcome::Skipped => {}
            }
        }

        if shards_reaped > 0
            && let Some(prom) = &self.prometheus
        {
            prom.record_lost_shards(shards_reaped as u64);
        }

        if workers_marked_offline > 0 || shards_reaped > 0 || runs_failed > 0 {
            warn!(
                manager_id = %self.manager_id,
                workers_marked_offline,
                shards_reaped,
                runs_failed,
                "cluster reaper handled stale nodes or expired shard leases"
            );
        }

        Ok(ReapReport {
            acquired_lease: true,
            workers_marked_offline,
            shards_reaped,
            runs_failed,
        })
    }

    async fn fail_run_if_active(&self, run_id: &str, reason: &str) -> Result<bool> {
        let current_state = self
            .store
            .get_run_state_async(run_id)
            .await?
            .and_then(|raw| serde_json::from_str::<RunState>(&raw).ok());
        if matches!(
            current_state,
            Some(RunState::Completed | RunState::Failed(_) | RunState::Cancelled)
        ) {
            return Ok(false);
        }
        let failed_json = serde_json::to_string(&RunState::Failed(reason.to_string()))?;
        self.store
            .set_run_state_async(run_id, &failed_json)
            .await?;
        Ok(true)
    }

    /// Evaluates failover policy for a single lost/draining shard and either atomically
    /// requeues it (bumping `shard_epoch`) or fails it loudly.
    pub async fn handle_lost_shard(
        &self,
        shard: &RunShardRecord,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<LostShardOutcome> {
        let current_state = self
            .store
            .get_run_state_async(&shard.run_id)
            .await?
            .and_then(|raw| serde_json::from_str::<RunState>(&raw).ok());
        if matches!(
            current_state,
            Some(RunState::Completed | RunState::Failed(_) | RunState::Cancelled)
        ) {
            return Ok(LostShardOutcome::Skipped);
        }

        let plan = self
            .store
            .get_run_async(&shard.run_id)
            .await?
            .and_then(|raw| serde_json::from_str::<ExecutionPlan>(&raw).ok());

        let worker_label = shard.worker_id.as_deref().unwrap_or("unknown");
        let reason_label = match reason {
            "lease_expired" => "lease expired",
            other => other,
        };
        let is_functional = plan
            .as_ref()
            .is_some_and(|p| p.config.adaptive.is_none() && p.config.run_duration_ms.is_none());
        let explicit_resilience = plan.as_ref().and_then(|p| p.config.resilience.as_ref());

        let (failover_enabled, max_reassignments, policy, grace_ms) = match explicit_resilience {
            Some(r) => (
                r.failover_enabled,
                if r.failover_enabled {
                    r.max_shard_reassignments
                } else {
                    0
                },
                r.functional_retry_policy,
                r.requeue_grace_timeout_ms,
            ),
            None => (true, 2, FunctionalRetryPolicy::SafeReplay, 0),
        };

        if !failover_enabled || max_reassignments == 0 {
            let msg = format!(
                "Shard {} on worker {} lost ({reason_label}; failover disabled)",
                shard.shard_id, worker_label
            );
            let _ = self.store.fail_shard(&shard.shard_id, &msg, now).await?;
            return Ok(LostShardOutcome::Failed { reason: msg });
        }

        if is_functional && policy == FunctionalRetryPolicy::FailFast {
            let msg = format!(
                "Shard {} on worker {} lost ({reason_label}; functional_retry_policy=fail_fast)",
                shard.shard_id, worker_label
            );
            let _ = self.store.fail_shard(&shard.shard_id, &msg, now).await?;
            return Ok(LostShardOutcome::Failed { reason: msg });
        }

        if shard.reassignment_count >= max_reassignments {
            let msg = format!(
                "Shard {} exhausted max_shard_reassignments ({max_reassignments}) across workers (last: {worker_label}, reason: {reason_label})",
                shard.shard_id
            );
            let _ = self.store.fail_shard(&shard.shard_id, &msg, now).await?;
            let _ = append_rebalance_event(
                &self.store,
                &shard.run_id,
                RebalanceEvent {
                    timestamp: now,
                    kind: "failover_exhausted".to_string(),
                    shard_id: shard.shard_id.clone(),
                    from_worker_id: shard.worker_id.clone(),
                    to_worker_id: None,
                    epoch: shard.shard_epoch,
                    reason: reason.to_string(),
                },
                false,
                false,
                false,
            )
            .await;
            return Ok(LostShardOutcome::Failed { reason: msg });
        }

        let online_workers: Vec<WorkerRecord> = self
            .store
            .list_workers()
            .await?
            .into_iter()
            .filter(|w| {
                w.status == "Online"
                    && w.worker_id != worker_label
                    && (now - w.last_heartbeat_at).num_seconds() <= NODE_OFFLINE_AFTER_SECS
            })
            .collect();

        if online_workers.is_empty() && grace_ms == 0 {
            let msg = format!(
                "Shard {} on worker {} lost ({reason_label}; no healthy replacement workers online)",
                shard.shard_id, worker_label
            );
            let _ = self.store.fail_shard(&shard.shard_id, &msg, now).await?;
            return Ok(LostShardOutcome::Failed { reason: msg });
        }

        let requeue_deadline_at = (grace_ms > 0)
            .then(|| now + ChronoDuration::milliseconds(i64::try_from(grace_ms).unwrap_or(i64::MAX)));

        let Some(requeued) = self
            .store
            .requeue_shard_for_failover(&shard.shard_id, shard.worker_id.as_deref(), requeue_deadline_at, now)
            .await?
        else {
            return Ok(LostShardOutcome::Skipped);
        };

        if let Some(prom) = &self.prometheus {
            prom.record_shard_failover(reason);
        }
        let _ = append_rebalance_event(
            &self.store,
            &shard.run_id,
            RebalanceEvent {
                timestamp: now,
                kind: "shard_failover".to_string(),
                shard_id: requeued.shard_id.clone(),
                from_worker_id: shard.worker_id.clone(),
                to_worker_id: None,
                epoch: requeued.shard_epoch,
                reason: reason.to_string(),
            },
            true,
            false,
            false,
        )
        .await;

        info!(
            manager_id = %self.manager_id,
            run_id = %shard.run_id,
            shard_id = %requeued.shard_id,
            from_worker = worker_label,
            new_epoch = requeued.shard_epoch,
            reassignment_count = requeued.reassignment_count,
            reason,
            "requeued lost/draining shard for failover"
        );

        Ok(LostShardOutcome::Requeued { shard: requeued })
    }

    /// Mints elastic shards for newly online workers joining active `adaptive` or `duration` runs.
    pub async fn rebalance_active_runs_once(&self, now: DateTime<Utc>) -> Result<usize> {
        let active_run_ids = self.store.list_running_distributed_runs().await?;
        if active_run_ids.is_empty() {
            return Ok(0);
        }
        let workers = self.store.list_workers().await?;
        let online_workers: Vec<&WorkerRecord> = workers
            .iter()
            .filter(|w| {
                w.status == "Online"
                    && w.accepting_work
                    && w.effective_available_vus > 0
                    && (now - w.last_heartbeat_at).num_seconds() <= NODE_OFFLINE_AFTER_SECS
            })
            .collect();
        if online_workers.is_empty() {
            return Ok(0);
        }

        let mut minted_total = 0usize;
        for run_id in active_run_ids {
            let Some(plan_raw) = self.store.get_run_async(&run_id).await? else {
                continue;
            };
            let Ok(plan) = serde_json::from_str::<ExecutionPlan>(&plan_raw) else {
                continue;
            };
            if plan.config.adaptive.is_none() && plan.config.run_duration_ms.is_none() {
                continue;
            }
            let (rebalance_enabled, cooldown_ms, target_pool) = match &plan.config.resilience {
                Some(r) => (
                    r.rebalance_on_worker_join,
                    r.rebalance_cooldown_ms,
                    r.worker_pool.as_deref(),
                ),
                None => (true, 10_000, None),
            };
            if !rebalance_enabled {
                continue;
            }

            let shards = self.store.list_run_shards(&run_id).await?;
            if shards.is_empty() {
                continue;
            }
            let latest_created = shards.iter().map(|s| s.created_at).max().unwrap_or(now);
            if (now - latest_created).num_milliseconds()
                < i64::try_from(cooldown_ms).unwrap_or(i64::MAX)
            {
                continue;
            }

            let busy_workers: HashSet<&str> = shards
                .iter()
                .filter(|s| matches!(s.status.as_str(), "Queued" | "Claimed" | "Running"))
                .filter_map(|s| s.worker_id.as_deref().or(s.target_worker_id.as_deref()))
                .collect();
            let candidates: Vec<&WorkerRecord> = online_workers
                .iter()
                .copied()
                .filter(|w| {
                    !busy_workers.contains(w.worker_id.as_str())
                        && worker_matches_pool(&w.tags_json, target_pool)
                })
                .collect();
            if candidates.is_empty() {
                continue;
            }

            let mut next_index = shards.iter().map(|s| s.shard_index).max().unwrap_or(0) + 1;
            let mut next_vu = shards.iter().map(|s| s.vu_end).max().unwrap_or(0);
            let new_total_shards = shards.len() as u32 + candidates.len() as u32;
            let mut new_shards = Vec::with_capacity(candidates.len());

            for w in candidates {
                let cap = w
                    .effective_available_vus
                    .min(plan.config.virtual_users.max(1))
                    .max(1);
                let vu_start = next_vu;
                let vu_end = vu_start.saturating_add(cap);
                next_vu = vu_end;
                let shard = RunShardRecord {
                    shard_id: Uuid::new_v4().to_string(),
                    run_id: run_id.clone(),
                    shard_index: next_index,
                    total_shards: new_total_shards,
                    vu_start,
                    vu_end,
                    status: "Queued".to_string(),
                    target_worker_id: Some(w.worker_id.clone()),
                    worker_id: None,
                    manager_id: None,
                    lease_expires_at: None,
                    error_message: None,
                    created_at: now,
                    started_at: None,
                    completed_at: None,
                    updated_at: now,
                    shard_epoch: 1,
                    reassignment_count: 0,
                    reassigned_from_worker_id: None,
                    requeue_deadline_at: None,
                    is_elastic: true,
                };
                next_index += 1;
                new_shards.push(shard);
            }

            if !new_shards.is_empty() {
                self.store.create_shards(&new_shards).await?;
                minted_total += new_shards.len();
                for s in &new_shards {
                    if let Some(prom) = &self.prometheus {
                        prom.record_shard_rebalance("elastic_scale_out");
                    }
                    let _ = append_rebalance_event(
                        &self.store,
                        &run_id,
                        RebalanceEvent {
                            timestamp: now,
                            kind: "elastic_scale_out".to_string(),
                            shard_id: s.shard_id.clone(),
                            from_worker_id: None,
                            to_worker_id: s.target_worker_id.clone(),
                            epoch: s.shard_epoch,
                            reason: "new_worker_joined_active_run".to_string(),
                        },
                        false,
                        true,
                        false,
                    )
                    .await;
                }
                info!(
                    manager_id = %self.manager_id,
                    run_id = %run_id,
                    elastic_shards = new_shards.len(),
                    "minted elastic shards for newly online workers"
                );
            }
        }
        Ok(minted_total)
    }

    /// Executes one lease-guarded FIFO dispatch pass planning `Queued` runs into `Pending` shards.
    pub async fn dispatch_queued_runs_once(&self, now: DateTime<Utc>) -> Result<DispatchReport> {
        let acquired = self
            .store
            .try_acquire_lease(
                LEASE_DISPATCHER,
                &self.manager_id,
                LEADER_LEASE_TTL_SECS,
                now,
            )
            .await?;
        if !acquired {
            return Ok(DispatchReport::default());
        }

        let queued = self.store.list_queued_runs_fifo(50).await?;
        if queued.is_empty() {
            let _ = self.rebalance_active_runs_once(now).await;
            return Ok(DispatchReport {
                acquired_lease: true,
                ..Default::default()
            });
        }

        // Resolve priority lanes and pool affinity, then sort by `(priority DESC, fifo_idx ASC)`.
        struct QueuedItem {
            fifo_idx: usize,
            run_id: String,
            vus: u32,
            priority: RunPriority,
            pool: Option<String>,
        }
        let mut items: Vec<QueuedItem> = Vec::with_capacity(queued.len());
        for (fifo_idx, (run_id, vus)) in queued.into_iter().enumerate() {
            let (priority, pool) = match self.store.get_run_async(&run_id).await? {
                Some(raw) => match serde_json::from_str::<ExecutionPlan>(&raw) {
                    Ok(plan) => {
                        let is_single_iter_functional = plan.config.adaptive.is_none()
                            && plan.config.run_duration_ms.is_none()
                            && matches!(
                                plan.config.iterations,
                                None | Some(CompiledIterations::Fixed(1))
                            );
                        match plan.config.resilience {
                            Some(r) => (r.priority, r.worker_pool),
                            None if is_single_iter_functional => (RunPriority::High, None),
                            None => (RunPriority::Normal, None),
                        }
                    }
                    Err(_) => (RunPriority::Normal, None),
                },
                None => (RunPriority::Normal, None),
            };
            items.push(QueuedItem {
                fifo_idx,
                run_id,
                vus,
                priority,
                pool,
            });
        }
        items.sort_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.fifo_idx.cmp(&b.fifo_idx)));

        let mut workers = self.store.list_workers().await?;
        let mut runs_dispatched = 0usize;
        let mut shards_created = 0usize;
        let mut remaining_queued_runs = 0usize;
        let mut remaining_queued_vus = 0u64;

        // Track blocked `(priority, pool)` lanes so a blocked normal/load run never starves
        // high-priority functional runs or runs targeting a different worker pool.
        let mut blocked_lanes: HashSet<(RunPriority, Option<String>)> = HashSet::new();
        for item in items {
            let lane = (item.priority, item.pool.clone());
            if blocked_lanes.contains(&lane) {
                remaining_queued_runs += 1;
                remaining_queued_vus += u64::from(item.vus);
                continue;
            }

            match plan_run_shards_for_pool(item.vus, &workers, item.pool.as_deref(), now) {
                PlacementDecision::InsufficientCapacity { .. } => {
                    blocked_lanes.insert(lane);
                    remaining_queued_runs += 1;
                    remaining_queued_vus += u64::from(item.vus);
                }
                PlacementDecision::Assigned(planned) => {
                    let run_id = item.run_id;
                    let shard_records: Vec<RunShardRecord> = planned
                        .iter()
                        .map(|p| RunShardRecord {
                            shard_id: Uuid::new_v4().to_string(),
                            run_id: run_id.clone(),
                            shard_index: p.shard_index,
                            total_shards: p.total_shards,
                            vu_start: p.vu_start,
                            vu_end: p.vu_end,
                            status: "Queued".to_string(),
                            target_worker_id: Some(p.target_worker_id.clone()),
                            worker_id: None,
                            manager_id: None,
                            lease_expires_at: None,
                            error_message: None,
                            created_at: now,
                            started_at: None,
                            completed_at: None,
                            updated_at: now,
                            shard_epoch: 1,
                            reassignment_count: 0,
                            reassigned_from_worker_id: None,
                            requeue_deadline_at: None,
                            is_elastic: false,
                        })
                        .collect();

                    if self
                        .store
                        .transition_queued_run_to_pending_with_shards(&run_id, &shard_records, now)
                        .await?
                    {
                        runs_dispatched += 1;
                        shards_created += shard_records.len();
                        for p in planned {
                            let assigned = p.vu_end.saturating_sub(p.vu_start);
                            if let Some(w) = workers
                                .iter_mut()
                                .find(|w| w.worker_id == p.target_worker_id)
                            {
                                w.active_vus = w.active_vus.saturating_add(assigned);
                                w.available_vus = w.available_vus.saturating_sub(assigned);
                                w.accepting_work = w.accepting_work && w.available_vus > 0;
                                w.effective_available_vus = compute_effective_available_vus(
                                    w.available_vus,
                                    w.cpu_pct,
                                    w.mem_pct,
                                    w.accepting_work,
                                );
                            }
                        }
                    } else {
                        remaining_queued_runs += 1;
                        remaining_queued_vus += u64::from(item.vus);
                    }
                }
            }
        }

        if runs_dispatched > 0 {
            info!(
                manager_id = %self.manager_id,
                runs_dispatched,
                shards_created,
                remaining_queued_runs,
                "dispatched FIFO queued runs into worker shards"
            );
        }

        let _ = self.rebalance_active_runs_once(now).await;

        Ok(DispatchReport {
            acquired_lease: true,
            runs_dispatched,
            shards_created,
            remaining_queued_runs,
            remaining_queued_vus,
        })
    }

    /// Executes one lease-guarded autoscaler reconciliation pass updating Prometheus gauges
    /// and emitting a signed scale webhook when `desired_workers != current_workers`.
    pub async fn reconcile_autoscaler_once(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<ClusterDemandReport>> {
        let Some(ref cfg) = self.autoscaler_config else {
            return Ok(None);
        };
        let acquired = self
            .store
            .try_acquire_lease(
                LEASE_AUTOSCALER,
                &self.manager_id,
                LEADER_LEASE_TTL_SECS,
                now,
            )
            .await?;
        if !acquired {
            return Ok(None);
        }

        let mut workers = self.store.list_workers().await?;
        let active_shards = self.store.list_active_shards().await?;
        let queued = self.store.list_queued_runs_fifo(200).await?;
        let queued_runs = u64::try_from(queued.len()).unwrap_or(u64::MAX);
        let mut queued_vus_total = 0u64;
        let mut queued_vus_by_pool: BTreeMap<String, u64> = BTreeMap::new();
        for (run_id, vus) in queued {
            queued_vus_total = queued_vus_total.saturating_add(u64::from(vus));
            if let Ok(Some(raw)) = self.store.get_run_async(&run_id).await
                && let Ok(plan) = serde_json::from_str::<ExecutionPlan>(&raw)
                && let Some(pool) = plan
                    .config
                    .resilience
                    .and_then(|r| r.worker_pool)
                    .filter(|p| !p.is_empty() && !p.eq_ignore_ascii_case("auto"))
            {
                *queued_vus_by_pool.entry(pool).or_insert(0) += u64::from(vus);
            }
        }

        // Overlay authoritative `run_shards` counts/VUs onto worker heartbeat snapshots so
        // freshly dispatched shards (before the worker's next heartbeat) are never miscounted
        // as idle or allowed into `idle_worker_ids`.
        let mut shard_counts: BTreeMap<String, u32> = BTreeMap::new();
        let mut shard_vus: BTreeMap<String, u32> = BTreeMap::new();
        let worker_ids: HashSet<String> = workers.iter().map(|w| w.worker_id.clone()).collect();
        for s in &active_shards {
            let vus = s.vu_end.saturating_sub(s.vu_start);
            let owner = s.worker_id.as_deref().or(s.target_worker_id.as_deref());
            if let Some(id) = owner
                && worker_ids.contains(id)
            {
                *shard_counts.entry(id.to_string()).or_insert(0) += 1;
                *shard_vus.entry(id.to_string()).or_insert(0) += vus;
            } else {
                queued_vus_total = queued_vus_total.saturating_add(u64::from(vus));
            }
        }
        for w in &mut workers {
            if let Some(&cnt) = shard_counts.get(&w.worker_id) {
                w.active_shards = w.active_shards.max(cnt);
            }
            if let Some(&vus) = shard_vus.get(&w.worker_id) {
                w.active_vus = w.active_vus.max(vus);
            }
        }

        let adaptive_headroom_vus = self
            .adaptive_headroom_fn
            .as_ref()
            .map_or(0, |f| f());
        let report = compute_cluster_demand(
            &workers,
            queued_runs,
            queued_vus_total,
            &queued_vus_by_pool,
            adaptive_headroom_vus,
            cfg,
            self.limiter_max_vus,
            now,
        );

        if let Some(prom) = &self.prometheus {
            prom.update_autoscaler_demand(
                report.adaptive_headroom_vus,
                report.vu_demand_ratio,
                &report.desired_workers_by_pool,
            );
        }

        if let Some(client) = &self.autoscaler {
            let outcome = client.maybe_send(&self.manager_id, &report, now).await;
            if let (Some(prom), Some(label)) = (&self.prometheus, outcome.metric_label()) {
                prom.record_scale_webhook_outcome(label);
            }
        }

        Ok(Some(report))
    }

    /// Spawns periodic heartbeat, reaper, FIFO dispatcher, and autoscaler tasks until `cancel` is triggered.
    pub fn spawn_background_tasks(
        &self,
        embedded_worker: Option<(String, u32, Arc<AtomicU32>, Arc<AtomicU32>)>,
        cancel: CancellationToken,
    ) {
        // 1. 5s Manager + optional embedded-worker heartbeat writer
        {
            let coord = self.clone();
            let cancel_hb = cancel.clone();
            tokio::spawn(async move {
                let mut sys = sysinfo::System::new();
                sys.refresh_memory();
                let pid = sysinfo::get_current_pid().ok();
                let mut ticker =
                    tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    tokio::select! {
                        _ = cancel_hb.cancelled() => break,
                        _ = ticker.tick() => {
                            sys.refresh_memory();
                            let (cpu_pct, rss_mb) = sample_proc_cpu_and_rss_mb(&mut sys, pid);
                            let now = Utc::now();
                            if let Err(e) = coord.heartbeat_manager_once(cpu_pct, rss_mb, now).await {
                                warn!(manager_id = %coord.manager_id, "manager heartbeat failed: {e}");
                            }
                            if let Some((ref worker_id, max_vus, ref active_vus, ref active_shards)) =
                                embedded_worker
                            {
                                let mem_used_mb = sys.used_memory() as f64 / (1024.0 * 1024.0);
                                let mem_total_mb = sys.total_memory() as f64 / (1024.0 * 1024.0);
                                if let Err(e) = coord
                                    .heartbeat_embedded_worker_once(
                                        worker_id,
                                        max_vus,
                                        active_vus.load(Ordering::SeqCst),
                                        active_shards.load(Ordering::SeqCst),
                                        f64::from(sys.global_cpu_info().cpu_usage()),
                                        mem_used_mb,
                                        mem_total_mb,
                                        now,
                                    )
                                    .await
                                {
                                    warn!(worker_id = %worker_id, "embedded worker heartbeat failed: {e}");
                                }
                            }
                        }
                    }
                }
            });
        }

        // 2. 5s Cluster reaper loop (lease-guarded)
        {
            let coord = self.clone();
            let cancel_reap = cancel.clone();
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = cancel_reap.cancelled() => break,
                        _ = ticker.tick() => {
                            if let Err(e) = coord.reap_once(Utc::now()).await {
                                warn!(manager_id = %coord.manager_id, "cluster reaper tick failed: {e}");
                            }
                        }
                    }
                }
            });
        }

        // 3. 1s FIFO dispatcher loop (lease-guarded)
        {
            let coord = self.clone();
            let cancel_disp = cancel.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = cancel_disp.cancelled() => break,
                        _ = ticker.tick() => {
                            if let Err(e) = coord.dispatch_queued_runs_once(Utc::now()).await {
                                warn!(manager_id = %coord.manager_id, "cluster FIFO dispatcher tick failed: {e}");
                            }
                        }
                    }
                }
            });
        }

        // 4. 5s Autoscaler demand & signed webhook reconcile loop (lease-guarded)
        if self.autoscaler_config.is_some() {
            let coord = self.clone();
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            if let Err(e) = coord.reconcile_autoscaler_once(Utc::now()).await {
                                warn!(manager_id = %coord.manager_id, "cluster autoscaler tick failed: {e}");
                            }
                        }
                    }
                }
            });
        }
    }
}

fn sanitize_pct(v: f64) -> f64 {
    if v.is_finite() {
        v.clamp(0.0, 100.0)
    } else {
        0.0
    }
}

/// Outcome of evaluating failover policy for a lost or draining shard.
#[derive(Debug, Clone)]
pub enum LostShardOutcome {
    Requeued { shard: RunShardRecord },
    Failed { reason: String },
    Skipped,
}

/// Appends one [`RebalanceEvent`] and updates counters in the run's `rebalance_summary` artifact.
pub async fn append_rebalance_event(
    store: &Arc<SqlStore>,
    run_id: &str,
    event: RebalanceEvent,
    inc_failover: bool,
    inc_elastic: bool,
    inc_stale_epoch: bool,
) -> Result<()> {
    let mut summary = load_rebalance_summary(store, run_id).await.unwrap_or_default();
    if inc_failover {
        summary.failover_count = summary.failover_count.saturating_add(1);
    }
    if inc_elastic {
        summary.elastic_scale_events = summary.elastic_scale_events.saturating_add(1);
    }
    if inc_stale_epoch {
        summary.stale_epoch_rejections = summary.stale_epoch_rejections.saturating_add(1);
    }
    summary.events.push(event);
    let bytes = serde_json::to_vec(&summary)?;
    store
        .put_run_artifact(run_id, "rebalance_summary", "application/json", &bytes)
        .await?;
    Ok(())
}

/// Records a stale-epoch rejection counter bump in the run's `rebalance_summary` artifact.
pub async fn record_stale_epoch_in_run_summary(
    store: &Arc<SqlStore>,
    run_id: &str,
) -> Result<()> {
    let mut summary = load_rebalance_summary(store, run_id).await.unwrap_or_default();
    summary.stale_epoch_rejections = summary.stale_epoch_rejections.saturating_add(1);
    let bytes = serde_json::to_vec(&summary)?;
    store
        .put_run_artifact(run_id, "rebalance_summary", "application/json", &bytes)
        .await?;
    Ok(())
}

/// Loads the persisted [`RebalanceSummary`] artifact for `run_id`, if any.
pub async fn load_rebalance_summary(
    store: &Arc<SqlStore>,
    run_id: &str,
) -> Option<RebalanceSummary> {
    let rec = store
        .get_run_artifact(run_id, "rebalance_summary")
        .await
        .ok()
        .flatten()?;
    serde_json::from_slice(&rec.bytes).ok()
}

fn sample_proc_cpu_and_rss_mb(sys: &mut sysinfo::System, pid: Option<sysinfo::Pid>) -> (f64, f64) {
    if let Some(p) = pid
        && sys.refresh_process(p)
        && let Some(info) = sys.process(p)
    {
        return (
            f64::from(info.cpu_usage()),
            info.memory() as f64 / (1024.0 * 1024.0),
        );
    }
    (0.0, 0.0)
}
