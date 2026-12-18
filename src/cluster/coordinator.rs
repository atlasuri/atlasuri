use crate::cluster::placement::{
    PlacementDecision, compute_effective_available_vus, plan_run_shards,
};
use crate::cluster::{
    HEARTBEAT_INTERVAL_SECS, LEADER_LEASE_TTL_SECS, LEASE_DISPATCHER, LEASE_REAPER,
    NODE_OFFLINE_AFTER_SECS, WORKER_OVERLOAD_THRESHOLD_PCT,
};
use crate::engine::state::RunState;
use crate::engine::storage::{
    ControlPlaneStore, ManagerRecord, RunShardRecord, SqlStore, WorkerRecord,
};
use anyhow::Result;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::HashSet;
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

    /// Executes one lease-guarded cluster reap pass marking offline workers and failing lost shards/runs.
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
        let reaped_shards = self.store.reap_expired_shards(now).await?;
        let shards_reaped = reaped_shards.len();
        if shards_reaped > 0
            && let Some(prom) = &self.prometheus
        {
            prom.record_lost_shards(shards_reaped as u64);
        }

        let mut failed_runs = HashSet::new();
        let mut runs_failed = 0usize;
        for shard in &reaped_shards {
            if !failed_runs.insert(shard.run_id.clone()) {
                continue;
            }
            let current_state = self
                .store
                .get_run_state_async(&shard.run_id)
                .await?
                .and_then(|raw| serde_json::from_str::<RunState>(&raw).ok());
            if matches!(
                current_state,
                Some(RunState::Completed | RunState::Failed(_) | RunState::Cancelled)
            ) {
                continue;
            }

            let worker_label = shard.worker_id.as_deref().unwrap_or("unknown");
            let reason = format!(
                "Shard {} on worker {} lost (lease expired)",
                shard.shard_id, worker_label
            );
            let failed_json = serde_json::to_string(&RunState::Failed(reason))?;
            self.store
                .set_run_state_async(&shard.run_id, &failed_json)
                .await?;
            runs_failed += 1;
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
            return Ok(DispatchReport {
                acquired_lease: true,
                ..Default::default()
            });
        }

        let mut workers = self.store.list_workers().await?;
        let mut runs_dispatched = 0usize;
        let mut shards_created = 0usize;
        let mut remaining_queued_runs = 0usize;
        let mut remaining_queued_vus = 0u64;

        let mut head_blocked = false;
        for (run_id, vus) in queued {
            if head_blocked {
                remaining_queued_runs += 1;
                remaining_queued_vus += u64::from(vus);
                continue;
            }

            match plan_run_shards(vus, &workers, now) {
                PlacementDecision::InsufficientCapacity { .. } => {
                    // Strict FIFO head-of-line: hold subsequent queued runs until headroom opens.
                    head_blocked = true;
                    remaining_queued_runs += 1;
                    remaining_queued_vus += u64::from(vus);
                }
                PlacementDecision::Assigned(planned) => {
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
                        remaining_queued_vus += u64::from(vus);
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

        Ok(DispatchReport {
            acquired_lease: true,
            runs_dispatched,
            shards_created,
            remaining_queued_runs,
            remaining_queued_vus,
        })
    }

    /// Spawns periodic heartbeat, reaper, and FIFO dispatcher tasks until `cancel` is triggered.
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
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            if let Err(e) = coord.dispatch_queued_runs_once(Utc::now()).await {
                                warn!(manager_id = %coord.manager_id, "cluster FIFO dispatcher tick failed: {e}");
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
