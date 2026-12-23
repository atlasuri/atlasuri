use crate::cluster::placement::{
    NodeLiveness, WorkerAvailabilityState, classify_node_liveness, classify_worker_availability,
    compute_effective_available_vus,
};
use crate::engine::storage::{ControlPlaneStore, ManagerRecord, SqlStore, WorkerRecord};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Dead nodes whose last heartbeat is older than 1 day (86,400 seconds) are hidden from topology.
pub const DEAD_NODE_HIDE_AFTER_SECS: i64 = 86_400;

/// Aggregate cluster-wide node and VU capacity metrics for REST, Prometheus, MCP, and UI.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterSummary {
    pub managers_online: usize,
    pub managers_total: usize,
    pub workers_online: usize,
    pub workers_total: usize,
    pub total_vu_capacity: u32,
    pub effective_available_vus: u32,
    pub active_vus: u32,
    pub queued_runs: usize,
    pub queued_vus: u64,
    pub active_shards: usize,
}

/// Live worker node state and availability pill classification for the `Cluster` view.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WorkerTopologyItem {
    pub worker_id: String,
    pub manager_id: String,
    pub hostname: String,
    pub kind: String,
    pub version: String,
    pub status: String,
    pub liveness: NodeLiveness,
    pub availability_state: WorkerAvailabilityState,
    pub heartbeat_age_secs: i64,
    pub max_vus: u32,
    pub active_vus: u32,
    pub available_vus: u32,
    pub effective_available_vus: u32,
    pub active_shards: u32,
    pub cpu_pct: f64,
    pub mem_used_mb: f64,
    pub mem_total_mb: f64,
    pub mem_pct: f64,
    pub accepting_work: bool,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat_at: DateTime<Utc>,
}

/// Live manager node card with its nested associated workers.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagerTopologyItem {
    pub manager_id: String,
    pub hostname: String,
    pub http_addr: String,
    pub grpc_addr: String,
    pub mode: String,
    pub version: String,
    pub status: String,
    pub is_scheduler_leader: bool,
    pub liveness: NodeLiveness,
    pub heartbeat_age_secs: i64,
    pub cpu_pct: f64,
    pub rss_mb: f64,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat_at: DateTime<Utc>,
    pub workers: Vec<WorkerTopologyItem>,
}

/// Active VU-range shard currently `Queued`, `Claimed`, or `Running`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActiveShardItem {
    pub shard_id: String,
    pub run_id: String,
    pub shard_index: u32,
    pub total_shards: u32,
    pub vu_start: u32,
    pub vu_end: u32,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manager_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

/// Complete response payload returned by `GET /api/v1/cluster/topology` and MCP `get_cluster_status`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ClusterTopologyResponse {
    pub generated_at: DateTime<Utc>,
    pub storage_backend: String,
    pub summary: ClusterSummary,
    pub managers: Vec<ManagerTopologyItem>,
    pub unassigned_workers: Vec<WorkerTopologyItem>,
    pub active_shards: Vec<ActiveShardItem>,
}

fn worker_to_item(w: &WorkerRecord, now: DateTime<Utc>) -> WorkerTopologyItem {
    let mut liveness = classify_node_liveness(w.last_heartbeat_at, now);
    if w.status.eq_ignore_ascii_case("offline") {
        liveness = NodeLiveness::Offline;
    }
    let availability_state = classify_worker_availability(w, now);
    let age = (now - w.last_heartbeat_at).num_seconds().max(0);
    let eff = if liveness == NodeLiveness::Offline
        || w.status.eq_ignore_ascii_case("offline")
        || w.status.eq_ignore_ascii_case("draining")
    {
        0
    } else {
        compute_effective_available_vus(w.available_vus, w.cpu_pct, w.mem_pct, w.accepting_work)
    };

    WorkerTopologyItem {
        worker_id: w.worker_id.clone(),
        manager_id: w.manager_id.clone(),
        hostname: w.hostname.clone(),
        kind: w.kind.clone(),
        version: w.version.clone(),
        status: w.status.clone(),
        liveness,
        availability_state,
        heartbeat_age_secs: age,
        max_vus: w.max_vus,
        active_vus: w.active_vus,
        available_vus: w.available_vus,
        effective_available_vus: eff,
        active_shards: w.active_shards,
        cpu_pct: w.cpu_pct,
        mem_used_mb: w.mem_used_mb,
        mem_total_mb: w.mem_total_mb,
        mem_pct: w.mem_pct,
        accepting_work: w.accepting_work,
        started_at: w.started_at,
        last_heartbeat_at: w.last_heartbeat_at,
    }
}

fn manager_to_item(
    m: &ManagerRecord,
    workers: Vec<WorkerTopologyItem>,
    now: DateTime<Utc>,
) -> ManagerTopologyItem {
    let mut liveness = classify_node_liveness(m.last_heartbeat_at, now);
    if m.status.eq_ignore_ascii_case("offline") {
        liveness = NodeLiveness::Offline;
    }
    let age = (now - m.last_heartbeat_at).num_seconds().max(0);
    ManagerTopologyItem {
        manager_id: m.manager_id.clone(),
        hostname: m.hostname.clone(),
        http_addr: m.http_addr.clone(),
        grpc_addr: m.grpc_addr.clone(),
        mode: m.mode.clone(),
        version: m.version.clone(),
        status: m.status.clone(),
        is_scheduler_leader: m.is_scheduler_leader,
        liveness,
        heartbeat_age_secs: age,
        cpu_pct: m.cpu_pct,
        rss_mb: m.rss_mb,
        started_at: m.started_at,
        last_heartbeat_at: m.last_heartbeat_at,
        workers,
    }
}

/// Builds a live cluster topology snapshot at `now` from persisted control-plane state.
#[hotpath::measure]
pub async fn build_cluster_topology(
    store: &SqlStore,
    now: DateTime<Utc>,
) -> Result<ClusterTopologyResponse> {
    let managers_raw: Vec<ManagerRecord> = store
        .list_managers()
        .await?
        .into_iter()
        .filter(|m| (now - m.last_heartbeat_at).num_seconds().max(0) <= DEAD_NODE_HIDE_AFTER_SECS)
        .collect();
    let workers_raw: Vec<WorkerRecord> = store
        .list_workers()
        .await?
        .into_iter()
        .filter(|w| (now - w.last_heartbeat_at).num_seconds().max(0) <= DEAD_NODE_HIDE_AFTER_SECS)
        .collect();
    let active_shards_raw = store.list_active_shards().await?;
    let queued = store.list_queued_runs_fifo(1000).await?;

    let manager_ids: std::collections::HashSet<&str> =
        managers_raw.iter().map(|m| m.manager_id.as_str()).collect();

    let mut grouped_workers: HashMap<String, Vec<WorkerTopologyItem>> = HashMap::new();
    let mut unassigned_workers = Vec::new();
    let mut workers_online = 0usize;
    let mut total_vu_capacity = 0u32;
    let mut effective_available_vus = 0u32;
    let mut active_vus = 0u32;

    for w in &workers_raw {
        let item = worker_to_item(w, now);
        if item.liveness == NodeLiveness::Online && !w.status.eq_ignore_ascii_case("offline") {
            workers_online += 1;
        }
        if item.availability_state != WorkerAvailabilityState::Offline {
            total_vu_capacity = total_vu_capacity.saturating_add(item.max_vus);
            effective_available_vus =
                effective_available_vus.saturating_add(item.effective_available_vus);
            active_vus = active_vus.saturating_add(item.active_vus);
        }
        if manager_ids.contains(item.manager_id.as_str()) {
            grouped_workers
                .entry(item.manager_id.clone())
                .or_default()
                .push(item);
        } else {
            unassigned_workers.push(item);
        }
    }
    unassigned_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));

    let mut managers = Vec::with_capacity(managers_raw.len());
    let mut managers_online = 0usize;
    for m in &managers_raw {
        let mut child_workers = grouped_workers.remove(&m.manager_id).unwrap_or_default();
        child_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        let item = manager_to_item(m, child_workers, now);
        if item.liveness == NodeLiveness::Online && !m.status.eq_ignore_ascii_case("offline") {
            managers_online += 1;
        }
        managers.push(item);
    }

    let active_shards: Vec<ActiveShardItem> = active_shards_raw
        .into_iter()
        .map(|s| ActiveShardItem {
            shard_id: s.shard_id,
            run_id: s.run_id,
            shard_index: s.shard_index,
            total_shards: s.total_shards,
            vu_start: s.vu_start,
            vu_end: s.vu_end,
            status: s.status,
            target_worker_id: s.target_worker_id,
            worker_id: s.worker_id,
            manager_id: s.manager_id,
            lease_expires_at: s.lease_expires_at,
            error_message: s.error_message,
        })
        .collect();

    let queued_runs = queued.len();
    let queued_vus: u64 = queued.iter().map(|(_, v)| u64::from(*v)).sum();

    let summary = ClusterSummary {
        managers_online,
        managers_total: managers.len(),
        workers_online,
        workers_total: workers_raw.len(),
        total_vu_capacity,
        effective_available_vus,
        active_vus,
        queued_runs,
        queued_vus,
        active_shards: active_shards.len(),
    };

    Ok(ClusterTopologyResponse {
        generated_at: now,
        storage_backend: store.backend_kind().as_str().to_string(),
        summary,
        managers,
        unassigned_workers,
        active_shards,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::config::StorageConfig;
    use chrono::Duration;
    use tempfile::tempdir;

    #[tokio::test]
    async fn hides_managers_and_workers_dead_over_one_day() {
        let dir = tempdir().expect("tempdir");
        let store = SqlStore::new(&StorageConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .expect("open sqlite");
        let now = Utc::now();

        let mk_mgr = |id: &str, age_secs: i64| ManagerRecord {
            manager_id: id.to_string(),
            hostname: id.to_string(),
            http_addr: "127.0.0.1:8080".to_string(),
            grpc_addr: "127.0.0.1:50051".to_string(),
            mode: "standalone".to_string(),
            version: "0.4.7".to_string(),
            status: if age_secs < 60 { "Online" } else { "Offline" }.to_string(),
            is_scheduler_leader: age_secs < 60,
            cpu_pct: 1.0,
            rss_mb: 50.0,
            started_at: now - Duration::seconds(age_secs + 60),
            last_heartbeat_at: now - Duration::seconds(age_secs),
        };
        let mk_wkr = |id: &str, mgr_id: &str, age_secs: i64| WorkerRecord {
            worker_id: id.to_string(),
            manager_id: mgr_id.to_string(),
            hostname: "host".to_string(),
            kind: "embedded".to_string(),
            version: "0.4.7".to_string(),
            status: if age_secs < 60 { "online" } else { "offline" }.to_string(),
            max_vus: 500,
            active_vus: 0,
            available_vus: 500,
            effective_available_vus: if age_secs < 60 { 500 } else { 0 },
            active_shards: 0,
            cpu_pct: 1.0,
            mem_used_mb: 50.0,
            mem_total_mb: 1000.0,
            mem_pct: 5.0,
            accepting_work: age_secs < 60,
            tags_json: "[]".to_string(),
            started_at: now - Duration::seconds(age_secs + 60),
            last_heartbeat_at: now - Duration::seconds(age_secs),
        };

        store.upsert_manager(&mk_mgr("mgr-live", 5)).await.unwrap();
        store
            .upsert_manager(&mk_mgr("mgr-recent-offline", 3600))
            .await
            .unwrap();
        store
            .upsert_manager(&mk_mgr("mgr-old-dead", 86_401))
            .await
            .unwrap();

        store
            .upsert_worker(&mk_wkr("w-live", "mgr-live", 5))
            .await
            .unwrap();
        store
            .upsert_worker(&mk_wkr("w-recent-offline", "mgr-recent-offline", 3600))
            .await
            .unwrap();
        store
            .upsert_worker(&mk_wkr("w-old-dead", "mgr-old-dead", 86_401))
            .await
            .unwrap();
        store
            .upsert_worker(&mk_wkr("w-old-orphan", "missing", 90_000))
            .await
            .unwrap();

        let topo = build_cluster_topology(&store, now).await.expect("topology");
        assert_eq!(topo.summary.managers_online, 1);
        assert_eq!(topo.summary.managers_total, 2);
        assert_eq!(topo.summary.workers_online, 1);
        assert_eq!(topo.summary.workers_total, 2);
        assert_eq!(topo.managers.len(), 2);
        assert!(topo.managers.iter().any(|m| m.manager_id == "mgr-live"));
        assert!(
            topo.managers
                .iter()
                .any(|m| m.manager_id == "mgr-recent-offline")
        );
        assert!(!topo.managers.iter().any(|m| m.manager_id == "mgr-old-dead"));
        assert!(topo.unassigned_workers.is_empty());
    }
}
