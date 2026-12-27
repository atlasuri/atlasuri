pub mod autoscaler;
pub mod coordinator;
pub mod manager_grpc;
pub mod placement;
pub mod proto;
pub mod provisioner;
pub mod topology;
pub mod worker_agent;
pub mod worker_debug;

use std::fmt;
use uuid::Uuid;

/// Built-in worker and manager heartbeat cadence in seconds (Beta default).
pub const HEARTBEAT_INTERVAL_SECS: u64 = 5;
/// Elapsed seconds after the last heartbeat before a node is classified as `Stale`.
pub const NODE_STALE_AFTER_SECS: i64 = 15;
/// Elapsed seconds after the last heartbeat before a node is marked `Offline`.
pub const NODE_OFFLINE_AFTER_SECS: i64 = 30;
/// Active shard lease TTL before the cluster reaper fails the lost shard.
pub const SHARD_LEASE_TIMEOUT_SECS: i64 = 30;
/// Atomic leader lease duration for singleton manager duties (`scheduler`, `reaper`, `retention`, `dispatcher`).
pub const LEADER_LEASE_TTL_SECS: i64 = 15;
/// Elapsed seconds before another worker may claim a shard whose target worker has not claimed it.
pub const SOFT_AFFINITY_RECLAIM_SECS: i64 = 10;
/// CPU or RAM percentage at or above which a worker stops accepting new VU shards.
pub const WORKER_OVERLOAD_THRESHOLD_PCT: f64 = 85.0;
/// CPU or RAM percentage at or below which a worker offers 100% VU headroom.
pub const WORKER_HEADROOM_FULL_PCT: f64 = 50.0;

pub const LEASE_SCHEDULER: &str = "scheduler";
pub const LEASE_REAPER: &str = "reaper";
pub const LEASE_RETENTION: &str = "retention";
pub const LEASE_DISPATCHER: &str = "dispatcher";
pub const LEASE_AUTOSCALER: &str = "autoscaler";

/// Runtime cluster identity and role settings for `atlasuri server`.
#[derive(Clone)]
pub struct ClusterServerConfig {
    pub manager_id: String,
    pub manager_only: bool,
    pub grpc_port: u16,
    pub worker_token: Option<String>,
    pub embedded_worker_max_vus: u32,
}

impl fmt::Debug for ClusterServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterServerConfig")
            .field("manager_id", &self.manager_id)
            .field("manager_only", &self.manager_only)
            .field("grpc_port", &self.grpc_port)
            .field(
                "worker_token",
                &self.worker_token.as_ref().map(|_| "<redacted>"),
            )
            .field("embedded_worker_max_vus", &self.embedded_worker_max_vus)
            .finish()
    }
}

impl ClusterServerConfig {
    /// Builds default local standalone configuration with an embedded worker.
    #[must_use]
    pub fn default_for_local(max_active_vus: u32) -> Self {
        Self {
            manager_id: default_manager_id(),
            manager_only: false,
            grpc_port: 50051,
            worker_token: None,
            embedded_worker_max_vus: max_active_vus.max(1),
        }
    }
}

/// Returns the local machine hostname for node registration, falling back to `"localhost"`.
#[must_use]
pub fn local_hostname() -> String {
    sysinfo::System::host_name()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

/// Generates a stable-for-process `<hostname>-<8-char-uuid>` manager identifier.
#[must_use]
pub fn default_manager_id() -> String {
    let raw = Uuid::new_v4().simple().to_string();
    format!("{}-{}", local_hostname(), &raw[..8])
}
