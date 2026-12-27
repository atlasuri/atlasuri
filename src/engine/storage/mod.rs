pub mod sql_store;

pub use sql_store::{
    MAX_ARTIFACT_UNCOMPRESSED_BYTES, PaginatedRuns, PersistedStoragePoolSettings,
    RetentionPruneReport, RunListFilter, RunListItem, SETTING_STORAGE_POOL, SqlStore,
    StorageBackendKind,
};

use crate::metrics::SerializedMetricBucket;
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::time::Duration;

fn default_shard_epoch() -> u32 {
    1
}

/// Leased VU-range execution shard assigned to a worker (`vu_start..vu_end`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunShardRecord {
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
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    #[serde(default = "default_shard_epoch")]
    pub shard_epoch: u32,
    #[serde(default)]
    pub reassignment_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reassigned_from_worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requeue_deadline_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub is_elastic: bool,
}

fn default_manager_status() -> String {
    "Online".to_string()
}

/// Live Manager node record persisted for cluster topology and liveness reporting.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagerRecord {
    pub manager_id: String,
    pub hostname: String,
    pub http_addr: String,
    pub grpc_addr: String,
    pub mode: String,
    pub version: String,
    #[serde(default = "default_manager_status")]
    pub status: String,
    pub is_scheduler_leader: bool,
    pub cpu_pct: f64,
    pub rss_mb: f64,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat_at: DateTime<Utc>,
}

/// Live Worker node record linked to its reporting Manager and current resource headroom.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WorkerRecord {
    pub worker_id: String,
    pub manager_id: String,
    pub hostname: String,
    pub kind: String,
    pub version: String,
    pub status: String,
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
    pub tags_json: String,
    pub started_at: DateTime<Utc>,
    pub last_heartbeat_at: DateTime<Utc>,
}

/// Time-bucketed worker metric delta persisted off the VU hot path.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricBucketRecord {
    pub run_id: String,
    pub shard_id: String,
    pub worker_id: String,
    pub bucket_start: DateTime<Utc>,
    pub step_name: String,
    pub protocol: String,
    pub passed_count: u64,
    pub failed_count: u64,
    pub unrecovered_failures: u64,
    pub min_latency_ms: u64,
    pub max_latency_ms: u64,
    pub sum_latency_ms: u64,
    pub histogram_bytes: Vec<u8>,
    pub custom_metrics_json: String,
    pub vu_stats_json: String,
    #[serde(default = "default_shard_epoch")]
    pub shard_epoch: u32,
}

impl MetricBucketRecord {
    /// Converts this persisted row back into a [`SerializedMetricBucket`] for `HDRHistogram` merging.
    pub fn to_serialized_bucket(&self) -> Result<SerializedMetricBucket> {
        let custom_metrics = if self.custom_metrics_json.trim().is_empty() {
            Vec::new()
        } else {
            serde_json::from_str(&self.custom_metrics_json)?
        };
        Ok(SerializedMetricBucket {
            shard_id: self.shard_id.clone(),
            worker_id: self.worker_id.clone(),
            step_name: self.step_name.clone(),
            protocol: self.protocol.clone(),
            passed_count: self.passed_count,
            failed_count: self.failed_count,
            unrecovered_failures: self.unrecovered_failures,
            min_latency_ms: self.min_latency_ms,
            max_latency_ms: self.max_latency_ms,
            sum_latency_ms: self.sum_latency_ms,
            histogram_v2_deflate: self.histogram_bytes.clone(),
            custom_metrics,
        })
    }
}

/// Persisted step trace row inside `step_traces`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StepTraceRecord {
    pub run_id: String,
    pub trace_key: String,
    pub vu_id: u32,
    pub iteration: u64,
    pub task_id: String,
    pub step_name: String,
    pub retry_attempt: u32,
    pub status: String,
    pub latency_ms: u64,
    pub executed_at: DateTime<Utc>,
    pub result_json: String,
    #[serde(default)]
    pub shard_id: String,
    #[serde(default = "default_shard_epoch")]
    pub shard_epoch: u32,
}

/// Compressed run artifact payload (e.g., CSV/JSON data sources).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunArtifactRecord {
    pub run_id: String,
    pub artifact_name: String,
    pub content_type: String,
    pub bytes: Vec<u8>,
    pub uncompressed_size: usize,
}

fn default_index_format() -> String {
    "elias_fano".to_string()
}

/// Registered content-addressed dataset metadata row inside `data_sources`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataSourceRecord {
    pub id: String,
    pub name: String,
    pub namespace: String,
    pub format: String,
    pub file_path: String,
    pub sha256: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub headers_json: String,
    pub tags_json: String,
    #[serde(default = "default_index_format")]
    pub index_format: String,
    #[serde(default)]
    pub index_byte_size: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Durable HA lease cursor record inside `data_feed_leases`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataFeedLeaseRecord {
    pub run_id: String,
    pub source_name: String,
    pub file_sha256: String,
    pub rng_seed: u64,
    pub next_cursor: u64,
    pub total_scheduled: u64,
    pub updated_at: DateTime<Utc>,
}

/// Result of an atomic `claim_data_feed_batch` cursor advance.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataFeedBatchClaim {
    pub start_cursor: u64,
    pub end_cursor: u64,
    pub total_scheduled: u64,
    pub exhausted: bool,
}

/// Authoritative control-plane persistence contract (runs, shards, leases, node liveness).
#[async_trait]
pub trait ControlPlaneStore: Send + Sync {
    async fn store_run_async(&self, run_id: &str, plan_json: &str) -> Result<()>;
    async fn get_run_async(&self, run_id: &str) -> Result<Option<String>>;
    async fn set_run_state_async(&self, run_id: &str, state_json: &str) -> Result<()>;
    async fn get_run_state_async(&self, run_id: &str) -> Result<Option<String>>;
    async fn list_runs_paginated_async(&self, filter: &RunListFilter) -> Result<PaginatedRuns>;
    async fn delete_run_async(&self, run_id: &str) -> Result<bool>;
    async fn prune_runs_async(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport>;
    async fn try_acquire_lease(
        &self,
        lease_name: &str,
        holder_id: &str,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<bool>;
    async fn upsert_manager(&self, manager: &ManagerRecord) -> Result<()>;
    async fn list_managers(&self) -> Result<Vec<ManagerRecord>>;
    async fn upsert_worker(&self, worker: &WorkerRecord) -> Result<()>;
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>>;
    async fn create_shards(&self, shards: &[RunShardRecord]) -> Result<()>;
    async fn list_run_shards(&self, run_id: &str) -> Result<Vec<RunShardRecord>>;
    async fn list_active_shards(&self) -> Result<Vec<RunShardRecord>>;
    async fn enqueue_run_with_state(&self, run_id: &str, now: DateTime<Utc>) -> Result<()>;
    async fn list_queued_runs_fifo(&self, limit: usize) -> Result<Vec<(String, u32)>>;
    async fn transition_queued_run_to_pending_with_shards(
        &self,
        run_id: &str,
        shards: &[RunShardRecord],
        now: DateTime<Utc>,
    ) -> Result<bool>;
    async fn claim_next_shard(
        &self,
        worker_id: &str,
        manager_id: &str,
        available_vus: u32,
        lease_expires_at: DateTime<Utc>,
        soft_affinity_cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>>;
    async fn renew_shard_leases(
        &self,
        worker_id: &str,
        shard_ids: &[String],
        lease_expires_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Vec<(String, bool)>>;
    async fn complete_shard(
        &self,
        shard_id: &str,
        worker_id: &str,
        status: &str,
        error_message: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>>;
    async fn complete_shard_fenced(
        &self,
        shard_id: &str,
        worker_id: &str,
        shard_epoch: u32,
        status: &str,
        error_message: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>>;
    async fn get_shard(&self, shard_id: &str) -> Result<Option<RunShardRecord>>;
    async fn list_expired_running_shards(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>>;
    async fn list_overdue_requeued_shards(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>>;
    async fn requeue_shard_for_failover(
        &self,
        shard_id: &str,
        from_worker_id: Option<&str>,
        requeue_deadline_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>>;
    async fn fail_shard(
        &self,
        shard_id: &str,
        error_message: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>>;
    async fn list_running_distributed_runs(&self) -> Result<Vec<String>>;
    async fn reap_expired_shards(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>>;
    async fn mark_stale_workers_offline(&self, offline_before: DateTime<Utc>) -> Result<usize>;
    async fn mark_manager_offline(&self, manager_id: &str, now: DateTime<Utc>) -> Result<bool>;
    async fn mark_stale_managers_offline(&self, offline_before: DateTime<Utc>) -> Result<usize>;
    async fn mark_worker_offline(&self, worker_id: &str, now: DateTime<Utc>) -> Result<bool>;
    async fn release_leases_by_holder(&self, holder_id: &str) -> Result<usize>;
    async fn release_worker_queued_shards(
        &self,
        worker_id: &str,
        now: DateTime<Utc>,
    ) -> Result<usize>;
}

/// Streaming telemetry and bounded trace persistence contract.
#[async_trait]
pub trait MetricsStore: Send + Sync {
    async fn insert_metric_bucket(&self, bucket: &MetricBucketRecord) -> Result<()>;
    async fn list_metric_buckets(&self, run_id: &str) -> Result<Vec<MetricBucketRecord>>;
    async fn insert_step_trace(&self, trace: &StepTraceRecord) -> Result<()>;
    async fn list_step_traces(&self, run_id: &str) -> Result<Vec<StepTraceRecord>>;
}

/// Run-scoped binary artifact contract (data sources, plans, future Parquet blobs).
#[async_trait]
pub trait ArtifactStore: Send + Sync {
    async fn put_run_artifact(
        &self,
        run_id: &str,
        artifact_name: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<()>;
    async fn get_run_artifact(
        &self,
        run_id: &str,
        artifact_name: &str,
    ) -> Result<Option<RunArtifactRecord>>;
    async fn list_run_artifacts(&self, run_id: &str) -> Result<Vec<RunArtifactRecord>>;
}
