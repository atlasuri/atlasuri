use super::helpers::run_async;
use super::{PaginatedRuns, RetentionPruneReport, RunListFilter, SqlStore};
use crate::engine::storage::{ControlPlaneStore, ManagerRecord, RunShardRecord, WorkerRecord};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
impl ControlPlaneStore for SqlStore {
    async fn store_run_async(&self, run_id: &str, plan_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let plan_json = plan_json.to_string();
        run_async(async move { inner.store_run_impl(&run_id, &plan_json).await }).await
    }

    async fn get_run_async(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.get_run_impl(&run_id).await }).await
    }

    async fn set_run_state_async(&self, run_id: &str, state_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let state_json = state_json.to_string();
        run_async(async move { inner.set_run_state_impl(&run_id, &state_json).await }).await
    }

    async fn get_run_state_async(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.get_run_state_impl(&run_id).await }).await
    }

    async fn list_runs_paginated_async(&self, filter: &RunListFilter) -> Result<PaginatedRuns> {
        let inner = Arc::clone(&self.inner);
        let filter = filter.clone();
        run_async(async move { inner.list_runs_paginated_impl(&filter).await }).await
    }

    async fn delete_run_async(&self, run_id: &str) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.delete_run_impl(&run_id).await }).await
    }

    async fn prune_runs_async(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.prune_runs_impl(ttl, max_runs, now).await }).await
    }

    async fn try_acquire_lease(
        &self,
        lease_name: &str,
        holder_id: &str,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let lease_name = lease_name.to_string();
        let holder_id = holder_id.to_string();
        run_async(async move {
            inner
                .try_acquire_lease_impl(&lease_name, &holder_id, ttl_secs, now)
                .await
        })
        .await
    }

    async fn upsert_manager(&self, manager: &ManagerRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let manager = manager.clone();
        run_async(async move { inner.upsert_manager_impl(&manager).await }).await
    }

    async fn list_managers(&self) -> Result<Vec<ManagerRecord>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_managers_impl().await }).await
    }

    async fn upsert_worker(&self, worker: &WorkerRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let worker = worker.clone();
        run_async(async move { inner.upsert_worker_impl(&worker).await }).await
    }

    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_workers_impl().await }).await
    }

    async fn create_shards(&self, shards: &[RunShardRecord]) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let shards = shards.to_vec();
        run_async(async move { inner.create_shards_impl(&shards).await }).await
    }

    async fn list_run_shards(&self, run_id: &str) -> Result<Vec<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.list_run_shards_impl(&run_id).await }).await
    }

    async fn list_active_shards(&self) -> Result<Vec<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_active_shards_impl().await }).await
    }

    async fn enqueue_run_with_state(&self, run_id: &str, now: DateTime<Utc>) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.enqueue_run_with_state_impl(&run_id, now).await }).await
    }

    async fn list_queued_runs_fifo(&self, limit: usize) -> Result<Vec<(String, u32)>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_queued_runs_fifo_impl(limit).await }).await
    }

    async fn transition_queued_run_to_pending_with_shards(
        &self,
        run_id: &str,
        shards: &[RunShardRecord],
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let shards = shards.to_vec();
        run_async(async move {
            inner
                .transition_queued_run_to_pending_with_shards_impl(&run_id, &shards, now)
                .await
        })
        .await
    }

    async fn claim_next_shard(
        &self,
        worker_id: &str,
        manager_id: &str,
        available_vus: u32,
        lease_expires_at: DateTime<Utc>,
        soft_affinity_cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let worker_id = worker_id.to_string();
        let manager_id = manager_id.to_string();
        run_async(async move {
            inner
                .claim_next_shard_impl(
                    &worker_id,
                    &manager_id,
                    available_vus,
                    lease_expires_at,
                    soft_affinity_cutoff,
                    now,
                )
                .await
        })
        .await
    }

    async fn renew_shard_leases(
        &self,
        worker_id: &str,
        shard_ids: &[String],
        lease_expires_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Vec<(String, bool)>> {
        let inner = Arc::clone(&self.inner);
        let worker_id = worker_id.to_string();
        let shard_ids = shard_ids.to_vec();
        run_async(async move {
            inner
                .renew_shard_leases_impl(&worker_id, &shard_ids, lease_expires_at, now)
                .await
        })
        .await
    }

    async fn complete_shard(
        &self,
        shard_id: &str,
        worker_id: &str,
        status: &str,
        error_message: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let shard_id = shard_id.to_string();
        let worker_id = worker_id.to_string();
        let status = status.to_string();
        let error_message = error_message.map(str::to_string);
        run_async(async move {
            inner
                .complete_shard_impl(
                    &shard_id,
                    &worker_id,
                    &status,
                    error_message.as_deref(),
                    now,
                )
                .await
        })
        .await
    }

    async fn complete_shard_fenced(
        &self,
        shard_id: &str,
        worker_id: &str,
        shard_epoch: u32,
        status: &str,
        error_message: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let shard_id = shard_id.to_string();
        let worker_id = worker_id.to_string();
        let status = status.to_string();
        let error_message = error_message.map(str::to_string);
        run_async(async move {
            inner
                .complete_shard_fenced_impl(
                    &shard_id,
                    &worker_id,
                    shard_epoch,
                    &status,
                    error_message.as_deref(),
                    now,
                )
                .await
        })
        .await
    }

    async fn get_shard(&self, shard_id: &str) -> Result<Option<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let shard_id = shard_id.to_string();
        run_async(async move { inner.get_shard_impl(&shard_id).await }).await
    }

    async fn list_expired_running_shards(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_expired_running_shards_impl(now).await }).await
    }

    async fn list_overdue_requeued_shards(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_overdue_requeued_shards_impl(now).await }).await
    }

    async fn requeue_shard_for_failover(
        &self,
        shard_id: &str,
        from_worker_id: Option<&str>,
        requeue_deadline_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let shard_id = shard_id.to_string();
        let from_worker_id = from_worker_id.map(str::to_string);
        run_async(async move {
            inner
                .requeue_shard_for_failover_impl(
                    &shard_id,
                    from_worker_id.as_deref(),
                    requeue_deadline_at,
                    now,
                )
                .await
        })
        .await
    }

    async fn fail_shard(
        &self,
        shard_id: &str,
        error_message: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        let shard_id = shard_id.to_string();
        let error_message = error_message.to_string();
        run_async(async move { inner.fail_shard_impl(&shard_id, &error_message, now).await }).await
    }

    async fn list_running_distributed_runs(&self) -> Result<Vec<String>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_running_distributed_runs_impl().await }).await
    }

    async fn reap_expired_shards(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.reap_expired_shards_impl(now).await }).await
    }

    async fn mark_stale_workers_offline(&self, offline_before: DateTime<Utc>) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.mark_stale_workers_offline_impl(offline_before).await }).await
    }

    async fn mark_manager_offline(&self, manager_id: &str, now: DateTime<Utc>) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let manager_id = manager_id.to_string();
        run_async(async move { inner.mark_manager_offline_impl(&manager_id, now).await }).await
    }

    async fn mark_stale_managers_offline(&self, offline_before: DateTime<Utc>) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.mark_stale_managers_offline_impl(offline_before).await }).await
    }

    async fn mark_worker_offline(&self, worker_id: &str, now: DateTime<Utc>) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let worker_id = worker_id.to_string();
        run_async(async move { inner.mark_worker_offline_impl(&worker_id, now).await }).await
    }

    async fn release_leases_by_holder(&self, holder_id: &str) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        let holder_id = holder_id.to_string();
        run_async(async move { inner.release_leases_by_holder_impl(&holder_id).await }).await
    }

    async fn release_worker_queued_shards(
        &self,
        worker_id: &str,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        let worker_id = worker_id.to_string();
        run_async(async move {
            inner
                .release_worker_queued_shards_impl(&worker_id, now)
                .await
        })
        .await
    }
}
