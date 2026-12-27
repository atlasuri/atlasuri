use super::helpers::{fmt_ts, gzip_compress, gzip_decompress, parse_ts, run_async};
use super::{MAX_ARTIFACT_UNCOMPRESSED_BYTES, SqlBackend, SqlStore, SqlStoreInner};
use crate::engine::storage::{
    ArtifactStore, MetricBucketRecord, MetricsStore, RunArtifactRecord, StepTraceRecord,
};
use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::Row;
use std::sync::Arc;

impl SqlStore {
    /// Inserts an interval live telemetry snapshot row for `run_id` (`ON DELETE CASCADE` under global retention).
    pub async fn insert_live_snapshot(
        &self,
        run_id: &str,
        captured_at: DateTime<Utc>,
        interval_label: &str,
        summary_json: &str,
    ) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let interval_label = interval_label.to_string();
        let summary_json = summary_json.to_string();
        run_async(async move {
            inner
                .insert_live_snapshot_impl(&run_id, captured_at, &interval_label, &summary_json)
                .await
        })
        .await
    }

    /// Lists recent live telemetry snapshots for `run_id` ordered newest-first.
    pub async fn list_live_snapshots(
        &self,
        run_id: &str,
        limit: usize,
    ) -> Result<Vec<(DateTime<Utc>, String, String)>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.list_live_snapshots_impl(&run_id, limit).await }).await
    }

    /// Updates `runs.summary_json` only if the run is currently in an active state.
    pub async fn set_live_summary_if_active(
        &self,
        run_id: &str,
        summary_json: &str,
    ) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let summary_json = summary_json.to_string();
        run_async(async move {
            inner
                .set_live_summary_if_active_impl(&run_id, &summary_json)
                .await
        })
        .await
    }

    /// Lists run IDs currently in an active state (`Submitted`, `Compiling`, `Pending`, `Queued`, `Running`).
    pub async fn list_active_run_ids_async(&self) -> Result<Vec<String>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.list_active_run_ids_impl().await }).await
    }

}

impl SqlStoreInner {
    pub(super) async fn insert_metric_bucket_impl(&self, b: &MetricBucketRecord) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO run_metric_buckets (
                        run_id, shard_id, worker_id, bucket_start, step_name, protocol,
                        passed_count, failed_count, unrecovered_failures, min_latency_ms,
                        max_latency_ms, sum_latency_ms, histogram_bytes, custom_metrics_json,
                        vu_stats_json, shard_epoch
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                    "#,
                )
                .bind(&b.run_id)
                .bind(&b.shard_id)
                .bind(&b.worker_id)
                .bind(fmt_ts(b.bucket_start))
                .bind(&b.step_name)
                .bind(&b.protocol)
                .bind(i64::try_from(b.passed_count).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.failed_count).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.unrecovered_failures).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.min_latency_ms).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.max_latency_ms).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.sum_latency_ms).unwrap_or(i64::MAX))
                .bind(&b.histogram_bytes)
                .bind(&b.custom_metrics_json)
                .bind(&b.vu_stats_json)
                .bind(i64::from(b.shard_epoch.max(1)))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO run_metric_buckets (
                        run_id, shard_id, worker_id, bucket_start, step_name, protocol,
                        passed_count, failed_count, unrecovered_failures, min_latency_ms,
                        max_latency_ms, sum_latency_ms, histogram_bytes, custom_metrics_json,
                        vu_stats_json, shard_epoch
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
                    "#,
                )
                .bind(&b.run_id)
                .bind(&b.shard_id)
                .bind(&b.worker_id)
                .bind(b.bucket_start)
                .bind(&b.step_name)
                .bind(&b.protocol)
                .bind(i64::try_from(b.passed_count).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.failed_count).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.unrecovered_failures).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.min_latency_ms).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.max_latency_ms).unwrap_or(i64::MAX))
                .bind(i64::try_from(b.sum_latency_ms).unwrap_or(i64::MAX))
                .bind(&b.histogram_bytes)
                .bind(&b.custom_metrics_json)
                .bind(&b.vu_stats_json)
                .bind(i32::try_from(b.shard_epoch.max(1)).unwrap_or(1))
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_metric_buckets_impl(&self, run_id: &str) -> Result<Vec<MetricBucketRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, shard_id, worker_id, bucket_start, step_name, protocol,
                           passed_count, failed_count, unrecovered_failures, min_latency_ms,
                           max_latency_ms, sum_latency_ms, histogram_bytes, custom_metrics_json,
                           vu_stats_json, shard_epoch
                    FROM run_metric_buckets WHERE run_id = ?1 ORDER BY bucket_start ASC, id ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(MetricBucketRecord {
                        run_id: r.get("run_id"),
                        shard_id: r.get("shard_id"),
                        worker_id: r.get("worker_id"),
                        bucket_start: parse_ts(&r.get::<String, _>("bucket_start"))?,
                        step_name: r.get("step_name"),
                        protocol: r.get("protocol"),
                        passed_count: u64::try_from(r.get::<i64, _>("passed_count")).unwrap_or(0),
                        failed_count: u64::try_from(r.get::<i64, _>("failed_count")).unwrap_or(0),
                        unrecovered_failures: u64::try_from(
                            r.get::<i64, _>("unrecovered_failures"),
                        )
                        .unwrap_or(0),
                        min_latency_ms: u64::try_from(r.get::<i64, _>("min_latency_ms"))
                            .unwrap_or(0),
                        max_latency_ms: u64::try_from(r.get::<i64, _>("max_latency_ms"))
                            .unwrap_or(0),
                        sum_latency_ms: u64::try_from(r.get::<i64, _>("sum_latency_ms"))
                            .unwrap_or(0),
                        histogram_bytes: r.get("histogram_bytes"),
                        custom_metrics_json: r.get("custom_metrics_json"),
                        vu_stats_json: r.get("vu_stats_json"),
                        shard_epoch: u32::try_from(r.get::<i64, _>("shard_epoch")).unwrap_or(1),
                    });
                }
                Ok(out)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, shard_id, worker_id, bucket_start, step_name, protocol,
                           passed_count, failed_count, unrecovered_failures, min_latency_ms,
                           max_latency_ms, sum_latency_ms, histogram_bytes, custom_metrics_json,
                           vu_stats_json, shard_epoch
                    FROM run_metric_buckets WHERE run_id = $1 ORDER BY bucket_start ASC, id ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| MetricBucketRecord {
                        run_id: r.get("run_id"),
                        shard_id: r.get("shard_id"),
                        worker_id: r.get("worker_id"),
                        bucket_start: r.get("bucket_start"),
                        step_name: r.get("step_name"),
                        protocol: r.get("protocol"),
                        passed_count: u64::try_from(r.get::<i64, _>("passed_count")).unwrap_or(0),
                        failed_count: u64::try_from(r.get::<i64, _>("failed_count")).unwrap_or(0),
                        unrecovered_failures: u64::try_from(
                            r.get::<i64, _>("unrecovered_failures"),
                        )
                        .unwrap_or(0),
                        min_latency_ms: u64::try_from(r.get::<i64, _>("min_latency_ms"))
                            .unwrap_or(0),
                        max_latency_ms: u64::try_from(r.get::<i64, _>("max_latency_ms"))
                            .unwrap_or(0),
                        sum_latency_ms: u64::try_from(r.get::<i64, _>("sum_latency_ms"))
                            .unwrap_or(0),
                        histogram_bytes: r.get("histogram_bytes"),
                        custom_metrics_json: r.get("custom_metrics_json"),
                        vu_stats_json: r.get("vu_stats_json"),
                        shard_epoch: u32::try_from(r.get::<i32, _>("shard_epoch")).unwrap_or(1),
                    })
                    .collect())
            }
        }
    }

    pub(super) async fn insert_step_trace_impl(&self, t: &StepTraceRecord) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO step_traces (
                        run_id, trace_key, vu_id, iteration, task_id, step_name,
                        retry_attempt, status, latency_ms, executed_at, result_json,
                        shard_id, shard_epoch
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                    ON CONFLICT (run_id, trace_key) DO UPDATE SET
                        vu_id = excluded.vu_id,
                        iteration = excluded.iteration,
                        task_id = excluded.task_id,
                        step_name = excluded.step_name,
                        retry_attempt = excluded.retry_attempt,
                        status = excluded.status,
                        latency_ms = excluded.latency_ms,
                        executed_at = excluded.executed_at,
                        result_json = excluded.result_json,
                        shard_id = excluded.shard_id,
                        shard_epoch = excluded.shard_epoch
                    WHERE excluded.shard_epoch >= step_traces.shard_epoch
                    "#,
                )
                .bind(&t.run_id)
                .bind(&t.trace_key)
                .bind(i64::from(t.vu_id))
                .bind(i64::try_from(t.iteration).unwrap_or(i64::MAX))
                .bind(&t.task_id)
                .bind(&t.step_name)
                .bind(i64::from(t.retry_attempt))
                .bind(&t.status)
                .bind(i64::try_from(t.latency_ms).unwrap_or(i64::MAX))
                .bind(fmt_ts(t.executed_at))
                .bind(&t.result_json)
                .bind(&t.shard_id)
                .bind(i64::from(t.shard_epoch.max(1)))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO step_traces (
                        run_id, trace_key, vu_id, iteration, task_id, step_name,
                        retry_attempt, status, latency_ms, executed_at, result_json,
                        shard_id, shard_epoch
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT (run_id, trace_key) DO UPDATE SET
                        vu_id = EXCLUDED.vu_id,
                        iteration = EXCLUDED.iteration,
                        task_id = EXCLUDED.task_id,
                        step_name = EXCLUDED.step_name,
                        retry_attempt = EXCLUDED.retry_attempt,
                        status = EXCLUDED.status,
                        latency_ms = EXCLUDED.latency_ms,
                        executed_at = EXCLUDED.executed_at,
                        result_json = EXCLUDED.result_json,
                        shard_id = EXCLUDED.shard_id,
                        shard_epoch = EXCLUDED.shard_epoch
                    WHERE EXCLUDED.shard_epoch >= step_traces.shard_epoch
                    "#,
                )
                .bind(&t.run_id)
                .bind(&t.trace_key)
                .bind(i32::try_from(t.vu_id).unwrap_or(i32::MAX))
                .bind(i64::try_from(t.iteration).unwrap_or(i64::MAX))
                .bind(&t.task_id)
                .bind(&t.step_name)
                .bind(i32::try_from(t.retry_attempt).unwrap_or(i32::MAX))
                .bind(&t.status)
                .bind(i64::try_from(t.latency_ms).unwrap_or(i64::MAX))
                .bind(t.executed_at)
                .bind(&t.result_json)
                .bind(&t.shard_id)
                .bind(i32::try_from(t.shard_epoch.max(1)).unwrap_or(1))
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_step_traces_impl(&self, run_id: &str) -> Result<Vec<StepTraceRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, trace_key, vu_id, iteration, task_id, step_name,
                           retry_attempt, status, latency_ms, executed_at, result_json,
                           shard_id, shard_epoch
                    FROM step_traces WHERE run_id = ?1 ORDER BY id ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(StepTraceRecord {
                        run_id: r.get("run_id"),
                        trace_key: r.get("trace_key"),
                        vu_id: u32::try_from(r.get::<i64, _>("vu_id")).unwrap_or(0),
                        iteration: u64::try_from(r.get::<i64, _>("iteration")).unwrap_or(0),
                        task_id: r.get("task_id"),
                        step_name: r.get("step_name"),
                        retry_attempt: u32::try_from(r.get::<i64, _>("retry_attempt")).unwrap_or(1),
                        status: r.get("status"),
                        latency_ms: u64::try_from(r.get::<i64, _>("latency_ms")).unwrap_or(0),
                        executed_at: parse_ts(&r.get::<String, _>("executed_at"))?,
                        result_json: r.get("result_json"),
                        shard_id: r.get("shard_id"),
                        shard_epoch: u32::try_from(r.get::<i64, _>("shard_epoch")).unwrap_or(1),
                    });
                }
                Ok(out)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, trace_key, vu_id, iteration, task_id, step_name,
                           retry_attempt, status, latency_ms, executed_at, result_json,
                           shard_id, shard_epoch
                    FROM step_traces WHERE run_id = $1 ORDER BY id ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| StepTraceRecord {
                        run_id: r.get("run_id"),
                        trace_key: r.get("trace_key"),
                        vu_id: u32::try_from(r.get::<i32, _>("vu_id")).unwrap_or(0),
                        iteration: u64::try_from(r.get::<i64, _>("iteration")).unwrap_or(0),
                        task_id: r.get("task_id"),
                        step_name: r.get("step_name"),
                        retry_attempt: u32::try_from(r.get::<i32, _>("retry_attempt")).unwrap_or(1),
                        status: r.get("status"),
                        latency_ms: u64::try_from(r.get::<i64, _>("latency_ms")).unwrap_or(0),
                        executed_at: r.get("executed_at"),
                        result_json: r.get("result_json"),
                        shard_id: r.get("shard_id"),
                        shard_epoch: u32::try_from(r.get::<i32, _>("shard_epoch")).unwrap_or(1),
                    })
                    .collect())
            }
        }
    }

    pub(super) async fn put_run_artifact_impl(
        &self,
        run_id: &str,
        artifact_name: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<()> {
        if bytes.len() > MAX_ARTIFACT_UNCOMPRESSED_BYTES {
            bail!(
                "Run artifact '{}' exceeds {} MiB uncompressed limit ({} bytes)",
                artifact_name,
                MAX_ARTIFACT_UNCOMPRESSED_BYTES / (1024 * 1024),
                bytes.len()
            );
        }
        self.ensure_run_stub(run_id).await?;
        let compressed = gzip_compress(bytes)?;
        let uncompressed_size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        let now = Utc::now();

        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO run_artifacts (
                        run_id, artifact_name, content_type, compressed_bytes, uncompressed_size, created_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                    ON CONFLICT (run_id, artifact_name) DO UPDATE SET
                        content_type = excluded.content_type,
                        compressed_bytes = excluded.compressed_bytes,
                        uncompressed_size = excluded.uncompressed_size
                    "#,
                )
                .bind(run_id)
                .bind(artifact_name)
                .bind(content_type)
                .bind(compressed)
                .bind(uncompressed_size)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO run_artifacts (
                        run_id, artifact_name, content_type, compressed_bytes, uncompressed_size, created_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (run_id, artifact_name) DO UPDATE SET
                        content_type = EXCLUDED.content_type,
                        compressed_bytes = EXCLUDED.compressed_bytes,
                        uncompressed_size = EXCLUDED.uncompressed_size
                    "#,
                )
                .bind(run_id)
                .bind(artifact_name)
                .bind(content_type)
                .bind(compressed)
                .bind(uncompressed_size)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_run_artifact_impl(
        &self,
        run_id: &str,
        artifact_name: &str,
    ) -> Result<Option<RunArtifactRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, artifact_name, content_type, compressed_bytes, uncompressed_size
                    FROM run_artifacts WHERE run_id = ?1 AND artifact_name = ?2
                    "#,
                )
                .bind(run_id)
                .bind(artifact_name)
                .fetch_optional(pool)
                .await?;
                let Some(r) = row else {
                    return Ok(None);
                };
                let compressed: Vec<u8> = r.get("compressed_bytes");
                let bytes = gzip_decompress(&compressed)?;
                Ok(Some(RunArtifactRecord {
                    run_id: r.get("run_id"),
                    artifact_name: r.get("artifact_name"),
                    content_type: r.get("content_type"),
                    bytes,
                    uncompressed_size: usize::try_from(r.get::<i64, _>("uncompressed_size"))
                        .unwrap_or(0),
                }))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, artifact_name, content_type, compressed_bytes, uncompressed_size
                    FROM run_artifacts WHERE run_id = $1 AND artifact_name = $2
                    "#,
                )
                .bind(run_id)
                .bind(artifact_name)
                .fetch_optional(pool)
                .await?;
                let Some(r) = row else {
                    return Ok(None);
                };
                let compressed: Vec<u8> = r.get("compressed_bytes");
                let bytes = gzip_decompress(&compressed)?;
                Ok(Some(RunArtifactRecord {
                    run_id: r.get("run_id"),
                    artifact_name: r.get("artifact_name"),
                    content_type: r.get("content_type"),
                    bytes,
                    uncompressed_size: usize::try_from(r.get::<i64, _>("uncompressed_size"))
                        .unwrap_or(0),
                }))
            }
        }
    }

    pub(super) async fn list_run_artifacts_impl(&self, run_id: &str) -> Result<Vec<RunArtifactRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, artifact_name, content_type, compressed_bytes, uncompressed_size
                    FROM run_artifacts WHERE run_id = ?1 ORDER BY artifact_name ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let compressed: Vec<u8> = r.get("compressed_bytes");
                    out.push(RunArtifactRecord {
                        run_id: r.get("run_id"),
                        artifact_name: r.get("artifact_name"),
                        content_type: r.get("content_type"),
                        bytes: gzip_decompress(&compressed)?,
                        uncompressed_size: usize::try_from(r.get::<i64, _>("uncompressed_size"))
                            .unwrap_or(0),
                    });
                }
                Ok(out)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, artifact_name, content_type, compressed_bytes, uncompressed_size
                    FROM run_artifacts WHERE run_id = $1 ORDER BY artifact_name ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let compressed: Vec<u8> = r.get("compressed_bytes");
                    out.push(RunArtifactRecord {
                        run_id: r.get("run_id"),
                        artifact_name: r.get("artifact_name"),
                        content_type: r.get("content_type"),
                        bytes: gzip_decompress(&compressed)?,
                        uncompressed_size: usize::try_from(r.get::<i64, _>("uncompressed_size"))
                            .unwrap_or(0),
                    });
                }
                Ok(out)
            }
        }
    }

    pub(super) async fn insert_live_snapshot_impl(
        &self,
        run_id: &str,
        captured_at: DateTime<Utc>,
        interval_label: &str,
        summary_json: &str,
    ) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO run_live_snapshots (run_id, captured_at, interval_label, summary_json)
                    VALUES (?1, ?2, ?3, ?4)
                    "#,
                )
                .bind(run_id)
                .bind(fmt_ts(captured_at))
                .bind(interval_label)
                .bind(summary_json)
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO run_live_snapshots (run_id, captured_at, interval_label, summary_json)
                    VALUES ($1, $2, $3, $4)
                    "#,
                )
                .bind(run_id)
                .bind(captured_at)
                .bind(interval_label)
                .bind(summary_json)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_live_snapshots_impl(
        &self,
        run_id: &str,
        limit: usize,
    ) -> Result<Vec<(DateTime<Utc>, String, String)>> {
        let lim = i64::try_from(limit.max(1)).unwrap_or(100);
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT captured_at, interval_label, summary_json
                    FROM run_live_snapshots
                    WHERE run_id = ?1
                    ORDER BY captured_at DESC, id DESC
                    LIMIT ?2
                    "#,
                )
                .bind(run_id)
                .bind(lim)
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let ts = parse_ts(&r.get::<String, _>("captured_at"))?;
                    out.push((ts, r.get("interval_label"), r.get("summary_json")));
                }
                Ok(out)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT captured_at, interval_label, summary_json
                    FROM run_live_snapshots
                    WHERE run_id = $1
                    ORDER BY captured_at DESC, id DESC
                    LIMIT $2
                    "#,
                )
                .bind(run_id)
                .bind(lim)
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    let ts: DateTime<Utc> = r.get("captured_at");
                    out.push((ts, r.get("interval_label"), r.get("summary_json")));
                }
                Ok(out)
            }
        }
    }

    pub(super) async fn set_live_summary_if_active_impl(
        &self,
        run_id: &str,
        summary_json: &str,
    ) -> Result<bool> {
        let now = Utc::now();
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let res = sqlx::query(
                    r#"
                    UPDATE runs
                    SET summary_json = ?2, updated_at = ?3
                    WHERE run_id = ?1
                      AND lower(state) IN ('submitted', 'compiling', 'pending', 'queued', 'running')
                    "#,
                )
                .bind(run_id)
                .bind(summary_json)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
                Ok(res.rows_affected() > 0)
            }
            SqlBackend::Postgres(pool) => {
                let res = sqlx::query(
                    r#"
                    UPDATE runs
                    SET summary_json = $2, updated_at = $3
                    WHERE run_id = $1
                      AND lower(state) IN ('submitted', 'compiling', 'pending', 'queued', 'running')
                    "#,
                )
                .bind(run_id)
                .bind(summary_json)
                .bind(now)
                .execute(pool)
                .await?;
                Ok(res.rows_affected() > 0)
            }
        }
    }

    pub(super) async fn list_active_run_ids_impl(&self) -> Result<Vec<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id
                    FROM runs
                    WHERE lower(state) IN ('submitted', 'compiling', 'pending', 'queued', 'running')
                    ORDER BY COALESCE(started_at, submitted_at, '') DESC, run_id DESC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows.into_iter().map(|r| r.get("run_id")).collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id
                    FROM runs
                    WHERE lower(state) IN ('submitted', 'compiling', 'pending', 'queued', 'running')
                    ORDER BY COALESCE(started_at, submitted_at) DESC NULLS LAST, run_id DESC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows.into_iter().map(|r| r.get("run_id")).collect())
            }
        }
    }

}

#[async_trait]
impl MetricsStore for SqlStore {
    async fn insert_metric_bucket(&self, bucket: &MetricBucketRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let bucket = bucket.clone();
        run_async(async move { inner.insert_metric_bucket_impl(&bucket).await }).await
    }

    async fn list_metric_buckets(&self, run_id: &str) -> Result<Vec<MetricBucketRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.list_metric_buckets_impl(&run_id).await }).await
    }

    async fn insert_step_trace(&self, trace: &StepTraceRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let trace = trace.clone();
        run_async(async move { inner.insert_step_trace_impl(&trace).await }).await
    }

    async fn list_step_traces(&self, run_id: &str) -> Result<Vec<StepTraceRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.list_step_traces_impl(&run_id).await }).await
    }
}

#[async_trait]
impl ArtifactStore for SqlStore {
    async fn put_run_artifact(
        &self,
        run_id: &str,
        artifact_name: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let artifact_name = artifact_name.to_string();
        let content_type = content_type.to_string();
        let bytes = bytes.to_vec();
        run_async(async move {
            inner
                .put_run_artifact_impl(&run_id, &artifact_name, &content_type, &bytes)
                .await
        })
        .await
    }

    async fn get_run_artifact(
        &self,
        run_id: &str,
        artifact_name: &str,
    ) -> Result<Option<RunArtifactRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let artifact_name = artifact_name.to_string();
        run_async(async move { inner.get_run_artifact_impl(&run_id, &artifact_name).await }).await
    }

    async fn list_run_artifacts(&self, run_id: &str) -> Result<Vec<RunArtifactRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.list_run_artifacts_impl(&run_id).await }).await
    }
}

