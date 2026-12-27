use super::helpers::{fmt_ts, parse_opt_ts, parse_ts};
use super::{SqlBackend, SqlStoreInner};
use crate::engine::storage::RunShardRecord;
use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;

impl SqlStoreInner {
    pub(super) async fn create_shards_impl(&self, shards: &[RunShardRecord]) -> Result<()> {
        if shards.is_empty() {
            return Ok(());
        }
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                for s in shards {
                    insert_shard_sqlite(&mut tx, s).await?;
                }
                tx.commit().await?;
            }
            SqlBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                for s in shards {
                    insert_shard_postgres(&mut tx, s).await?;
                }
                tx.commit().await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_run_shards_impl(&self, run_id: &str) -> Result<Vec<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards WHERE run_id = ?1 ORDER BY shard_index ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                rows.iter().map(shard_from_sqlite_row).collect()
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards WHERE run_id = $1 ORDER BY shard_index ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows.iter().map(shard_from_postgres_row).collect())
            }
        }
    }

    pub(super) async fn list_active_shards_impl(&self) -> Result<Vec<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards
                    WHERE status IN ('Queued', 'Claimed', 'Running')
                    ORDER BY created_at ASC, shard_index ASC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                rows.iter().map(shard_from_sqlite_row).collect()
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards
                    WHERE status IN ('Queued', 'Claimed', 'Running')
                    ORDER BY created_at ASC, shard_index ASC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows.iter().map(shard_from_postgres_row).collect())
            }
        }
    }

    pub(super) async fn enqueue_run_with_state_impl(&self, run_id: &str, now: DateTime<Utc>) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET state = 'Queued',
                        state_json = '"Queued"',
                        queued_at = ?1,
                        updated_at = ?2
                    WHERE run_id = ?3
                    "#,
                )
                .bind(fmt_ts(now))
                .bind(fmt_ts(now))
                .bind(run_id)
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET state = 'Queued',
                        state_json = '"Queued"',
                        queued_at = $1,
                        updated_at = $2
                    WHERE run_id = $3
                    "#,
                )
                .bind(now)
                .bind(now)
                .bind(run_id)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_queued_runs_fifo_impl(&self, limit: usize) -> Result<Vec<(String, u32)>> {
        let clamped_limit = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, virtual_users
                    FROM runs
                    WHERE state = 'Queued'
                    ORDER BY COALESCE(queued_at, submitted_at, '') ASC, run_id ASC
                    LIMIT ?1
                    "#,
                )
                .bind(clamped_limit)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| {
                        let vus = u32::try_from(r.get::<i64, _>("virtual_users")).unwrap_or(1);
                        (r.get::<String, _>("run_id"), vus.max(1))
                    })
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, virtual_users
                    FROM runs
                    WHERE state = 'Queued'
                    ORDER BY COALESCE(queued_at, submitted_at) ASC NULLS LAST, run_id ASC
                    LIMIT $1
                    "#,
                )
                .bind(clamped_limit)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| {
                        let vus = u32::try_from(r.get::<i32, _>("virtual_users")).unwrap_or(1);
                        (r.get::<String, _>("run_id"), vus.max(1))
                    })
                    .collect())
            }
        }
    }

    pub(super) async fn transition_queued_run_to_pending_with_shards_impl(
        &self,
        run_id: &str,
        shards: &[RunShardRecord],
        now: DateTime<Utc>,
    ) -> Result<bool> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let mut conn = pool.acquire().await?;
                sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;
                let res: Result<bool> = async {
                    let upd = sqlx::query(
                        r#"
                        UPDATE runs
                        SET state = 'Pending',
                            state_json = '"Pending"',
                            started_at = COALESCE(started_at, ?1),
                            updated_at = ?2
                        WHERE run_id = ?3 AND state = 'Queued'
                        "#,
                    )
                    .bind(fmt_ts(now))
                    .bind(fmt_ts(now))
                    .bind(run_id)
                    .execute(&mut *conn)
                    .await?;
                    if upd.rows_affected() == 0 {
                        return Ok(false);
                    }
                    for s in shards {
                        insert_shard_sqlite(&mut conn, s).await?;
                    }
                    Ok(true)
                }
                .await;
                match res {
                    Ok(true) => {
                        sqlx::query("COMMIT").execute(&mut *conn).await?;
                        Ok(true)
                    }
                    Ok(false) => {
                        let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                        Ok(false)
                    }
                    Err(e) => {
                        let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                        Err(e)
                    }
                }
            }
            SqlBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let upd = sqlx::query(
                    r#"
                    UPDATE runs
                    SET state = 'Pending',
                        state_json = '"Pending"',
                        started_at = COALESCE(started_at, $1),
                        updated_at = $2
                    WHERE run_id = $3 AND state = 'Queued'
                    "#,
                )
                .bind(now)
                .bind(now)
                .bind(run_id)
                .execute(&mut *tx)
                .await?;
                if upd.rows_affected() == 0 {
                    tx.rollback().await?;
                    return Ok(false);
                }
                for s in shards {
                    insert_shard_postgres(&mut tx, s).await?;
                }
                tx.commit().await?;
                Ok(true)
            }
        }
    }

    pub(super) async fn claim_next_shard_impl(
        &self,
        worker_id: &str,
        manager_id: &str,
        available_vus: u32,
        lease_expires_at: DateTime<Utc>,
        soft_affinity_cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let mut conn = pool.acquire().await?;
                sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;
                let res: Result<Option<RunShardRecord>> = async {
                    let candidate = sqlx::query(
                        r#"
                        SELECT s.shard_id, s.run_id
                        FROM run_shards s
                        JOIN runs r ON r.run_id = s.run_id
                        WHERE s.status = 'Queued'
                          AND (s.vu_end - s.vu_start) <= ?1
                          AND r.state NOT IN ('Cancelled', 'Failed')
                          AND (s.target_worker_id = ?2 OR s.target_worker_id IS NULL OR s.created_at <= ?3)
                        ORDER BY CASE WHEN s.target_worker_id = ?2 THEN 0 ELSE 1 END ASC,
                                 s.created_at ASC,
                                 s.shard_index ASC
                        LIMIT 1
                        "#,
                    )
                    .bind(i64::from(available_vus))
                    .bind(worker_id)
                    .bind(fmt_ts(soft_affinity_cutoff))
                    .fetch_optional(&mut *conn)
                    .await?;
                    let Some(row) = candidate else {
                        return Ok(None);
                    };
                    let shard_id: String = row.get("shard_id");
                    let run_id: String = row.get("run_id");
                    let updated_row = sqlx::query(
                        r#"
                        UPDATE run_shards
                        SET status = 'Claimed',
                            worker_id = ?1,
                            manager_id = ?2,
                            lease_expires_at = ?3,
                            requeue_deadline_at = NULL,
                            started_at = COALESCE(started_at, ?4),
                            updated_at = ?5
                        WHERE shard_id = ?6
                        RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                                  status, target_worker_id, worker_id, manager_id, lease_expires_at,
                                  error_message, created_at, started_at, completed_at, updated_at,
                                  shard_epoch, reassignment_count, reassigned_from_worker_id,
                                  requeue_deadline_at, is_elastic
                        "#,
                    )
                    .bind(worker_id)
                    .bind(manager_id)
                    .bind(fmt_ts(lease_expires_at))
                    .bind(fmt_ts(now))
                    .bind(fmt_ts(now))
                    .bind(&shard_id)
                    .fetch_one(&mut *conn)
                    .await?;
                    sqlx::query(
                        r#"
                        UPDATE runs
                        SET state = 'Running',
                            state_json = '"Running"',
                            started_at = COALESCE(started_at, ?1),
                            updated_at = ?2
                        WHERE run_id = ?3 AND state IN ('Pending', 'Queued', 'Submitted')
                        "#,
                    )
                    .bind(fmt_ts(now))
                    .bind(fmt_ts(now))
                    .bind(&run_id)
                    .execute(&mut *conn)
                    .await?;
                    Ok(Some(shard_from_sqlite_row(&updated_row)?))
                }
                .await;
                match res {
                    Ok(val) => {
                        sqlx::query("COMMIT").execute(&mut *conn).await?;
                        Ok(val)
                    }
                    Err(e) => {
                        let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                        Err(e)
                    }
                }
            }
            SqlBackend::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let candidate = sqlx::query(
                    r#"
                    SELECT s.shard_id, s.run_id
                    FROM run_shards s
                    JOIN runs r ON r.run_id = s.run_id
                    WHERE s.status = 'Queued'
                      AND (s.vu_end - s.vu_start) <= $1
                      AND r.state NOT IN ('Cancelled', 'Failed')
                      AND (s.target_worker_id = $2 OR s.target_worker_id IS NULL OR s.created_at <= $3)
                    ORDER BY CASE WHEN s.target_worker_id = $2 THEN 0 ELSE 1 END ASC,
                             s.created_at ASC,
                             s.shard_index ASC
                    LIMIT 1
                    FOR UPDATE OF s SKIP LOCKED
                    "#,
                )
                .bind(i32::try_from(available_vus).unwrap_or(i32::MAX))
                .bind(worker_id)
                .bind(soft_affinity_cutoff)
                .fetch_optional(&mut *tx)
                .await?;
                let Some(row) = candidate else {
                    tx.rollback().await?;
                    return Ok(None);
                };
                let shard_id: String = row.get("shard_id");
                let run_id: String = row.get("run_id");
                let updated_row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Claimed',
                        worker_id = $1,
                        manager_id = $2,
                        lease_expires_at = $3,
                        requeue_deadline_at = NULL,
                        started_at = COALESCE(started_at, $4),
                        updated_at = $5
                    WHERE shard_id = $6
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(worker_id)
                .bind(manager_id)
                .bind(lease_expires_at)
                .bind(now)
                .bind(now)
                .bind(&shard_id)
                .fetch_one(&mut *tx)
                .await?;
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET state = 'Running',
                        state_json = '"Running"',
                        started_at = COALESCE(started_at, $1),
                        updated_at = $2
                    WHERE run_id = $3 AND state IN ('Pending', 'Queued', 'Submitted')
                    "#,
                )
                .bind(now)
                .bind(now)
                .bind(&run_id)
                .execute(&mut *tx)
                .await?;
                let shard = shard_from_postgres_row(&updated_row);
                tx.commit().await?;
                Ok(Some(shard))
            }
        }
    }

    pub(super) async fn renew_shard_leases_impl(
        &self,
        worker_id: &str,
        shard_ids: &[String],
        lease_expires_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Vec<(String, bool)>> {
        if shard_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut decisions = Vec::with_capacity(shard_ids.len());
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                for shard_id in shard_ids {
                    let row = sqlx::query(
                        r#"
                        SELECT s.status, s.worker_id, r.state
                        FROM run_shards s
                        JOIN runs r ON r.run_id = s.run_id
                        WHERE s.shard_id = ?1
                        "#,
                    )
                    .bind(shard_id)
                    .fetch_optional(pool)
                    .await?;
                    let should_cancel = match row {
                        Some(r) => {
                            let st: String = r.get("status");
                            let owner: Option<String> = r.get("worker_id");
                            let run_state: String = r.get("state");
                            owner.as_deref() != Some(worker_id)
                                || !matches!(st.as_str(), "Claimed" | "Running")
                                || matches!(run_state.as_str(), "Cancelled" | "Failed")
                        }
                        None => true,
                    };
                    if !should_cancel {
                        sqlx::query(
                            r#"
                            UPDATE run_shards
                            SET status = 'Running',
                                lease_expires_at = ?1,
                                updated_at = ?2
                            WHERE shard_id = ?3
                              AND worker_id = ?4
                              AND status IN ('Claimed', 'Running')
                            "#,
                        )
                        .bind(fmt_ts(lease_expires_at))
                        .bind(fmt_ts(now))
                        .bind(shard_id)
                        .bind(worker_id)
                        .execute(pool)
                        .await?;
                    }
                    decisions.push((shard_id.clone(), should_cancel));
                }
            }
            SqlBackend::Postgres(pool) => {
                for shard_id in shard_ids {
                    let row = sqlx::query(
                        r#"
                        SELECT s.status, s.worker_id, r.state
                        FROM run_shards s
                        JOIN runs r ON r.run_id = s.run_id
                        WHERE s.shard_id = $1
                        "#,
                    )
                    .bind(shard_id)
                    .fetch_optional(pool)
                    .await?;
                    let should_cancel = match row {
                        Some(r) => {
                            let st: String = r.get("status");
                            let owner: Option<String> = r.get("worker_id");
                            let run_state: String = r.get("state");
                            owner.as_deref() != Some(worker_id)
                                || !matches!(st.as_str(), "Claimed" | "Running")
                                || matches!(run_state.as_str(), "Cancelled" | "Failed")
                        }
                        None => true,
                    };
                    if !should_cancel {
                        sqlx::query(
                            r#"
                            UPDATE run_shards
                            SET status = 'Running',
                                lease_expires_at = $1,
                                updated_at = $2
                            WHERE shard_id = $3
                              AND worker_id = $4
                              AND status IN ('Claimed', 'Running')
                            "#,
                        )
                        .bind(lease_expires_at)
                        .bind(now)
                        .bind(shard_id)
                        .bind(worker_id)
                        .execute(pool)
                        .await?;
                    }
                    decisions.push((shard_id.clone(), should_cancel));
                }
            }
        }
        Ok(decisions)
    }

    pub(super) async fn complete_shard_impl(
        &self,
        shard_id: &str,
        worker_id: &str,
        status: &str,
        error_message: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        self.complete_shard_fenced_impl(shard_id, worker_id, 0, status, error_message, now)
            .await
    }

    pub(super) async fn complete_shard_fenced_impl(
        &self,
        shard_id: &str,
        worker_id: &str,
        shard_epoch: u32,
        status: &str,
        error_message: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = ?1,
                        error_message = ?2,
                        completed_at = COALESCE(completed_at, ?3),
                        updated_at = ?4,
                        lease_expires_at = NULL,
                        requeue_deadline_at = NULL
                    WHERE shard_id = ?5 AND worker_id = ?6
                      AND (?7 = 0 OR shard_epoch = ?7)
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(status)
                .bind(error_message)
                .bind(fmt_ts(now))
                .bind(fmt_ts(now))
                .bind(shard_id)
                .bind(worker_id)
                .bind(i64::from(shard_epoch))
                .fetch_optional(pool)
                .await?;
                row.as_ref().map(shard_from_sqlite_row).transpose()
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = $1,
                        error_message = $2,
                        completed_at = COALESCE(completed_at, $3),
                        updated_at = $4,
                        lease_expires_at = NULL,
                        requeue_deadline_at = NULL
                    WHERE shard_id = $5 AND worker_id = $6
                      AND ($7 = 0 OR shard_epoch = $7)
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(status)
                .bind(error_message)
                .bind(now)
                .bind(now)
                .bind(shard_id)
                .bind(worker_id)
                .bind(i32::try_from(shard_epoch).unwrap_or(0))
                .fetch_optional(pool)
                .await?;
                Ok(row.as_ref().map(shard_from_postgres_row))
            }
        }
    }

    pub(super) async fn get_shard_impl(&self, shard_id: &str) -> Result<Option<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards WHERE shard_id = ?1
                    "#,
                )
                .bind(shard_id)
                .fetch_optional(pool)
                .await?;
                row.as_ref().map(shard_from_sqlite_row).transpose()
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards WHERE shard_id = $1
                    "#,
                )
                .bind(shard_id)
                .fetch_optional(pool)
                .await?;
                Ok(row.as_ref().map(shard_from_postgres_row))
            }
        }
    }

    pub(super) async fn list_expired_running_shards_impl(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards
                    WHERE status IN ('Claimed', 'Running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at < ?1
                    "#,
                )
                .bind(fmt_ts(now))
                .fetch_all(pool)
                .await?;
                rows.iter().map(shard_from_sqlite_row).collect()
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards
                    WHERE status IN ('Claimed', 'Running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at < $1
                    "#,
                )
                .bind(now)
                .fetch_all(pool)
                .await?;
                Ok(rows.iter().map(shard_from_postgres_row).collect())
            }
        }
    }

    pub(super) async fn list_overdue_requeued_shards_impl(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards
                    WHERE status = 'Queued'
                      AND requeue_deadline_at IS NOT NULL
                      AND requeue_deadline_at <= ?1
                    "#,
                )
                .bind(fmt_ts(now))
                .fetch_all(pool)
                .await?;
                rows.iter().map(shard_from_sqlite_row).collect()
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                           status, target_worker_id, worker_id, manager_id, lease_expires_at,
                           error_message, created_at, started_at, completed_at, updated_at,
                           shard_epoch, reassignment_count, reassigned_from_worker_id,
                           requeue_deadline_at, is_elastic
                    FROM run_shards
                    WHERE status = 'Queued'
                      AND requeue_deadline_at IS NOT NULL
                      AND requeue_deadline_at <= $1
                    "#,
                )
                .bind(now)
                .fetch_all(pool)
                .await?;
                Ok(rows.iter().map(shard_from_postgres_row).collect())
            }
        }
    }

    pub(super) async fn requeue_shard_for_failover_impl(
        &self,
        shard_id: &str,
        from_worker_id: Option<&str>,
        requeue_deadline_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Queued',
                        worker_id = NULL,
                        target_worker_id = NULL,
                        manager_id = NULL,
                        lease_expires_at = NULL,
                        shard_epoch = shard_epoch + 1,
                        reassignment_count = reassignment_count + 1,
                        reassigned_from_worker_id = COALESCE(?1, worker_id),
                        requeue_deadline_at = ?2,
                        updated_at = ?3
                    WHERE shard_id = ?4
                      AND status IN ('Claimed', 'Running', 'Queued')
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(from_worker_id)
                .bind(requeue_deadline_at.map(fmt_ts))
                .bind(fmt_ts(now))
                .bind(shard_id)
                .fetch_optional(pool)
                .await?;
                row.as_ref().map(shard_from_sqlite_row).transpose()
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Queued',
                        worker_id = NULL,
                        target_worker_id = NULL,
                        manager_id = NULL,
                        lease_expires_at = NULL,
                        shard_epoch = shard_epoch + 1,
                        reassignment_count = reassignment_count + 1,
                        reassigned_from_worker_id = COALESCE($1, worker_id),
                        requeue_deadline_at = $2,
                        updated_at = $3
                    WHERE shard_id = $4
                      AND status IN ('Claimed', 'Running', 'Queued')
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(from_worker_id)
                .bind(requeue_deadline_at)
                .bind(now)
                .bind(shard_id)
                .fetch_optional(pool)
                .await?;
                Ok(row.as_ref().map(shard_from_postgres_row))
            }
        }
    }

    pub(super) async fn fail_shard_impl(
        &self,
        shard_id: &str,
        error_message: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Failed',
                        error_message = ?1,
                        completed_at = COALESCE(completed_at, ?2),
                        updated_at = ?3,
                        lease_expires_at = NULL,
                        requeue_deadline_at = NULL
                    WHERE shard_id = ?4
                      AND status IN ('Queued', 'Claimed', 'Running')
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(error_message)
                .bind(fmt_ts(now))
                .bind(fmt_ts(now))
                .bind(shard_id)
                .fetch_optional(pool)
                .await?;
                row.as_ref().map(shard_from_sqlite_row).transpose()
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Failed',
                        error_message = $1,
                        completed_at = COALESCE(completed_at, $2),
                        updated_at = $3,
                        lease_expires_at = NULL,
                        requeue_deadline_at = NULL
                    WHERE shard_id = $4
                      AND status IN ('Queued', 'Claimed', 'Running')
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(error_message)
                .bind(now)
                .bind(now)
                .bind(shard_id)
                .fetch_optional(pool)
                .await?;
                Ok(row.as_ref().map(shard_from_postgres_row))
            }
        }
    }

    pub(super) async fn list_running_distributed_runs_impl(&self) -> Result<Vec<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT DISTINCT s.run_id
                    FROM run_shards s
                    JOIN runs r ON r.run_id = s.run_id
                    WHERE r.state = 'Running'
                      AND s.status IN ('Claimed', 'Running')
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows.into_iter().map(|r| r.get("run_id")).collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT DISTINCT s.run_id
                    FROM run_shards s
                    JOIN runs r ON r.run_id = s.run_id
                    WHERE r.state = 'Running'
                      AND s.status IN ('Claimed', 'Running')
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows.into_iter().map(|r| r.get("run_id")).collect())
            }
        }
    }

    pub(super) async fn reap_expired_shards_impl(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Failed',
                        error_message = 'Shard lease expired (worker lost)',
                        completed_at = ?1,
                        updated_at = ?2,
                        lease_expires_at = NULL,
                        requeue_deadline_at = NULL
                    WHERE status IN ('Claimed', 'Running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at < ?3
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(fmt_ts(now))
                .bind(fmt_ts(now))
                .bind(fmt_ts(now))
                .fetch_all(pool)
                .await?;
                rows.iter().map(shard_from_sqlite_row).collect()
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    UPDATE run_shards
                    SET status = 'Failed',
                        error_message = 'Shard lease expired (worker lost)',
                        completed_at = $1,
                        updated_at = $2,
                        lease_expires_at = NULL,
                        requeue_deadline_at = NULL
                    WHERE status IN ('Claimed', 'Running')
                      AND lease_expires_at IS NOT NULL
                      AND lease_expires_at < $3
                    RETURNING shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
                              status, target_worker_id, worker_id, manager_id, lease_expires_at,
                              error_message, created_at, started_at, completed_at, updated_at,
                              shard_epoch, reassignment_count, reassigned_from_worker_id,
                              requeue_deadline_at, is_elastic
                    "#,
                )
                .bind(now)
                .bind(now)
                .bind(now)
                .fetch_all(pool)
                .await?;
                Ok(rows.iter().map(shard_from_postgres_row).collect())
            }
        }
    }


    pub(super) async fn release_worker_queued_shards_impl(
        &self,
        worker_id: &str,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        let affected = match &self.backend {
            SqlBackend::Sqlite(pool) => sqlx::query(
                r#"
                UPDATE run_shards
                SET target_worker_id = NULL,
                    updated_at = ?1
                WHERE status = 'Queued'
                  AND target_worker_id = ?2
                "#,
            )
            .bind(fmt_ts(now))
            .bind(worker_id)
            .execute(pool)
            .await?
            .rows_affected(),
            SqlBackend::Postgres(pool) => sqlx::query(
                r#"
                UPDATE run_shards
                SET target_worker_id = NULL,
                    updated_at = $1
                WHERE status = 'Queued'
                  AND target_worker_id = $2
                "#,
            )
            .bind(now)
            .bind(worker_id)
            .execute(pool)
            .await?
            .rows_affected(),
        };
        Ok(usize::try_from(affected).unwrap_or(0))
    }

}

fn shard_from_sqlite_row(r: &sqlx::sqlite::SqliteRow) -> Result<RunShardRecord> {
    Ok(RunShardRecord {
        shard_id: r.get("shard_id"),
        run_id: r.get("run_id"),
        shard_index: u32::try_from(r.get::<i64, _>("shard_index")).unwrap_or(0),
        total_shards: u32::try_from(r.get::<i64, _>("total_shards")).unwrap_or(0),
        vu_start: u32::try_from(r.get::<i64, _>("vu_start")).unwrap_or(0),
        vu_end: u32::try_from(r.get::<i64, _>("vu_end")).unwrap_or(0),
        status: r.get("status"),
        target_worker_id: r.get("target_worker_id"),
        worker_id: r.get("worker_id"),
        manager_id: r.get("manager_id"),
        lease_expires_at: parse_opt_ts(r.get("lease_expires_at")),
        error_message: r.get("error_message"),
        created_at: parse_ts(&r.get::<String, _>("created_at"))?,
        started_at: parse_opt_ts(r.get("started_at")),
        completed_at: parse_opt_ts(r.get("completed_at")),
        updated_at: parse_ts(&r.get::<String, _>("updated_at"))?,
        shard_epoch: u32::try_from(r.get::<i64, _>("shard_epoch")).unwrap_or(1),
        reassignment_count: u32::try_from(r.get::<i64, _>("reassignment_count")).unwrap_or(0),
        reassigned_from_worker_id: r.get("reassigned_from_worker_id"),
        requeue_deadline_at: parse_opt_ts(r.get("requeue_deadline_at")),
        is_elastic: r.get::<i64, _>("is_elastic") != 0,
    })
}

fn shard_from_postgres_row(r: &sqlx::postgres::PgRow) -> RunShardRecord {
    RunShardRecord {
        shard_id: r.get("shard_id"),
        run_id: r.get("run_id"),
        shard_index: u32::try_from(r.get::<i32, _>("shard_index")).unwrap_or(0),
        total_shards: u32::try_from(r.get::<i32, _>("total_shards")).unwrap_or(0),
        vu_start: u32::try_from(r.get::<i32, _>("vu_start")).unwrap_or(0),
        vu_end: u32::try_from(r.get::<i32, _>("vu_end")).unwrap_or(0),
        status: r.get("status"),
        target_worker_id: r.get("target_worker_id"),
        worker_id: r.get("worker_id"),
        manager_id: r.get("manager_id"),
        lease_expires_at: r.get("lease_expires_at"),
        error_message: r.get("error_message"),
        created_at: r.get("created_at"),
        started_at: r.get("started_at"),
        completed_at: r.get("completed_at"),
        updated_at: r.get("updated_at"),
        shard_epoch: u32::try_from(r.get::<i32, _>("shard_epoch")).unwrap_or(1),
        reassignment_count: u32::try_from(r.get::<i32, _>("reassignment_count")).unwrap_or(0),
        reassigned_from_worker_id: r.get("reassigned_from_worker_id"),
        requeue_deadline_at: r.get("requeue_deadline_at"),
        is_elastic: r.get("is_elastic"),
    }
}

async fn insert_shard_sqlite(conn: &mut sqlx::SqliteConnection, s: &RunShardRecord) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO run_shards (
            shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
            status, target_worker_id, worker_id, manager_id, lease_expires_at,
            error_message, created_at, started_at, completed_at, updated_at,
            shard_epoch, reassignment_count, reassigned_from_worker_id,
            requeue_deadline_at, is_elastic
        )
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)
        ON CONFLICT (shard_id) DO NOTHING
        "#,
    )
    .bind(&s.shard_id)
    .bind(&s.run_id)
    .bind(i64::from(s.shard_index))
    .bind(i64::from(s.total_shards))
    .bind(i64::from(s.vu_start))
    .bind(i64::from(s.vu_end))
    .bind(&s.status)
    .bind(&s.target_worker_id)
    .bind(&s.worker_id)
    .bind(&s.manager_id)
    .bind(s.lease_expires_at.map(fmt_ts))
    .bind(&s.error_message)
    .bind(fmt_ts(s.created_at))
    .bind(s.started_at.map(fmt_ts))
    .bind(s.completed_at.map(fmt_ts))
    .bind(fmt_ts(s.updated_at))
    .bind(i64::from(s.shard_epoch.max(1)))
    .bind(i64::from(s.reassignment_count))
    .bind(&s.reassigned_from_worker_id)
    .bind(s.requeue_deadline_at.map(fmt_ts))
    .bind(i64::from(u8::from(s.is_elastic)))
    .execute(conn)
    .await?;
    Ok(())
}

async fn insert_shard_postgres(conn: &mut sqlx::PgConnection, s: &RunShardRecord) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO run_shards (
            shard_id, run_id, shard_index, total_shards, vu_start, vu_end,
            status, target_worker_id, worker_id, manager_id, lease_expires_at,
            error_message, created_at, started_at, completed_at, updated_at,
            shard_epoch, reassignment_count, reassigned_from_worker_id,
            requeue_deadline_at, is_elastic
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
        ON CONFLICT (shard_id) DO NOTHING
        "#,
    )
    .bind(&s.shard_id)
    .bind(&s.run_id)
    .bind(i32::try_from(s.shard_index).unwrap_or(0))
    .bind(i32::try_from(s.total_shards).unwrap_or(1))
    .bind(i32::try_from(s.vu_start).unwrap_or(0))
    .bind(i32::try_from(s.vu_end).unwrap_or(0))
    .bind(&s.status)
    .bind(&s.target_worker_id)
    .bind(&s.worker_id)
    .bind(&s.manager_id)
    .bind(s.lease_expires_at)
    .bind(&s.error_message)
    .bind(s.created_at)
    .bind(s.started_at)
    .bind(s.completed_at)
    .bind(s.updated_at)
    .bind(i32::try_from(s.shard_epoch.max(1)).unwrap_or(1))
    .bind(i32::try_from(s.reassignment_count).unwrap_or(0))
    .bind(&s.reassigned_from_worker_id)
    .bind(s.requeue_deadline_at)
    .bind(s.is_elastic)
    .execute(conn)
    .await?;
    Ok(())
}

