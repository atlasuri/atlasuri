use super::helpers::{fmt_ts, parse_ts};
use super::{SqlBackend, SqlStoreInner};
use crate::engine::storage::{ManagerRecord, WorkerRecord};
use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;

impl SqlStoreInner {
    pub(super) async fn try_acquire_lease_impl(
        &self,
        lease_name: &str,
        holder_id: &str,
        ttl_secs: i64,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let expires_at = now + chrono::Duration::seconds(ttl_secs.max(1));
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let res = sqlx::query(
                    r#"
                    INSERT INTO cluster_leases (lease_name, holder_id, expires_at)
                    VALUES (?1, ?2, ?3)
                    ON CONFLICT (lease_name) DO UPDATE
                        SET holder_id = excluded.holder_id,
                            expires_at = excluded.expires_at
                        WHERE cluster_leases.expires_at < ?4
                           OR cluster_leases.holder_id = excluded.holder_id
                    "#,
                )
                .bind(lease_name)
                .bind(holder_id)
                .bind(fmt_ts(expires_at))
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
                Ok(res.rows_affected() > 0)
            }
            SqlBackend::Postgres(pool) => {
                let res = sqlx::query(
                    r#"
                    INSERT INTO cluster_leases (lease_name, holder_id, expires_at)
                    VALUES ($1, $2, $3)
                    ON CONFLICT (lease_name) DO UPDATE
                        SET holder_id = EXCLUDED.holder_id,
                            expires_at = EXCLUDED.expires_at
                        WHERE cluster_leases.expires_at < $4
                           OR cluster_leases.holder_id = EXCLUDED.holder_id
                    "#,
                )
                .bind(lease_name)
                .bind(holder_id)
                .bind(expires_at)
                .bind(now)
                .execute(pool)
                .await?;
                Ok(res.rows_affected() > 0)
            }
        }
    }

    pub(super) async fn upsert_manager_impl(&self, m: &ManagerRecord) -> Result<()> {
        let status = if m.status.trim().is_empty() {
            "Online"
        } else {
            m.status.as_str()
        };
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO managers (
                        manager_id, hostname, http_addr, grpc_addr, mode, version,
                        status, is_scheduler_leader, cpu_pct, rss_mb, started_at, last_heartbeat_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                    ON CONFLICT (manager_id) DO UPDATE SET
                        hostname = excluded.hostname,
                        http_addr = excluded.http_addr,
                        grpc_addr = excluded.grpc_addr,
                        mode = excluded.mode,
                        version = excluded.version,
                        status = excluded.status,
                        is_scheduler_leader = excluded.is_scheduler_leader,
                        cpu_pct = excluded.cpu_pct,
                        rss_mb = excluded.rss_mb,
                        last_heartbeat_at = excluded.last_heartbeat_at
                    "#,
                )
                .bind(&m.manager_id)
                .bind(&m.hostname)
                .bind(&m.http_addr)
                .bind(&m.grpc_addr)
                .bind(&m.mode)
                .bind(&m.version)
                .bind(status)
                .bind(i32::from(m.is_scheduler_leader))
                .bind(m.cpu_pct)
                .bind(m.rss_mb)
                .bind(fmt_ts(m.started_at))
                .bind(fmt_ts(m.last_heartbeat_at))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO managers (
                        manager_id, hostname, http_addr, grpc_addr, mode, version,
                        status, is_scheduler_leader, cpu_pct, rss_mb, started_at, last_heartbeat_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                    ON CONFLICT (manager_id) DO UPDATE SET
                        hostname = EXCLUDED.hostname,
                        http_addr = EXCLUDED.http_addr,
                        grpc_addr = EXCLUDED.grpc_addr,
                        mode = EXCLUDED.mode,
                        version = EXCLUDED.version,
                        status = EXCLUDED.status,
                        is_scheduler_leader = EXCLUDED.is_scheduler_leader,
                        cpu_pct = EXCLUDED.cpu_pct,
                        rss_mb = EXCLUDED.rss_mb,
                        last_heartbeat_at = EXCLUDED.last_heartbeat_at
                    "#,
                )
                .bind(&m.manager_id)
                .bind(&m.hostname)
                .bind(&m.http_addr)
                .bind(&m.grpc_addr)
                .bind(&m.mode)
                .bind(&m.version)
                .bind(status)
                .bind(m.is_scheduler_leader)
                .bind(m.cpu_pct)
                .bind(m.rss_mb)
                .bind(m.started_at)
                .bind(m.last_heartbeat_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_managers_impl(&self) -> Result<Vec<ManagerRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT manager_id, hostname, http_addr, grpc_addr, mode, version,
                           status, is_scheduler_leader, cpu_pct, rss_mb, started_at, last_heartbeat_at
                    FROM managers ORDER BY manager_id ASC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(ManagerRecord {
                        manager_id: r.get("manager_id"),
                        hostname: r.get("hostname"),
                        http_addr: r.get("http_addr"),
                        grpc_addr: r.get("grpc_addr"),
                        mode: r.get("mode"),
                        version: r.get("version"),
                        status: r.get("status"),
                        is_scheduler_leader: r.get::<i32, _>("is_scheduler_leader") != 0,
                        cpu_pct: r.get("cpu_pct"),
                        rss_mb: r.get("rss_mb"),
                        started_at: parse_ts(&r.get::<String, _>("started_at"))?,
                        last_heartbeat_at: parse_ts(&r.get::<String, _>("last_heartbeat_at"))?,
                    });
                }
                Ok(out)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT manager_id, hostname, http_addr, grpc_addr, mode, version,
                           status, is_scheduler_leader, cpu_pct, rss_mb, started_at, last_heartbeat_at
                    FROM managers ORDER BY manager_id ASC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| ManagerRecord {
                        manager_id: r.get("manager_id"),
                        hostname: r.get("hostname"),
                        http_addr: r.get("http_addr"),
                        grpc_addr: r.get("grpc_addr"),
                        mode: r.get("mode"),
                        version: r.get("version"),
                        status: r.get("status"),
                        is_scheduler_leader: r.get("is_scheduler_leader"),
                        cpu_pct: r.get("cpu_pct"),
                        rss_mb: r.get("rss_mb"),
                        started_at: r.get("started_at"),
                        last_heartbeat_at: r.get("last_heartbeat_at"),
                    })
                    .collect())
            }
        }
    }

    pub(super) async fn upsert_worker_impl(&self, w: &WorkerRecord) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO workers (
                        worker_id, manager_id, hostname, kind, version, status,
                        max_vus, active_vus, available_vus, effective_available_vus,
                        active_shards, cpu_pct, mem_used_mb, mem_total_mb, mem_pct,
                        accepting_work, tags_json, started_at, last_heartbeat_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19)
                    ON CONFLICT (worker_id) DO UPDATE SET
                        manager_id = excluded.manager_id,
                        hostname = excluded.hostname,
                        kind = excluded.kind,
                        version = excluded.version,
                        status = excluded.status,
                        max_vus = excluded.max_vus,
                        active_vus = excluded.active_vus,
                        available_vus = excluded.available_vus,
                        effective_available_vus = excluded.effective_available_vus,
                        active_shards = excluded.active_shards,
                        cpu_pct = excluded.cpu_pct,
                        mem_used_mb = excluded.mem_used_mb,
                        mem_total_mb = excluded.mem_total_mb,
                        mem_pct = excluded.mem_pct,
                        accepting_work = excluded.accepting_work,
                        tags_json = excluded.tags_json,
                        last_heartbeat_at = excluded.last_heartbeat_at
                    "#,
                )
                .bind(&w.worker_id)
                .bind(&w.manager_id)
                .bind(&w.hostname)
                .bind(&w.kind)
                .bind(&w.version)
                .bind(&w.status)
                .bind(i64::from(w.max_vus))
                .bind(i64::from(w.active_vus))
                .bind(i64::from(w.available_vus))
                .bind(i64::from(w.effective_available_vus))
                .bind(i64::from(w.active_shards))
                .bind(w.cpu_pct)
                .bind(w.mem_used_mb)
                .bind(w.mem_total_mb)
                .bind(w.mem_pct)
                .bind(i32::from(w.accepting_work))
                .bind(&w.tags_json)
                .bind(fmt_ts(w.started_at))
                .bind(fmt_ts(w.last_heartbeat_at))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO workers (
                        worker_id, manager_id, hostname, kind, version, status,
                        max_vus, active_vus, available_vus, effective_available_vus,
                        active_shards, cpu_pct, mem_used_mb, mem_total_mb, mem_pct,
                        accepting_work, tags_json, started_at, last_heartbeat_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
                    ON CONFLICT (worker_id) DO UPDATE SET
                        manager_id = EXCLUDED.manager_id,
                        hostname = EXCLUDED.hostname,
                        kind = EXCLUDED.kind,
                        version = EXCLUDED.version,
                        status = EXCLUDED.status,
                        max_vus = EXCLUDED.max_vus,
                        active_vus = EXCLUDED.active_vus,
                        available_vus = EXCLUDED.available_vus,
                        effective_available_vus = EXCLUDED.effective_available_vus,
                        active_shards = EXCLUDED.active_shards,
                        cpu_pct = EXCLUDED.cpu_pct,
                        mem_used_mb = EXCLUDED.mem_used_mb,
                        mem_total_mb = EXCLUDED.mem_total_mb,
                        mem_pct = EXCLUDED.mem_pct,
                        accepting_work = EXCLUDED.accepting_work,
                        tags_json = EXCLUDED.tags_json,
                        last_heartbeat_at = EXCLUDED.last_heartbeat_at
                    "#,
                )
                .bind(&w.worker_id)
                .bind(&w.manager_id)
                .bind(&w.hostname)
                .bind(&w.kind)
                .bind(&w.version)
                .bind(&w.status)
                .bind(i32::try_from(w.max_vus).unwrap_or(i32::MAX))
                .bind(i32::try_from(w.active_vus).unwrap_or(i32::MAX))
                .bind(i32::try_from(w.available_vus).unwrap_or(i32::MAX))
                .bind(i32::try_from(w.effective_available_vus).unwrap_or(i32::MAX))
                .bind(i32::try_from(w.active_shards).unwrap_or(i32::MAX))
                .bind(w.cpu_pct)
                .bind(w.mem_used_mb)
                .bind(w.mem_total_mb)
                .bind(w.mem_pct)
                .bind(w.accepting_work)
                .bind(&w.tags_json)
                .bind(w.started_at)
                .bind(w.last_heartbeat_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn list_workers_impl(&self) -> Result<Vec<WorkerRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT worker_id, manager_id, hostname, kind, version, status,
                           max_vus, active_vus, available_vus, effective_available_vus,
                           active_shards, cpu_pct, mem_used_mb, mem_total_mb, mem_pct,
                           accepting_work, tags_json, started_at, last_heartbeat_at
                    FROM workers ORDER BY worker_id ASC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                let mut out = Vec::with_capacity(rows.len());
                for r in rows {
                    out.push(WorkerRecord {
                        worker_id: r.get("worker_id"),
                        manager_id: r.get("manager_id"),
                        hostname: r.get("hostname"),
                        kind: r.get("kind"),
                        version: r.get("version"),
                        status: r.get("status"),
                        max_vus: u32::try_from(r.get::<i64, _>("max_vus")).unwrap_or(0),
                        active_vus: u32::try_from(r.get::<i64, _>("active_vus")).unwrap_or(0),
                        available_vus: u32::try_from(r.get::<i64, _>("available_vus")).unwrap_or(0),
                        effective_available_vus: u32::try_from(
                            r.get::<i64, _>("effective_available_vus"),
                        )
                        .unwrap_or(0),
                        active_shards: u32::try_from(r.get::<i64, _>("active_shards")).unwrap_or(0),
                        cpu_pct: r.get("cpu_pct"),
                        mem_used_mb: r.get("mem_used_mb"),
                        mem_total_mb: r.get("mem_total_mb"),
                        mem_pct: r.get("mem_pct"),
                        accepting_work: r.get::<i32, _>("accepting_work") != 0,
                        tags_json: r.get("tags_json"),
                        started_at: parse_ts(&r.get::<String, _>("started_at"))?,
                        last_heartbeat_at: parse_ts(&r.get::<String, _>("last_heartbeat_at"))?,
                    });
                }
                Ok(out)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT worker_id, manager_id, hostname, kind, version, status,
                           max_vus, active_vus, available_vus, effective_available_vus,
                           active_shards, cpu_pct, mem_used_mb, mem_total_mb, mem_pct,
                           accepting_work, tags_json, started_at, last_heartbeat_at
                    FROM workers ORDER BY worker_id ASC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| WorkerRecord {
                        worker_id: r.get("worker_id"),
                        manager_id: r.get("manager_id"),
                        hostname: r.get("hostname"),
                        kind: r.get("kind"),
                        version: r.get("version"),
                        status: r.get("status"),
                        max_vus: u32::try_from(r.get::<i32, _>("max_vus")).unwrap_or(0),
                        active_vus: u32::try_from(r.get::<i32, _>("active_vus")).unwrap_or(0),
                        available_vus: u32::try_from(r.get::<i32, _>("available_vus")).unwrap_or(0),
                        effective_available_vus: u32::try_from(
                            r.get::<i32, _>("effective_available_vus"),
                        )
                        .unwrap_or(0),
                        active_shards: u32::try_from(r.get::<i32, _>("active_shards")).unwrap_or(0),
                        cpu_pct: r.get("cpu_pct"),
                        mem_used_mb: r.get("mem_used_mb"),
                        mem_total_mb: r.get("mem_total_mb"),
                        mem_pct: r.get("mem_pct"),
                        accepting_work: r.get("accepting_work"),
                        tags_json: r.get("tags_json"),
                        started_at: r.get("started_at"),
                        last_heartbeat_at: r.get("last_heartbeat_at"),
                    })
                    .collect())
            }
        }
    }


    pub(super) async fn mark_stale_workers_offline_impl(
        &self,
        offline_before: DateTime<Utc>,
    ) -> Result<usize> {
        let affected = match &self.backend {
            SqlBackend::Sqlite(pool) => sqlx::query(
                r#"
                    UPDATE workers
                    SET status = 'Offline',
                        accepting_work = 0,
                        effective_available_vus = 0
                    WHERE last_heartbeat_at < ?1
                      AND status != 'Offline'
                    "#,
            )
            .bind(fmt_ts(offline_before))
            .execute(pool)
            .await?
            .rows_affected(),
            SqlBackend::Postgres(pool) => sqlx::query(
                r#"
                    UPDATE workers
                    SET status = 'Offline',
                        accepting_work = FALSE,
                        effective_available_vus = 0
                    WHERE last_heartbeat_at < $1
                      AND status != 'Offline'
                    "#,
            )
            .bind(offline_before)
            .execute(pool)
            .await?
            .rows_affected(),
        };
        Ok(usize::try_from(affected).unwrap_or(0))
    }

    pub(super) async fn mark_manager_offline_impl(
        &self,
        manager_id: &str,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let affected = match &self.backend {
            SqlBackend::Sqlite(pool) => sqlx::query(
                r#"
                UPDATE managers
                SET status = 'Offline',
                    is_scheduler_leader = 0,
                    last_heartbeat_at = ?1
                WHERE manager_id = ?2
                "#,
            )
            .bind(fmt_ts(now))
            .bind(manager_id)
            .execute(pool)
            .await?
            .rows_affected(),
            SqlBackend::Postgres(pool) => sqlx::query(
                r#"
                UPDATE managers
                SET status = 'Offline',
                    is_scheduler_leader = FALSE,
                    last_heartbeat_at = $1
                WHERE manager_id = $2
                "#,
            )
            .bind(now)
            .bind(manager_id)
            .execute(pool)
            .await?
            .rows_affected(),
        };
        Ok(affected > 0)
    }

    pub(super) async fn mark_stale_managers_offline_impl(
        &self,
        offline_before: DateTime<Utc>,
    ) -> Result<usize> {
        let affected = match &self.backend {
            SqlBackend::Sqlite(pool) => sqlx::query(
                r#"
                UPDATE managers
                SET status = 'Offline',
                    is_scheduler_leader = 0
                WHERE last_heartbeat_at < ?1
                  AND status != 'Offline'
                "#,
            )
            .bind(fmt_ts(offline_before))
            .execute(pool)
            .await?
            .rows_affected(),
            SqlBackend::Postgres(pool) => sqlx::query(
                r#"
                UPDATE managers
                SET status = 'Offline',
                    is_scheduler_leader = FALSE
                WHERE last_heartbeat_at < $1
                  AND status != 'Offline'
                "#,
            )
            .bind(offline_before)
            .execute(pool)
            .await?
            .rows_affected(),
        };
        Ok(usize::try_from(affected).unwrap_or(0))
    }

    pub(super) async fn mark_worker_offline_impl(&self, worker_id: &str, now: DateTime<Utc>) -> Result<bool> {
        let affected = match &self.backend {
            SqlBackend::Sqlite(pool) => sqlx::query(
                r#"
                UPDATE workers
                SET status = 'Offline',
                    accepting_work = 0,
                    active_vus = 0,
                    available_vus = 0,
                    effective_available_vus = 0,
                    active_shards = 0,
                    last_heartbeat_at = ?1
                WHERE worker_id = ?2
                "#,
            )
            .bind(fmt_ts(now))
            .bind(worker_id)
            .execute(pool)
            .await?
            .rows_affected(),
            SqlBackend::Postgres(pool) => sqlx::query(
                r#"
                UPDATE workers
                SET status = 'Offline',
                    accepting_work = FALSE,
                    active_vus = 0,
                    available_vus = 0,
                    effective_available_vus = 0,
                    active_shards = 0,
                    last_heartbeat_at = $1
                WHERE worker_id = $2
                "#,
            )
            .bind(now)
            .bind(worker_id)
            .execute(pool)
            .await?
            .rows_affected(),
        };
        Ok(affected > 0)
    }

    pub(super) async fn release_leases_by_holder_impl(&self, holder_id: &str) -> Result<usize> {
        let affected = match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("DELETE FROM cluster_leases WHERE holder_id = ?1")
                    .bind(holder_id)
                    .execute(pool)
                    .await?
                    .rows_affected()
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("DELETE FROM cluster_leases WHERE holder_id = $1")
                    .bind(holder_id)
                    .execute(pool)
                    .await?
                    .rows_affected()
            }
        };
        Ok(usize::try_from(affected).unwrap_or(0))
    }

}
