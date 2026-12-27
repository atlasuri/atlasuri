use super::helpers::{fmt_ts, parse_ts, run_async};
use super::{SqlBackend, SqlStore, SqlStoreInner, StorageBackendKind};
use crate::admin::metrics::PrometheusMetrics;
use crate::engine::storage::{DataFeedBatchClaim, DataFeedLeaseRecord, DataSourceRecord};
use anyhow::{Result, bail};
use chrono::Utc;
use sqlx::Row;
use std::sync::Arc;

impl SqlStore {
    /// Inserts or updates a registered dataset record in `data_sources`.
    pub async fn insert_data_source(&self, rec: &DataSourceRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let rec = rec.clone();
        run_async(async move { inner.insert_data_source_impl(&rec).await }).await
    }

    /// Fetches a dataset record by exact `id` or `name`.
    pub async fn get_data_source(&self, id_or_name: &str) -> Result<Option<DataSourceRecord>> {
        let inner = Arc::clone(&self.inner);
        let key = id_or_name.to_string();
        run_async(async move { inner.get_data_source_impl(&key).await }).await
    }

    /// Lists registered datasets filtered by optional `namespace` and `tag`.
    pub async fn list_data_sources(
        &self,
        namespace: Option<&str>,
        tag: Option<&str>,
    ) -> Result<Vec<DataSourceRecord>> {
        let inner = Arc::clone(&self.inner);
        let ns = namespace.map(str::to_string);
        let tag = tag.map(str::to_string);
        run_async(async move {
            inner
                .list_data_sources_impl(ns.as_deref(), tag.as_deref())
                .await
        })
        .await
    }

    /// Deletes a dataset record by `id` or `name`, returning the deleted record if found.
    pub async fn delete_data_source(&self, id_or_name: &str) -> Result<Option<DataSourceRecord>> {
        let inner = Arc::clone(&self.inner);
        let key = id_or_name.to_string();
        run_async(async move { inner.delete_data_source_impl(&key).await }).await
    }

    /// Updates an existing dataset record's metadata or content-addressed blob reference by `id`.
    pub async fn update_data_source(&self, rec: &DataSourceRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let rec = rec.clone();
        run_async(async move { inner.update_data_source_impl(&rec).await }).await
    }

    /// Counts how many `data_sources` rows still reference `sha256`.
    pub async fn count_data_sources_by_sha256(&self, sha256: &str) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        let sha = sha256.to_string();
        run_async(async move { inner.count_data_sources_by_sha256_impl(&sha).await }).await
    }

    /// Returns `true` if any active run holds a lease on `sha256`.
    pub async fn is_data_source_in_active_run(&self, sha256: &str) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let sha = sha256.to_string();
        run_async(async move { inner.is_data_source_in_active_run_impl(&sha).await }).await
    }

    /// Creates or resets a `data_feed_leases` row for a distributed run.
    pub async fn upsert_data_feed_lease(&self, lease: &DataFeedLeaseRecord) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let lease = lease.clone();
        run_async(async move { inner.upsert_data_feed_lease_impl(&lease).await }).await
    }

    /// Loads a `data_feed_leases` row for `(run_id, source_name)`.
    pub async fn get_data_feed_lease(
        &self,
        run_id: &str,
        source_name: &str,
    ) -> Result<Option<DataFeedLeaseRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let source_name = source_name.to_string();
        run_async(async move { inner.get_data_feed_lease_impl(&run_id, &source_name).await }).await
    }

    /// Lists all `data_feed_leases` rows belonging to `run_id`.
    pub async fn list_run_data_feed_leases(
        &self,
        run_id: &str,
    ) -> Result<Vec<DataFeedLeaseRecord>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_async(async move { inner.list_run_data_feed_leases_impl(&run_id).await }).await
    }

    /// Atomically advances `next_cursor` by up to `batch_size` and records DB lease latency.
    pub async fn claim_data_feed_batch(
        &self,
        run_id: &str,
        source_name: &str,
        batch_size: u64,
        prometheus: Option<&PrometheusMetrics>,
    ) -> Result<DataFeedBatchClaim> {
        let started = std::time::Instant::now();
        let backend_label = match self.backend_kind() {
            StorageBackendKind::Sqlite => "sqlite",
            StorageBackendKind::Postgres => "postgres",
        };
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let source_name = source_name.to_string();
        let res = run_async(async move {
            inner
                .claim_data_feed_batch_impl(&run_id, &source_name, batch_size)
                .await
        })
        .await;
        if let Some(prom) = prometheus {
            prom.observe_data_feed_lease_duration(backend_label, started.elapsed().as_secs_f64());
        }
        res
    }

}

impl SqlStoreInner {
    pub(super) async fn insert_data_source_impl(&self, rec: &DataSourceRecord) -> Result<()> {
        let row_count = i64::try_from(rec.row_count).unwrap_or(i64::MAX);
        let byte_size = i64::try_from(rec.byte_size).unwrap_or(i64::MAX);
        let index_byte_size = i64::try_from(rec.index_byte_size).unwrap_or(i64::MAX);
        let index_format = if rec.index_format.trim().is_empty() {
            "elias_fano"
        } else {
            rec.index_format.as_str()
        };
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO data_sources (
                        id, name, namespace, format, file_path, sha256,
                        row_count, byte_size, headers_json, tags_json,
                        index_format, index_byte_size, created_at, updated_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                    "#,
                )
                .bind(&rec.id)
                .bind(&rec.name)
                .bind(&rec.namespace)
                .bind(&rec.format)
                .bind(&rec.file_path)
                .bind(&rec.sha256)
                .bind(row_count)
                .bind(byte_size)
                .bind(&rec.headers_json)
                .bind(&rec.tags_json)
                .bind(index_format)
                .bind(index_byte_size)
                .bind(fmt_ts(rec.created_at))
                .bind(fmt_ts(rec.updated_at))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO data_sources (
                        id, name, namespace, format, file_path, sha256,
                        row_count, byte_size, headers_json, tags_json,
                        index_format, index_byte_size, created_at, updated_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
                    "#,
                )
                .bind(&rec.id)
                .bind(&rec.name)
                .bind(&rec.namespace)
                .bind(&rec.format)
                .bind(&rec.file_path)
                .bind(&rec.sha256)
                .bind(row_count)
                .bind(byte_size)
                .bind(&rec.headers_json)
                .bind(&rec.tags_json)
                .bind(index_format)
                .bind(index_byte_size)
                .bind(rec.created_at)
                .bind(rec.updated_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_data_source_impl(&self, id_or_name: &str) -> Result<Option<DataSourceRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT id, name, namespace, format, file_path, sha256,
                           row_count, byte_size, headers_json, tags_json,
                           index_format, index_byte_size, created_at, updated_at
                    FROM data_sources
                    WHERE id = ?1 OR name = ?1
                    LIMIT 1
                    "#,
                )
                .bind(id_or_name)
                .fetch_optional(pool)
                .await?;
                row.map(|r| row_to_data_source_sqlite(&r)).transpose()
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT id, name, namespace, format, file_path, sha256,
                           row_count, byte_size, headers_json, tags_json,
                           index_format, index_byte_size, created_at, updated_at
                    FROM data_sources
                    WHERE id = $1 OR name = $1
                    LIMIT 1
                    "#,
                )
                .bind(id_or_name)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| row_to_data_source_postgres(&r)))
            }
        }
    }

    pub(super) async fn list_data_sources_impl(
        &self,
        namespace: Option<&str>,
        tag: Option<&str>,
    ) -> Result<Vec<DataSourceRecord>> {
        let ns_filter = namespace.map(str::trim).filter(|s| !s.is_empty());
        let tag_filter = tag.map(str::trim).filter(|s| !s.is_empty());

        let mut records = match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = if let Some(ns) = ns_filter {
                    sqlx::query(
                        r#"
                        SELECT id, name, namespace, format, file_path, sha256,
                               row_count, byte_size, headers_json, tags_json,
                               index_format, index_byte_size, created_at, updated_at
                        FROM data_sources
                        WHERE namespace = ?1
                        ORDER BY created_at DESC, name ASC
                        "#,
                    )
                    .bind(ns)
                    .fetch_all(pool)
                    .await?
                } else {
                    sqlx::query(
                        r#"
                        SELECT id, name, namespace, format, file_path, sha256,
                               row_count, byte_size, headers_json, tags_json,
                               index_format, index_byte_size, created_at, updated_at
                        FROM data_sources
                        ORDER BY created_at DESC, name ASC
                        "#,
                    )
                    .fetch_all(pool)
                    .await?
                };
                rows.iter()
                    .map(row_to_data_source_sqlite)
                    .collect::<Result<Vec<_>>>()?
            }
            SqlBackend::Postgres(pool) => {
                let rows = if let Some(ns) = ns_filter {
                    sqlx::query(
                        r#"
                        SELECT id, name, namespace, format, file_path, sha256,
                               row_count, byte_size, headers_json, tags_json,
                               index_format, index_byte_size, created_at, updated_at
                        FROM data_sources
                        WHERE namespace = $1
                        ORDER BY created_at DESC, name ASC
                        "#,
                    )
                    .bind(ns)
                    .fetch_all(pool)
                    .await?
                } else {
                    sqlx::query(
                        r#"
                        SELECT id, name, namespace, format, file_path, sha256,
                               row_count, byte_size, headers_json, tags_json,
                               index_format, index_byte_size, created_at, updated_at
                        FROM data_sources
                        ORDER BY created_at DESC, name ASC
                        "#,
                    )
                    .fetch_all(pool)
                    .await?
                };
                rows.iter().map(row_to_data_source_postgres).collect()
            }
        };

        if let Some(wanted_tag) = tag_filter {
            records.retain(|rec| {
                serde_json::from_str::<Vec<String>>(&rec.tags_json)
                    .map(|tags| tags.iter().any(|t| t == wanted_tag))
                    .unwrap_or(false)
            });
        }
        Ok(records)
    }

    pub(super) async fn update_data_source_impl(&self, rec: &DataSourceRecord) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    UPDATE data_sources
                    SET name = ?1, namespace = ?2, format = ?3, file_path = ?4, sha256 = ?5,
                        row_count = ?6, byte_size = ?7, headers_json = ?8, tags_json = ?9,
                        index_format = ?10, index_byte_size = ?11, updated_at = ?12
                    WHERE id = ?13
                    "#,
                )
                .bind(&rec.name)
                .bind(&rec.namespace)
                .bind(&rec.format)
                .bind(&rec.file_path)
                .bind(&rec.sha256)
                .bind(i64::try_from(rec.row_count).unwrap_or(i64::MAX))
                .bind(i64::try_from(rec.byte_size).unwrap_or(i64::MAX))
                .bind(&rec.headers_json)
                .bind(&rec.tags_json)
                .bind(&rec.index_format)
                .bind(i64::try_from(rec.index_byte_size).unwrap_or(i64::MAX))
                .bind(rec.updated_at.to_rfc3339())
                .bind(&rec.id)
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    UPDATE data_sources
                    SET name = $1, namespace = $2, format = $3, file_path = $4, sha256 = $5,
                        row_count = $6, byte_size = $7, headers_json = $8, tags_json = $9,
                        index_format = $10, index_byte_size = $11, updated_at = $12
                    WHERE id = $13
                    "#,
                )
                .bind(&rec.name)
                .bind(&rec.namespace)
                .bind(&rec.format)
                .bind(&rec.file_path)
                .bind(&rec.sha256)
                .bind(i64::try_from(rec.row_count).unwrap_or(i64::MAX))
                .bind(i64::try_from(rec.byte_size).unwrap_or(i64::MAX))
                .bind(&rec.headers_json)
                .bind(&rec.tags_json)
                .bind(&rec.index_format)
                .bind(i64::try_from(rec.index_byte_size).unwrap_or(i64::MAX))
                .bind(rec.updated_at)
                .bind(&rec.id)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn delete_data_source_impl(&self, id_or_name: &str) -> Result<Option<DataSourceRecord>> {
        let Some(existing) = self.get_data_source_impl(id_or_name).await? else {
            return Ok(None);
        };
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("DELETE FROM data_sources WHERE id = ?1")
                    .bind(&existing.id)
                    .execute(pool)
                    .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("DELETE FROM data_sources WHERE id = $1")
                    .bind(&existing.id)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(Some(existing))
    }

    pub(super) async fn count_data_sources_by_sha256_impl(&self, sha256: &str) -> Result<u64> {
        let cnt: i64 = match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("SELECT COUNT(*) AS cnt FROM data_sources WHERE sha256 = ?1")
                    .bind(sha256)
                    .fetch_one(pool)
                    .await?
                    .get("cnt")
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("SELECT COUNT(*) AS cnt FROM data_sources WHERE sha256 = $1")
                    .bind(sha256)
                    .fetch_one(pool)
                    .await?
                    .get("cnt")
            }
        };
        Ok(u64::try_from(cnt).unwrap_or(0))
    }

    pub(super) async fn is_data_source_in_active_run_impl(&self, sha256: &str) -> Result<bool> {
        let cnt: i64 = match &self.backend {
            SqlBackend::Sqlite(pool) => sqlx::query(
                r#"
                SELECT COUNT(*) AS cnt
                FROM data_feed_leases l
                INNER JOIN runs r ON r.run_id = l.run_id
                WHERE l.file_sha256 = ?1
                  AND r.state IN (
                    'Submitted', 'Compiling', 'Pending', 'Queued', 'Running',
                    '"Submitted"', '"Compiling"', '"Pending"', '"Queued"', '"Running"'
                  )
                "#,
            )
            .bind(sha256)
            .fetch_one(pool)
            .await?
            .get("cnt"),
            SqlBackend::Postgres(pool) => sqlx::query(
                r#"
                SELECT COUNT(*) AS cnt
                FROM data_feed_leases l
                INNER JOIN runs r ON r.run_id = l.run_id
                WHERE l.file_sha256 = $1
                  AND r.state IN (
                    'Submitted', 'Compiling', 'Pending', 'Queued', 'Running',
                    '"Submitted"', '"Compiling"', '"Pending"', '"Queued"', '"Running"'
                  )
                "#,
            )
            .bind(sha256)
            .fetch_one(pool)
            .await?
            .get("cnt"),
        };
        Ok(cnt > 0)
    }

    pub(super) async fn upsert_data_feed_lease_impl(&self, lease: &DataFeedLeaseRecord) -> Result<()> {
        let seed_i64 = lease.rng_seed as i64;
        let next_cursor_i64 = i64::try_from(lease.next_cursor).unwrap_or(i64::MAX);
        let total_i64 = i64::try_from(lease.total_scheduled).unwrap_or(i64::MAX);
        self.ensure_run_stub(&lease.run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO data_feed_leases (
                        run_id, source_name, file_sha256, rng_seed, next_cursor, total_scheduled, updated_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                    ON CONFLICT (run_id, source_name) DO UPDATE SET
                        file_sha256 = excluded.file_sha256,
                        rng_seed = excluded.rng_seed,
                        next_cursor = excluded.next_cursor,
                        total_scheduled = excluded.total_scheduled,
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(&lease.run_id)
                .bind(&lease.source_name)
                .bind(&lease.file_sha256)
                .bind(seed_i64)
                .bind(next_cursor_i64)
                .bind(total_i64)
                .bind(fmt_ts(lease.updated_at))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO data_feed_leases (
                        run_id, source_name, file_sha256, rng_seed, next_cursor, total_scheduled, updated_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (run_id, source_name) DO UPDATE SET
                        file_sha256 = EXCLUDED.file_sha256,
                        rng_seed = EXCLUDED.rng_seed,
                        next_cursor = EXCLUDED.next_cursor,
                        total_scheduled = EXCLUDED.total_scheduled,
                        updated_at = EXCLUDED.updated_at
                    "#,
                )
                .bind(&lease.run_id)
                .bind(&lease.source_name)
                .bind(&lease.file_sha256)
                .bind(seed_i64)
                .bind(next_cursor_i64)
                .bind(total_i64)
                .bind(lease.updated_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_data_feed_lease_impl(
        &self,
        run_id: &str,
        source_name: &str,
    ) -> Result<Option<DataFeedLeaseRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, source_name, file_sha256, rng_seed, next_cursor, total_scheduled, updated_at
                    FROM data_feed_leases
                    WHERE run_id = ?1 AND source_name = ?2
                    "#,
                )
                .bind(run_id)
                .bind(source_name)
                .fetch_optional(pool)
                .await?;
                row.map(|r| row_to_feed_lease_sqlite(&r)).transpose()
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, source_name, file_sha256, rng_seed, next_cursor, total_scheduled, updated_at
                    FROM data_feed_leases
                    WHERE run_id = $1 AND source_name = $2
                    "#,
                )
                .bind(run_id)
                .bind(source_name)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| row_to_feed_lease_postgres(&r)))
            }
        }
    }

    pub(super) async fn list_run_data_feed_leases_impl(
        &self,
        run_id: &str,
    ) -> Result<Vec<DataFeedLeaseRecord>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, source_name, file_sha256, rng_seed, next_cursor, total_scheduled, updated_at
                    FROM data_feed_leases
                    WHERE run_id = ?1
                    ORDER BY source_name ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                rows.iter().map(row_to_feed_lease_sqlite).collect()
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, source_name, file_sha256, rng_seed, next_cursor, total_scheduled, updated_at
                    FROM data_feed_leases
                    WHERE run_id = $1
                    ORDER BY source_name ASC
                    "#,
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows.iter().map(row_to_feed_lease_postgres).collect())
            }
        }
    }

    pub(super) async fn claim_data_feed_batch_impl(
        &self,
        run_id: &str,
        source_name: &str,
        batch_size: u64,
    ) -> Result<DataFeedBatchClaim> {
        let clamped_batch = i64::try_from(batch_size.max(1)).unwrap_or(i64::MAX);
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let mut conn = pool.acquire().await?;
                sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;
                let res: Result<DataFeedBatchClaim> = async {
                    let row = sqlx::query(
                        r#"
                        SELECT next_cursor, total_scheduled
                        FROM data_feed_leases
                        WHERE run_id = ?1 AND source_name = ?2
                        "#,
                    )
                    .bind(run_id)
                    .bind(source_name)
                    .fetch_optional(&mut *conn)
                    .await?;
                    let Some(row) = row else {
                        bail!(
                            "Data feed lease not found for run '{}' source '{}'",
                            run_id,
                            source_name
                        );
                    };
                    let prev_cursor_i64: i64 = row.get("next_cursor");
                    let total_i64: i64 = row.get("total_scheduled");
                    let prev_cursor = u64::try_from(prev_cursor_i64).unwrap_or(0);
                    let total_scheduled = u64::try_from(total_i64).unwrap_or(0);
                    if prev_cursor >= total_scheduled {
                        return Ok(DataFeedBatchClaim {
                            start_cursor: total_scheduled,
                            end_cursor: total_scheduled,
                            total_scheduled,
                            exhausted: true,
                        });
                    }
                    let new_cursor = prev_cursor
                        .saturating_add(u64::try_from(clamped_batch).unwrap_or(1))
                        .min(total_scheduled);
                    let new_cursor_i64 = i64::try_from(new_cursor).unwrap_or(i64::MAX);
                    sqlx::query(
                        r#"
                        UPDATE data_feed_leases
                        SET next_cursor = ?1, updated_at = ?2
                        WHERE run_id = ?3 AND source_name = ?4
                        "#,
                    )
                    .bind(new_cursor_i64)
                    .bind(fmt_ts(Utc::now()))
                    .bind(run_id)
                    .bind(source_name)
                    .execute(&mut *conn)
                    .await?;
                    Ok(DataFeedBatchClaim {
                        start_cursor: prev_cursor,
                        end_cursor: new_cursor,
                        total_scheduled,
                        exhausted: new_cursor >= total_scheduled,
                    })
                }
                .await;

                match res {
                    Ok(claim) => {
                        sqlx::query("COMMIT").execute(&mut *conn).await?;
                        Ok(claim)
                    }
                    Err(err) => {
                        let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                        Err(err)
                    }
                }
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    WITH prev AS (
                        SELECT run_id, source_name, next_cursor, total_scheduled
                        FROM data_feed_leases
                        WHERE run_id = $1 AND source_name = $2
                        FOR UPDATE
                    ),
                    upd AS (
                        UPDATE data_feed_leases d
                        SET next_cursor = LEAST(d.next_cursor + LEAST($3, GREATEST(d.total_scheduled - d.next_cursor, 0)), d.total_scheduled),
                            updated_at = NOW()
                        FROM prev
                        WHERE d.run_id = prev.run_id AND d.source_name = prev.source_name
                        RETURNING prev.next_cursor AS start_cursor,
                                  d.next_cursor AS end_cursor,
                                  d.total_scheduled AS total_scheduled
                    )
                    SELECT start_cursor, end_cursor, total_scheduled FROM upd
                    "#,
                )
                .bind(run_id)
                .bind(source_name)
                .bind(clamped_batch)
                .fetch_optional(pool)
                .await?;
                let Some(row) = row else {
                    bail!(
                        "Data feed lease not found for run '{}' source '{}'",
                        run_id,
                        source_name
                    );
                };
                let start_cursor = u64::try_from(row.get::<i64, _>("start_cursor")).unwrap_or(0);
                let end_cursor = u64::try_from(row.get::<i64, _>("end_cursor")).unwrap_or(0);
                let total_scheduled =
                    u64::try_from(row.get::<i64, _>("total_scheduled")).unwrap_or(0);
                Ok(DataFeedBatchClaim {
                    start_cursor,
                    end_cursor,
                    total_scheduled,
                    exhausted: end_cursor >= total_scheduled,
                })
            }
        }
    }

}

fn row_to_data_source_sqlite(r: &sqlx::sqlite::SqliteRow) -> Result<DataSourceRecord> {
    Ok(DataSourceRecord {
        id: r.get("id"),
        name: r.get("name"),
        namespace: r.get("namespace"),
        format: r.get("format"),
        file_path: r.get("file_path"),
        sha256: r.get("sha256"),
        row_count: u64::try_from(r.get::<i64, _>("row_count")).unwrap_or(0),
        byte_size: u64::try_from(r.get::<i64, _>("byte_size")).unwrap_or(0),
        headers_json: r.get("headers_json"),
        tags_json: r.get("tags_json"),
        index_format: r.get("index_format"),
        index_byte_size: u64::try_from(r.get::<i64, _>("index_byte_size")).unwrap_or(0),
        created_at: parse_ts(r.get("created_at"))?,
        updated_at: parse_ts(r.get("updated_at"))?,
    })
}

fn row_to_data_source_postgres(r: &sqlx::postgres::PgRow) -> DataSourceRecord {
    DataSourceRecord {
        id: r.get("id"),
        name: r.get("name"),
        namespace: r.get("namespace"),
        format: r.get("format"),
        file_path: r.get("file_path"),
        sha256: r.get("sha256"),
        row_count: u64::try_from(r.get::<i64, _>("row_count")).unwrap_or(0),
        byte_size: u64::try_from(r.get::<i64, _>("byte_size")).unwrap_or(0),
        headers_json: r.get("headers_json"),
        tags_json: r.get("tags_json"),
        index_format: r.get("index_format"),
        index_byte_size: u64::try_from(r.get::<i64, _>("index_byte_size")).unwrap_or(0),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}

fn row_to_feed_lease_sqlite(r: &sqlx::sqlite::SqliteRow) -> Result<DataFeedLeaseRecord> {
    Ok(DataFeedLeaseRecord {
        run_id: r.get("run_id"),
        source_name: r.get("source_name"),
        file_sha256: r.get("file_sha256"),
        rng_seed: r.get::<i64, _>("rng_seed") as u64,
        next_cursor: u64::try_from(r.get::<i64, _>("next_cursor")).unwrap_or(0),
        total_scheduled: u64::try_from(r.get::<i64, _>("total_scheduled")).unwrap_or(0),
        updated_at: parse_ts(r.get("updated_at"))?,
    })
}

fn row_to_feed_lease_postgres(r: &sqlx::postgres::PgRow) -> DataFeedLeaseRecord {
    DataFeedLeaseRecord {
        run_id: r.get("run_id"),
        source_name: r.get("source_name"),
        file_sha256: r.get("file_sha256"),
        rng_seed: r.get::<i64, _>("rng_seed") as u64,
        next_cursor: u64::try_from(r.get::<i64, _>("next_cursor")).unwrap_or(0),
        total_scheduled: u64::try_from(r.get::<i64, _>("total_scheduled")).unwrap_or(0),
        updated_at: r.get("updated_at"),
    }
}

