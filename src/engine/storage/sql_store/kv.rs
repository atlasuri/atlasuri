use super::helpers::{escape_like_prefix, fmt_ts, parse_profile_key_parts, run_sync};
use super::{SqlBackend, SqlStore, SqlStoreInner};
use anyhow::Result;
use chrono::Utc;
use sqlx::Row;
use std::sync::Arc;

impl SqlStore {
    /// Inserts raw bytes under `key` (profiles or catalog entities).
    pub fn put_raw(&self, key: &str, value: &[u8]) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let key = key.to_string();
        let value = value.to_vec();
        run_sync(async move { inner.put_raw_impl(&key, &value).await })
    }

    /// Retrieves raw bytes stored under `key`.
    pub fn get_raw(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let inner = Arc::clone(&self.inner);
        let key = key.to_string();
        run_sync(async move { inner.get_raw_impl(&key).await })
    }

    /// Removes `key`, returning `true` if a value existed.
    pub fn delete_raw(&self, key: &str) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let key = key.to_string();
        run_sync(async move { inner.delete_raw_impl(&key).await })
    }

    /// Scans all key-value pairs whose UTF-8 key begins with `prefix`.
    pub fn scan_prefix_raw(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.to_string();
        run_sync(async move { inner.scan_prefix_raw_impl(&prefix).await })
    }

}

impl SqlStoreInner {
    pub(super) async fn ensure_run_stub(&self, run_id: &str) -> Result<()> {
        let now = Utc::now();
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (run_id, namespace, env, state, state_json, trace_mode, virtual_users, updated_at)
                    VALUES (?1, '', 'default', 'Unknown', '"Unknown"', 'full', 1, ?2)
                    ON CONFLICT (run_id) DO NOTHING
                    "#,
                )
                .bind(run_id)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (run_id, namespace, env, state, state_json, trace_mode, virtual_users, updated_at)
                    VALUES ($1, '', 'default', 'Unknown', '"Unknown"', 'full', 1, $2)
                    ON CONFLICT (run_id) DO NOTHING
                    "#,
                )
                .bind(run_id)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn put_raw_impl(&self, key: &str, value: &[u8]) -> Result<()> {
        let now = Utc::now();
        if key.starts_with("profile:") {
            let (env, kind, scope, name) = parse_profile_key_parts(key);
            match &self.backend {
                SqlBackend::Sqlite(pool) => {
                    sqlx::query(
                        r#"
                        INSERT INTO profiles (key_id, env, kind, scope, name, payload, updated_at)
                        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                        ON CONFLICT (key_id) DO UPDATE SET
                            env = excluded.env,
                            kind = excluded.kind,
                            scope = excluded.scope,
                            name = excluded.name,
                            payload = excluded.payload,
                            updated_at = excluded.updated_at
                        "#,
                    )
                    .bind(key)
                    .bind(env)
                    .bind(kind)
                    .bind(scope)
                    .bind(name)
                    .bind(value)
                    .bind(fmt_ts(now))
                    .execute(pool)
                    .await?;
                }
                SqlBackend::Postgres(pool) => {
                    sqlx::query(
                        r#"
                        INSERT INTO profiles (key_id, env, kind, scope, name, payload, updated_at)
                        VALUES ($1, $2, $3, $4, $5, $6, $7)
                        ON CONFLICT (key_id) DO UPDATE SET
                            env = EXCLUDED.env,
                            kind = EXCLUDED.kind,
                            scope = EXCLUDED.scope,
                            name = EXCLUDED.name,
                            payload = EXCLUDED.payload,
                            updated_at = EXCLUDED.updated_at
                        "#,
                    )
                    .bind(key)
                    .bind(env)
                    .bind(kind)
                    .bind(scope)
                    .bind(name)
                    .bind(value)
                    .bind(now)
                    .execute(pool)
                    .await?;
                }
            }
        } else {
            let entity_type = key.split(':').next().unwrap_or("kv");
            match &self.backend {
                SqlBackend::Sqlite(pool) => {
                    sqlx::query(
                        r#"
                        INSERT INTO catalog_records (key_id, entity_type, payload, updated_at)
                        VALUES (?1, ?2, ?3, ?4)
                        ON CONFLICT (key_id) DO UPDATE SET
                            entity_type = excluded.entity_type,
                            payload = excluded.payload,
                            updated_at = excluded.updated_at
                        "#,
                    )
                    .bind(key)
                    .bind(entity_type)
                    .bind(value)
                    .bind(fmt_ts(now))
                    .execute(pool)
                    .await?;
                }
                SqlBackend::Postgres(pool) => {
                    sqlx::query(
                        r#"
                        INSERT INTO catalog_records (key_id, entity_type, payload, updated_at)
                        VALUES ($1, $2, $3, $4)
                        ON CONFLICT (key_id) DO UPDATE SET
                            entity_type = EXCLUDED.entity_type,
                            payload = EXCLUDED.payload,
                            updated_at = EXCLUDED.updated_at
                        "#,
                    )
                    .bind(key)
                    .bind(entity_type)
                    .bind(value)
                    .bind(now)
                    .execute(pool)
                    .await?;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn get_raw_impl(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let is_profile = key.starts_with("profile:");
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let sql = if is_profile {
                    "SELECT payload FROM profiles WHERE key_id = ?1"
                } else {
                    "SELECT payload FROM catalog_records WHERE key_id = ?1"
                };
                let row = sqlx::query(sql).bind(key).fetch_optional(pool).await?;
                Ok(row.map(|r| r.get::<Vec<u8>, _>("payload")))
            }
            SqlBackend::Postgres(pool) => {
                let sql = if is_profile {
                    "SELECT payload FROM profiles WHERE key_id = $1"
                } else {
                    "SELECT payload FROM catalog_records WHERE key_id = $1"
                };
                let row = sqlx::query(sql).bind(key).fetch_optional(pool).await?;
                Ok(row.map(|r| r.get::<Vec<u8>, _>("payload")))
            }
        }
    }

    pub(super) async fn delete_raw_impl(&self, key: &str) -> Result<bool> {
        let is_profile = key.starts_with("profile:");
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let sql = if is_profile {
                    "DELETE FROM profiles WHERE key_id = ?1"
                } else {
                    "DELETE FROM catalog_records WHERE key_id = ?1"
                };
                let res = sqlx::query(sql).bind(key).execute(pool).await?;
                Ok(res.rows_affected() > 0)
            }
            SqlBackend::Postgres(pool) => {
                let sql = if is_profile {
                    "DELETE FROM profiles WHERE key_id = $1"
                } else {
                    "DELETE FROM catalog_records WHERE key_id = $1"
                };
                let res = sqlx::query(sql).bind(key).execute(pool).await?;
                Ok(res.rows_affected() > 0)
            }
        }
    }

    pub(super) async fn scan_prefix_raw_impl(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let pattern = escape_like_prefix(prefix);
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = if prefix.starts_with("profile:") {
                    sqlx::query(
                        "SELECT key_id, payload FROM profiles WHERE key_id LIKE ?1 ESCAPE '\\' ORDER BY key_id ASC",
                    )
                    .bind(&pattern)
                    .fetch_all(pool)
                    .await?
                } else if prefix.is_empty() {
                    sqlx::query(
                        "SELECT key_id, payload FROM profiles UNION ALL SELECT key_id, payload FROM catalog_records ORDER BY key_id ASC",
                    )
                    .fetch_all(pool)
                    .await?
                } else {
                    sqlx::query(
                        "SELECT key_id, payload FROM catalog_records WHERE key_id LIKE ?1 ESCAPE '\\' ORDER BY key_id ASC",
                    )
                    .bind(&pattern)
                    .fetch_all(pool)
                    .await?
                };
                Ok(rows
                    .into_iter()
                    .map(|r| (r.get::<String, _>("key_id"), r.get::<Vec<u8>, _>("payload")))
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = if prefix.starts_with("profile:") {
                    sqlx::query(
                        "SELECT key_id, payload FROM profiles WHERE key_id LIKE $1 ESCAPE '\\' ORDER BY key_id ASC",
                    )
                    .bind(&pattern)
                    .fetch_all(pool)
                    .await?
                } else if prefix.is_empty() {
                    sqlx::query(
                        "SELECT key_id, payload FROM profiles UNION ALL SELECT key_id, payload FROM catalog_records ORDER BY key_id ASC",
                    )
                    .fetch_all(pool)
                    .await?
                } else {
                    sqlx::query(
                        "SELECT key_id, payload FROM catalog_records WHERE key_id LIKE $1 ESCAPE '\\' ORDER BY key_id ASC",
                    )
                    .bind(&pattern)
                    .fetch_all(pool)
                    .await?
                };
                Ok(rows
                    .into_iter()
                    .map(|r| (r.get::<String, _>("key_id"), r.get::<Vec<u8>, _>("payload")))
                    .collect())
            }
        }
    }

}
