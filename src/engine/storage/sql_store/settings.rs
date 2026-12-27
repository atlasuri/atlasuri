use super::helpers::{fmt_ts, parse_ts, run_async};
use super::{
    PersistedConcurrencyLimits, PersistedFlightLimits, PersistedStoragePoolSettings,
    SETTING_CONCURRENCY_LIMITS, SETTING_FLIGHT_LIMITS, SETTING_STORAGE_POOL, SqlBackend, SqlStore,
    SqlStoreInner,
};
use crate::engine::config::validate_db_max_connections;
use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::Row;
use std::sync::Arc;

impl SqlStore {
    /// Reads persisted runtime concurrency limits from `server_settings`.
    pub async fn get_concurrency_limits_async(&self) -> Result<Option<PersistedConcurrencyLimits>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.get_concurrency_limits_impl().await }).await
    }

    /// Upserts runtime concurrency limits into `server_settings`.
    pub async fn set_concurrency_limits_async(
        &self,
        max_concurrent_runs: usize,
        max_active_vus: u32,
        updated_at: DateTime<Utc>,
    ) -> Result<PersistedConcurrencyLimits> {
        crate::engine::config::validate_concurrency_limits(max_concurrent_runs, max_active_vus)
            .map_err(|e| anyhow::anyhow!(e))?;
        let inner = Arc::clone(&self.inner);
        run_async(async move {
            inner
                .set_concurrency_limits_impl(max_concurrent_runs, max_active_vus, updated_at)
                .await
        })
        .await
    }

    /// Reads persisted SQL storage pool sizing from `server_settings`.
    pub async fn get_storage_pool_settings_async(
        &self,
    ) -> Result<Option<PersistedStoragePoolSettings>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.get_storage_pool_settings_impl().await }).await
    }

    /// Reads persisted Arrow Flight step read limits from `server_settings`.
    pub async fn get_flight_limits_async(&self) -> Result<Option<PersistedFlightLimits>> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.get_flight_limits_impl().await }).await
    }

    /// Upserts Arrow Flight step read limits into `server_settings`.
    pub async fn set_flight_limits_async(
        &self,
        max_bytes: u64,
        max_rows: Option<usize>,
        updated_at: DateTime<Utc>,
    ) -> Result<PersistedFlightLimits> {
        crate::engine::config::validate_flight_limits(max_bytes, max_rows)
            .map_err(|e| anyhow::anyhow!(e))?;
        let inner = Arc::clone(&self.inner);
        run_async(async move {
            inner
                .set_flight_limits_impl(max_bytes, max_rows, updated_at)
                .await
        })
        .await
    }

    /// Upserts SQL storage pool sizing into `server_settings` (applied on server restart).
    pub async fn set_storage_pool_settings_async(
        &self,
        db_max_connections: u32,
        updated_at: DateTime<Utc>,
    ) -> Result<PersistedStoragePoolSettings> {
        validate_db_max_connections(db_max_connections).map_err(|e| anyhow::anyhow!(e))?;
        let inner = Arc::clone(&self.inner);
        run_async(async move {
            inner
                .set_storage_pool_settings_impl(db_max_connections, updated_at)
                .await
        })
        .await
    }

    /// Reads an arbitrary JSON setting row from `server_settings`.
    pub async fn get_server_setting_async(
        &self,
        key: &str,
    ) -> Result<Option<(String, DateTime<Utc>)>> {
        let inner = Arc::clone(&self.inner);
        let key = key.to_string();
        run_async(async move { inner.get_server_setting_impl(&key).await }).await
    }

    /// Upserts an arbitrary JSON setting row into `server_settings`.
    pub async fn set_server_setting_async(
        &self,
        key: &str,
        value_json: &str,
        updated_at: DateTime<Utc>,
    ) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let key = key.to_string();
        let value_json = value_json.to_string();
        run_async(async move {
            inner
                .set_server_setting_impl(&key, &value_json, updated_at)
                .await
        })
        .await
    }
}

impl SqlStoreInner {
    pub(super) async fn get_server_setting_impl(&self, key: &str) -> Result<Option<(String, DateTime<Utc>)>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    "SELECT value_json, updated_at FROM server_settings WHERE key = ?1",
                )
                .bind(key)
                .fetch_optional(pool)
                .await?;
                match row {
                    Some(r) => {
                        let ts = parse_ts(r.get("updated_at"))?;
                        Ok(Some((r.get("value_json"), ts)))
                    }
                    None => Ok(None),
                }
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT value_json, updated_at FROM server_settings WHERE key = $1",
                )
                .bind(key)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| (r.get("value_json"), r.get("updated_at"))))
            }
        }
    }

    pub(super) async fn set_server_setting_impl(
        &self,
        key: &str,
        value_json: &str,
        updated_at: DateTime<Utc>,
    ) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO server_settings (key, value_json, updated_at)
                    VALUES (?1, ?2, ?3)
                    ON CONFLICT(key) DO UPDATE SET
                        value_json = excluded.value_json,
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(key)
                .bind(value_json)
                .bind(fmt_ts(updated_at))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO server_settings (key, value_json, updated_at)
                    VALUES ($1, $2, $3)
                    ON CONFLICT(key) DO UPDATE SET
                        value_json = EXCLUDED.value_json,
                        updated_at = EXCLUDED.updated_at
                    "#,
                )
                .bind(key)
                .bind(value_json)
                .bind(updated_at)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn get_concurrency_limits_impl(&self) -> Result<Option<PersistedConcurrencyLimits>> {
        let Some((value_json, updated_at)) = self
            .get_server_setting_impl(SETTING_CONCURRENCY_LIMITS)
            .await?
        else {
            return Ok(None);
        };
        let mut parsed: PersistedConcurrencyLimits = serde_json::from_str(&value_json)
            .map_err(|e| anyhow::anyhow!("invalid persisted concurrency_limits JSON: {e}"))?;
        parsed.updated_at = updated_at;
        crate::engine::config::validate_concurrency_limits(
            parsed.max_concurrent_runs,
            parsed.max_active_vus,
        )
        .map_err(|e| anyhow::anyhow!(e))?;
        Ok(Some(parsed))
    }

    pub(super) async fn set_concurrency_limits_impl(
        &self,
        max_concurrent_runs: usize,
        max_active_vus: u32,
        updated_at: DateTime<Utc>,
    ) -> Result<PersistedConcurrencyLimits> {
        let record = PersistedConcurrencyLimits {
            max_concurrent_runs,
            max_active_vus,
            updated_at,
        };
        let value_json = serde_json::to_string(&record)?;
        self.set_server_setting_impl(SETTING_CONCURRENCY_LIMITS, &value_json, updated_at)
            .await?;
        Ok(record)
    }

    pub(super) async fn get_storage_pool_settings_impl(&self) -> Result<Option<PersistedStoragePoolSettings>> {
        let Some((value_json, updated_at)) =
            self.get_server_setting_impl(SETTING_STORAGE_POOL).await?
        else {
            return Ok(None);
        };
        let mut parsed: PersistedStoragePoolSettings = serde_json::from_str(&value_json)
            .map_err(|e| anyhow::anyhow!("invalid persisted storage_pool JSON: {e}"))?;
        parsed.updated_at = updated_at;
        validate_db_max_connections(parsed.db_max_connections).map_err(|e| anyhow::anyhow!(e))?;
        Ok(Some(parsed))
    }

    pub(super) async fn get_flight_limits_impl(&self) -> Result<Option<PersistedFlightLimits>> {
        let Some((value_json, updated_at)) =
            self.get_server_setting_impl(SETTING_FLIGHT_LIMITS).await?
        else {
            return Ok(None);
        };
        let mut parsed: PersistedFlightLimits = serde_json::from_str(&value_json)
            .map_err(|e| anyhow::anyhow!("invalid persisted arrow_flight_limits JSON: {e}"))?;
        parsed.updated_at = updated_at;
        crate::engine::config::validate_flight_limits(parsed.max_bytes, parsed.max_rows)
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(Some(parsed))
    }

    pub(super) async fn set_flight_limits_impl(
        &self,
        max_bytes: u64,
        max_rows: Option<usize>,
        updated_at: DateTime<Utc>,
    ) -> Result<PersistedFlightLimits> {
        let record = PersistedFlightLimits {
            max_bytes,
            max_rows,
            updated_at,
        };
        let value_json = serde_json::to_string(&record)?;
        self.set_server_setting_impl(SETTING_FLIGHT_LIMITS, &value_json, updated_at)
            .await?;
        Ok(record)
    }

    pub(super) async fn set_storage_pool_settings_impl(
        &self,
        db_max_connections: u32,
        updated_at: DateTime<Utc>,
    ) -> Result<PersistedStoragePoolSettings> {
        let record = PersistedStoragePoolSettings {
            db_max_connections,
            updated_at,
        };
        let value_json = serde_json::to_string(&record)?;
        self.set_server_setting_impl(SETTING_STORAGE_POOL, &value_json, updated_at)
            .await?;
        Ok(record)
    }
}
