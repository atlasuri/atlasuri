mod cluster;
mod data_feeds;
mod helpers;
mod kv;
mod settings;
mod telemetry;
mod traits;
mod runs;
mod schema;
mod shards;

use helpers::{run_async, run_sync};
use schema::{init_postgres_schema, init_sqlite_schema};
use crate::engine::config::{
    DEFAULT_SQLITE_MAX_CONNECTIONS, StorageConfig, validate_db_max_connections,
};
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

/// Maximum uncompressed size (25 MiB) permitted for run-scoped artifacts in SQL storage.
pub const MAX_ARTIFACT_UNCOMPRESSED_BYTES: usize = 25 * 1024 * 1024;

/// Active SQL persistence engine selected at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageBackendKind {
    Sqlite,
    Postgres,
}

impl StorageBackendKind {
    /// Human-readable backend label reported by `/api/status` and logs.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sqlite => "SQLite",
            Self::Postgres => "PostgreSQL",
        }
    }
}

/// Normalized summary item returned by paginated `GET /api/v1/tests/runs` and MCP `list_runs`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunListItem {
    pub run_id: String,
    pub namespace: String,
    pub env: String,
    pub state: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    pub replayable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<crate::engine::state::RunProgress>,
}

/// Filter and pagination options for [`SqlStore::list_runs_paginated`].
#[derive(Debug, Clone, Default)]
pub struct RunListFilter {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub namespace: Option<String>,
    pub state: Option<String>,
    pub env: Option<String>,
    pub test_case_id: Option<String>,
    pub suite_run_id: Option<String>,
    pub schedule_id: Option<String>,
}

/// Paginated response envelope returned when query parameters are supplied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PaginatedRuns {
    pub items: Vec<RunListItem>,
    pub total: usize,
    pub limit: usize,
    pub offset: usize,
}

/// Summary report produced by [`SqlStore::prune_runs`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionPruneReport {
    pub scanned: usize,
    pub deleted: usize,
    pub skipped_active: usize,
}

/// Key under `server_settings` storing runtime-editable server concurrency limits.
pub const SETTING_CONCURRENCY_LIMITS: &str = "concurrency_limits";

/// Key under `server_settings` storing configured PostgreSQL / SQL storage pool sizing.
pub const SETTING_STORAGE_POOL: &str = "storage_pool";

/// Key under `server_settings` storing runtime-editable Arrow Flight step read limits.
pub const SETTING_FLIGHT_LIMITS: &str = "arrow_flight_limits";

/// Persisted concurrency limits record stored in `server_settings`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedConcurrencyLimits {
    pub max_concurrent_runs: usize,
    pub max_active_vus: u32,
    pub updated_at: DateTime<Utc>,
}

/// Persisted SQL storage pool sizing record stored in `server_settings` (applied on restart).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedStoragePoolSettings {
    pub db_max_connections: u32,
    pub updated_at: DateTime<Utc>,
}

/// Persisted Arrow Flight step read limits stored in `server_settings`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedFlightLimits {
    pub max_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub(super) enum SqlBackend {
    Sqlite(SqlitePool),
    Postgres(PgPool),
}

#[derive(Debug)]
pub(super) struct SqlStoreInner {
    pub(super) backend: SqlBackend,
    pub(super) data_dir: PathBuf,
    pub(super) max_connections: u32,
    pub(super) db_max_connections_override: bool,
    pub(super) db_max_connections_source: String,
}

/// Unified SQLite (local) and PostgreSQL (Kubernetes) persistence store.
#[derive(Clone, Debug)]
pub struct SqlStore {
    pub(super) inner: Arc<SqlStoreInner>,
}

impl SqlStore {
    /// Opens the SQL store synchronously (safe inside both sync code and any Tokio runtime).
    pub fn new(config: &StorageConfig) -> Result<Self> {
        let cfg = config.clone();
        run_sync(Self::connect_and_init(cfg))
    }

    /// Opens the SQL store asynchronously on the internal SQL runtime.
    #[hotpath::measure]
    pub async fn connect(config: &StorageConfig) -> Result<Self> {
        let cfg = config.clone();
        run_async(Self::connect_and_init(cfg)).await
    }

    #[hotpath::measure]
    async fn connect_and_init(config: StorageConfig) -> Result<Self> {
        validate_db_max_connections(config.db_max_connections).map_err(|e| anyhow!(e))?;

        let (backend, active_max_connections, source) = match config
            .database_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(url) if url.starts_with("postgres://") || url.starts_with("postgresql://") => {
                let target_max = config.db_max_connections;
                let mut pool = PgPoolOptions::new()
                    .max_connections(target_max)
                    .acquire_timeout(Duration::from_secs(5))
                    .connect(url)
                    .await
                    .with_context(|| "Failed to connect to PostgreSQL database")?;
                init_postgres_schema(&pool).await?;

                let mut active_max = target_max;
                let mut src = if config.db_max_connections_override {
                    "cli_or_env".to_string()
                } else {
                    "default".to_string()
                };

                if !config.db_max_connections_override
                    && let Ok(Some(row)) =
                        sqlx::query("SELECT value_json FROM server_settings WHERE key = $1")
                            .bind(SETTING_STORAGE_POOL)
                            .fetch_optional(&pool)
                            .await
                    && let Ok(value_json) = row.try_get::<String, _>("value_json")
                    && let Ok(persisted) =
                        serde_json::from_str::<PersistedStoragePoolSettings>(&value_json)
                    && validate_db_max_connections(persisted.db_max_connections).is_ok()
                {
                    src = "persisted".to_string();
                    if persisted.db_max_connections != target_max {
                        pool.close().await;
                        pool = PgPoolOptions::new()
                            .max_connections(persisted.db_max_connections)
                            .acquire_timeout(Duration::from_secs(5))
                            .connect(url)
                            .await
                            .with_context(
                                || "Failed to reconnect to PostgreSQL with persisted pool size",
                            )?;
                        active_max = persisted.db_max_connections;
                    }
                }

                (SqlBackend::Postgres(pool), active_max, src)
            }
            Some(url) if url.starts_with("sqlite:") => {
                if !config.data_dir.exists() {
                    fs::create_dir_all(&config.data_dir).with_context(|| {
                        format!("Failed to create data directory at {:?}", config.data_dir)
                    })?;
                }
                let active_max = if config.db_max_connections_override {
                    config.db_max_connections
                } else {
                    DEFAULT_SQLITE_MAX_CONNECTIONS
                };
                let src = if config.db_max_connections_override {
                    "cli_or_env".to_string()
                } else {
                    "default".to_string()
                };
                let opts = SqliteConnectOptions::from_str(url)
                    .with_context(|| format!("Invalid SQLite URL '{url}'"))?
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .busy_timeout(Duration::from_secs(10))
                    .foreign_keys(true);
                let pool = SqlitePoolOptions::new()
                    .max_connections(active_max)
                    .connect_with(opts)
                    .await
                    .with_context(|| format!("Failed to open SQLite database '{url}'"))?;
                init_sqlite_schema(&pool).await?;
                (SqlBackend::Sqlite(pool), active_max, src)
            }
            Some(other) => {
                bail!(
                    "Unsupported DATABASE_URL scheme '{}': expected postgres://, postgresql://, or sqlite:",
                    other.split(':').next().unwrap_or(other)
                );
            }
            None => {
                if !config.data_dir.exists() {
                    fs::create_dir_all(&config.data_dir).with_context(|| {
                        format!("Failed to create data directory at {:?}", config.data_dir)
                    })?;
                }
                let active_max = if config.db_max_connections_override {
                    config.db_max_connections
                } else {
                    DEFAULT_SQLITE_MAX_CONNECTIONS
                };
                let src = if config.db_max_connections_override {
                    "cli_or_env".to_string()
                } else {
                    "default".to_string()
                };
                let db_path = config.sqlite_path();
                let opts = SqliteConnectOptions::new()
                    .filename(&db_path)
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .busy_timeout(Duration::from_secs(10))
                    .foreign_keys(true);
                let pool = SqlitePoolOptions::new()
                    .max_connections(active_max)
                    .connect_with(opts)
                    .await
                    .with_context(|| format!("Failed to open SQLite database at {:?}", db_path))?;
                init_sqlite_schema(&pool).await?;
                (SqlBackend::Sqlite(pool), active_max, src)
            }
        };

        Ok(Self {
            inner: Arc::new(SqlStoreInner {
                backend,
                data_dir: config.data_dir,
                max_connections: active_max_connections,
                db_max_connections_override: config.db_max_connections_override,
                db_max_connections_source: source,
            }),
        })
    }

    /// Returns the root data directory (`master.key`, SQLite file).
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.inner.data_dir
    }

    /// Returns which SQL backend (`SQLite` or `PostgreSQL`) is active.
    #[must_use]
    pub fn backend_kind(&self) -> StorageBackendKind {
        match &self.inner.backend {
            SqlBackend::Sqlite(_) => StorageBackendKind::Sqlite,
            SqlBackend::Postgres(_) => StorageBackendKind::Postgres,
        }
    }

    /// Returns the active SQL connection pool `max_connections` cap initialized at startup.
    #[must_use]
    pub fn max_connections(&self) -> u32 {
        self.inner.max_connections
    }

    /// Returns `true` if `ATLASURI_DB_MAX_CONNECTIONS` or `--db-max-connections` overrode the pool size.
    #[must_use]
    pub fn db_max_connections_override(&self) -> bool {
        self.inner.db_max_connections_override
    }

    /// Returns the provenance of the active pool size (`"cli_or_env"`, `"persisted"`, or `"default"`).
    #[must_use]
    pub fn db_max_connections_source(&self) -> &str {
        &self.inner.db_max_connections_source
    }

    /// Returns live pool connection counts `(total_connections, idle_connections)`.
    #[must_use]
    pub fn pool_stats(&self) -> (u32, usize) {
        match &self.inner.backend {
            SqlBackend::Sqlite(pool) => (pool.size(), pool.num_idle()),
            SqlBackend::Postgres(pool) => (pool.size(), pool.num_idle()),
        }
    }

    /// Verifies database connectivity (`SELECT 1`).
    pub async fn ping_async(&self) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        run_async(async move { inner.ping_impl().await }).await
    }

    /// Synchronous health ping (`SELECT 1`).
    pub fn ping(&self) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        run_sync(async move { inner.ping_impl().await })
    }

    /// Checkpoints SQLite WAL cleanly on shutdown; no-op for PostgreSQL.
    pub fn flush(&self) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        run_sync(async move { inner.flush_impl().await })
    }
}

impl SqlStoreInner {
    async fn ping_impl(&self) -> Result<()> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("SELECT 1")
                    .execute(pool)
                    .await
                    .context("SQLite ping failed")?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("SELECT 1")
                    .execute(pool)
                    .await
                    .context("PostgreSQL ping failed")?;
            }
        }
        Ok(())
    }

    async fn flush_impl(&self) -> Result<()> {
        if let SqlBackend::Sqlite(pool) = &self.backend {
            sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
                .execute(pool)
                .await
                .context("SQLite WAL checkpoint failed")?;
        }
        Ok(())
    }

}



#[cfg(test)]
mod tests;
