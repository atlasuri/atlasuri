use crate::admin::metrics::PrometheusMetrics;
use crate::engine::config::{
    DEFAULT_SQLITE_MAX_CONNECTIONS, StorageConfig, validate_db_max_connections,
};
use crate::engine::state::{StepResult, StepStatus};
use crate::engine::storage::{
    ArtifactStore, ControlPlaneStore, DataFeedBatchClaim, DataFeedLeaseRecord, DataSourceRecord,
    ManagerRecord, MetricBucketRecord, MetricsStore, RunArtifactRecord, RunShardRecord,
    StepTraceRecord, WorkerRecord,
};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{QueryBuilder, Row};
use std::fs;
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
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
enum SqlBackend {
    Sqlite(SqlitePool),
    Postgres(PgPool),
}

#[derive(Debug)]
struct SqlStoreInner {
    backend: SqlBackend,
    data_dir: PathBuf,
    max_connections: u32,
    db_max_connections_override: bool,
    db_max_connections_source: String,
}

/// Unified SQLite (local) and PostgreSQL (Kubernetes) persistence store.
#[derive(Clone, Debug)]
pub struct SqlStore {
    inner: Arc<SqlStoreInner>,
}

fn sql_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("atlasuri-sql")
            .enable_all()
            .build()
            .expect("failed to initialize atlasuri SQL runtime")
    })
}

fn run_sync<F, T>(fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    sql_runtime().spawn(async move {
        let res = fut.await;
        let _ = tx.send(res);
    });
    rx.recv()
        .map_err(|_| anyhow!("SQL runtime worker channel closed unexpectedly"))?
}

async fn run_async<F, T>(fut: F) -> Result<T>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    sql_runtime()
        .spawn(fut)
        .await
        .map_err(|e| anyhow!("SQL runtime task failed: {e}"))?
}

fn fmt_ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn parse_ts(s: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .with_context(|| format!("invalid RFC3339 timestamp '{s}'"))
}

fn parse_opt_ts(s: Option<String>) -> Option<DateTime<Utc>> {
    s.as_deref()
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn parse_optional_datetime(val: Option<&serde_json::Value>) -> Option<DateTime<Utc>> {
    val.and_then(|v| v.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn escape_like_prefix(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 2);
    for ch in prefix.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            c => out.push(c),
        }
    }
    out.push('%');
    out
}

fn normalize_state_fields(state_json: &str) -> (String, Option<String>) {
    match serde_json::from_str::<serde_json::Value>(state_json) {
        Ok(serde_json::Value::String(s)) => (s, None),
        Ok(serde_json::Value::Object(map)) => {
            if let Some(reason_val) = map.get("Failed") {
                let reason = reason_val
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| reason_val.to_string());
                ("Failed".to_string(), Some(reason))
            } else if let Some((first_key, _)) = map.iter().next() {
                (first_key.clone(), None)
            } else {
                ("Unknown".to_string(), None)
            }
        }
        _ => ("Unknown".to_string(), None),
    }
}

fn parse_profile_key_parts(key: &str) -> (String, String, String, String) {
    let rest = key.strip_prefix("profile:").unwrap_or(key);
    let mut parts = rest.splitn(3, ':');
    let env = parts.next().unwrap_or("default").to_string();
    let kind = parts.next().unwrap_or("unknown").to_string();
    let tail = parts.next().unwrap_or("");
    if kind == "variables"
        && let Some((scope, name)) = tail.split_once(':')
    {
        return (env, kind, scope.to_string(), name.to_string());
    }
    (env, kind, String::new(), tail.to_string())
}

struct NormalizedFilters {
    ns_exact: Option<String>,
    ns_like: Option<String>,
    state_mode: Option<StateFilterMode>,
    env_lower: Option<String>,
    test_case_id: Option<String>,
    suite_run_id: Option<String>,
    schedule_id: Option<String>,
    limit: i64,
    offset: i64,
}

enum StateFilterMode {
    Active,
    ExactLower(String),
}

impl NormalizedFilters {
    fn from_filter(filter: &RunListFilter) -> Self {
        let ns_trimmed = filter
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let ns_exact = ns_trimmed.map(ToOwned::to_owned);
        let ns_like = ns_trimmed.map(|s| escape_like_prefix(&format!("{s}/")));

        let state_mode = filter
            .state
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                let lower = s.to_ascii_lowercase();
                if lower == "active" {
                    StateFilterMode::Active
                } else {
                    StateFilterMode::ExactLower(lower)
                }
            });

        let norm_opt = |v: &Option<String>| {
            v.as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        };

        let limit = filter.limit.unwrap_or(50).clamp(1, 500) as i64;
        let offset = filter.offset.unwrap_or(0) as i64;

        Self {
            ns_exact,
            ns_like,
            state_mode,
            env_lower: norm_opt(&filter.env).map(|s| s.to_ascii_lowercase()),
            test_case_id: norm_opt(&filter.test_case_id),
            suite_run_id: norm_opt(&filter.suite_run_id),
            schedule_id: norm_opt(&filter.schedule_id),
            limit,
            offset,
        }
    }
}

struct ParsedPlanMeta {
    namespace: String,
    env: String,
    trace_mode: String,
    virtual_users: i32,
    submitted_at: Option<DateTime<Utc>>,
    replayed_from_run_id: Option<String>,
    test_case_id: Option<String>,
    test_case_version: Option<i32>,
    suite_run_id: Option<String>,
    schedule_id: Option<String>,
}

impl ParsedPlanMeta {
    fn from_plan_json(plan_json: &str) -> Self {
        let val: serde_json::Value =
            serde_json::from_str(plan_json).unwrap_or(serde_json::Value::Null);
        let namespace = val
            .get("namespace")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let env = val
            .pointer("/config/env")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        let trace_mode = val
            .pointer("/config/trace_mode")
            .and_then(|v| v.as_str())
            .unwrap_or("full")
            .to_string();
        let virtual_users = val
            .pointer("/config/virtual_users")
            .and_then(|v| v.as_i64())
            .and_then(|n| i32::try_from(n).ok())
            .unwrap_or(1);
        let submitted_at = parse_optional_datetime(val.pointer("/metadata/submitted_at"));
        let replayed_from_run_id = val
            .pointer("/metadata/replayed_from_run_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let test_case_id = val
            .pointer("/metadata/test_case_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let test_case_version = val
            .pointer("/metadata/test_case_version")
            .and_then(|v| v.as_i64())
            .and_then(|n| i32::try_from(n).ok());
        let suite_run_id = val
            .pointer("/metadata/suite_run_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let schedule_id = val
            .pointer("/metadata/schedule_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);

        Self {
            namespace,
            env,
            trace_mode,
            virtual_users,
            submitted_at,
            replayed_from_run_id,
            test_case_id,
            test_case_version,
            suite_run_id,
            schedule_id,
        }
    }
}

struct ParsedStepTraceFields {
    iteration: i64,
    task_id: String,
    step_name: String,
    retry_attempt: i32,
    status: String,
    latency_ms: i64,
    executed_at: DateTime<Utc>,
}

impl ParsedStepTraceFields {
    fn from_value(value: &str) -> Self {
        if let Ok(sr) = serde_json::from_str::<StepResult>(value) {
            let status = match sr.status {
                StepStatus::Skipped(_) => "Skipped".to_string(),
                StepStatus::Success => "Success".to_string(),
                StepStatus::Failed(_) => "Failed".to_string(),
            };
            return Self {
                iteration: i64::try_from(sr.iteration).unwrap_or(i64::MAX),
                task_id: sr.task_id,
                step_name: sr.step_name,
                retry_attempt: i32::try_from(sr.retry_attempt).unwrap_or(i32::MAX),
                status,
                latency_ms: i64::try_from(sr.latency_ms).unwrap_or(i64::MAX),
                executed_at: sr.executed_at,
            };
        }
        Self {
            iteration: 0,
            task_id: String::new(),
            step_name: String::new(),
            retry_attempt: 1,
            status: "Context".to_string(),
            latency_ms: 0,
            executed_at: Utc::now(),
        }
    }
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

    /// Stores a run state machine entry.
    #[hotpath::measure]
    pub fn set_run_state(&self, run_id: &str, state_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let state_json = state_json.to_string();
        run_sync(async move { inner.set_run_state_impl(&run_id, &state_json).await })
    }

    /// Retrieves a run state machine entry.
    #[hotpath::measure]
    pub fn get_run_state(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_state_impl(&run_id).await })
    }

    /// Persists a `StepResult` trace or VU context entry under `step_traces`.
    pub fn set_vu_context(&self, run_id: &str, vu_id: u32, key: &str, value: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let key = key.to_string();
        let value = value.to_string();
        run_sync(async move {
            inner
                .set_vu_context_impl(&run_id, vu_id, &key, &value)
                .await
        })
    }

    /// Retrieves a persisted `StepResult` or VU context entry by key.
    pub fn get_vu_context(&self, run_id: &str, vu_id: u32, key: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let key = key.to_string();
        run_sync(async move { inner.get_vu_context_impl(&run_id, vu_id, &key).await })
    }

    /// Persists a compiled execution plan for `run_id`.
    #[hotpath::measure]
    pub fn store_run(&self, run_id: &str, plan_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let plan_json = plan_json.to_string();
        run_sync(async move { inner.store_run_impl(&run_id, &plan_json).await })
    }

    /// Retrieves the compiled execution plan JSON for `run_id`.
    pub fn get_run(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_impl(&run_id).await })
    }

    /// Lists all stored run IDs.
    #[hotpath::measure]
    pub fn list_runs(&self) -> Result<Vec<String>> {
        let inner = Arc::clone(&self.inner);
        run_sync(async move { inner.list_runs_impl().await })
    }

    /// Retrieves all persisted `StepResult` JSON rows for `run_id`.
    pub fn get_run_results(&self, run_id: &str) -> Result<Vec<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_results_impl(&run_id).await })
    }

    /// Stores run-level operational telemetry metadata (`meta_json`).
    pub fn set_run_meta(&self, run_id: &str, meta_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let meta_json = meta_json.to_string();
        run_sync(async move { inner.set_run_meta_impl(&run_id, &meta_json).await })
    }

    /// Retrieves run-level operational telemetry metadata (`meta_json`).
    pub fn get_run_meta(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_meta_impl(&run_id).await })
    }

    /// Stores the pre-aggregated `RunSummary` JSON for `run_id`.
    pub fn set_run_summary(&self, run_id: &str, summary_json: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let summary_json = summary_json.to_string();
        run_sync(async move { inner.set_run_summary_impl(&run_id, &summary_json).await })
    }

    /// Retrieves the pre-aggregated `RunSummary` JSON for `run_id`.
    pub fn get_run_summary(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_summary_impl(&run_id).await })
    }

    /// Persists the raw source YAML script for `run_id`.
    pub fn store_run_yaml(&self, run_id: &str, yaml_content: &str) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        let yaml_content = yaml_content.to_string();
        run_sync(async move { inner.store_run_yaml_impl(&run_id, &yaml_content).await })
    }

    /// Retrieves the persisted raw source YAML script for `run_id`.
    pub fn get_run_yaml(&self, run_id: &str) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.get_run_yaml_impl(&run_id).await })
    }

    /// Inspects metadata, state, env, timestamps, and YAML replayability for a single run.
    pub fn inspect_run_summary(&self, run_id: &str) -> Result<RunListItem> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.inspect_run_summary_impl(&run_id).await })
    }

    /// Lists runs newest-first with SQL-indexed filtering and `(limit, offset)` pagination.
    pub fn list_runs_paginated(&self, filter: &RunListFilter) -> Result<PaginatedRuns> {
        let inner = Arc::clone(&self.inner);
        let filter = filter.clone();
        run_sync(async move { inner.list_runs_paginated_impl(&filter).await })
    }

    /// Deletes a run and its cascaded traces/shards/buckets/artifacts without touching profiles or catalog records.
    pub fn delete_run(&self, run_id: &str) -> Result<bool> {
        let inner = Arc::clone(&self.inner);
        let run_id = run_id.to_string();
        run_sync(async move { inner.delete_run_impl(&run_id).await })
    }

    /// Prunes non-active runs older than `ttl` and oldest excess runs beyond `max_runs`.
    pub fn prune_runs(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        let inner = Arc::clone(&self.inner);
        run_sync(async move { inner.prune_runs_impl(ttl, max_runs, now).await })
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

    async fn ensure_run_stub(&self, run_id: &str) -> Result<()> {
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

    async fn put_raw_impl(&self, key: &str, value: &[u8]) -> Result<()> {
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

    async fn get_raw_impl(&self, key: &str) -> Result<Option<Vec<u8>>> {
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

    async fn delete_raw_impl(&self, key: &str) -> Result<bool> {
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

    async fn scan_prefix_raw_impl(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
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

    async fn store_run_impl(&self, run_id: &str, plan_json: &str) -> Result<()> {
        let meta = ParsedPlanMeta::from_plan_json(plan_json);
        let now = Utc::now();
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (
                        run_id, namespace, env, state, state_json, trace_mode, virtual_users,
                        plan_json, replayed_from_run_id, test_case_id, test_case_version,
                        suite_run_id, schedule_id, submitted_at, updated_at
                    )
                    VALUES (?1, ?2, ?3, 'Submitted', '"Submitted"', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                    ON CONFLICT (run_id) DO UPDATE SET
                        namespace = excluded.namespace,
                        env = excluded.env,
                        trace_mode = excluded.trace_mode,
                        virtual_users = excluded.virtual_users,
                        plan_json = excluded.plan_json,
                        replayed_from_run_id = COALESCE(excluded.replayed_from_run_id, runs.replayed_from_run_id),
                        test_case_id = COALESCE(excluded.test_case_id, runs.test_case_id),
                        test_case_version = COALESCE(excluded.test_case_version, runs.test_case_version),
                        suite_run_id = COALESCE(excluded.suite_run_id, runs.suite_run_id),
                        schedule_id = COALESCE(excluded.schedule_id, runs.schedule_id),
                        submitted_at = COALESCE(excluded.submitted_at, runs.submitted_at),
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(&meta.namespace)
                .bind(&meta.env)
                .bind(&meta.trace_mode)
                .bind(meta.virtual_users)
                .bind(plan_json)
                .bind(&meta.replayed_from_run_id)
                .bind(&meta.test_case_id)
                .bind(meta.test_case_version)
                .bind(&meta.suite_run_id)
                .bind(&meta.schedule_id)
                .bind(meta.submitted_at.map(fmt_ts))
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (
                        run_id, namespace, env, state, state_json, trace_mode, virtual_users,
                        plan_json, replayed_from_run_id, test_case_id, test_case_version,
                        suite_run_id, schedule_id, submitted_at, updated_at
                    )
                    VALUES ($1, $2, $3, 'Submitted', '"Submitted"', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT (run_id) DO UPDATE SET
                        namespace = EXCLUDED.namespace,
                        env = EXCLUDED.env,
                        trace_mode = EXCLUDED.trace_mode,
                        virtual_users = EXCLUDED.virtual_users,
                        plan_json = EXCLUDED.plan_json,
                        replayed_from_run_id = COALESCE(EXCLUDED.replayed_from_run_id, runs.replayed_from_run_id),
                        test_case_id = COALESCE(EXCLUDED.test_case_id, runs.test_case_id),
                        test_case_version = COALESCE(EXCLUDED.test_case_version, runs.test_case_version),
                        suite_run_id = COALESCE(EXCLUDED.suite_run_id, runs.suite_run_id),
                        schedule_id = COALESCE(EXCLUDED.schedule_id, runs.schedule_id),
                        submitted_at = COALESCE(EXCLUDED.submitted_at, runs.submitted_at),
                        updated_at = EXCLUDED.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(&meta.namespace)
                .bind(&meta.env)
                .bind(&meta.trace_mode)
                .bind(meta.virtual_users)
                .bind(plan_json)
                .bind(&meta.replayed_from_run_id)
                .bind(&meta.test_case_id)
                .bind(meta.test_case_version)
                .bind(&meta.suite_run_id)
                .bind(&meta.schedule_id)
                .bind(meta.submitted_at)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    async fn get_run_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT plan_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("plan_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT plan_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("plan_json")))
            }
        }
    }

    async fn set_run_state_impl(&self, run_id: &str, state_json: &str) -> Result<()> {
        let (state, state_reason) = normalize_state_fields(state_json);
        let now = Utc::now();
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (run_id, namespace, env, state, state_reason, state_json, trace_mode, virtual_users, updated_at)
                    VALUES (?1, '', 'default', ?2, ?3, ?4, 'full', 1, ?5)
                    ON CONFLICT (run_id) DO UPDATE SET
                        state = excluded.state,
                        state_reason = excluded.state_reason,
                        state_json = excluded.state_json,
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(state)
                .bind(state_reason)
                .bind(state_json)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    INSERT INTO runs (run_id, namespace, env, state, state_reason, state_json, trace_mode, virtual_users, updated_at)
                    VALUES ($1, '', 'default', $2, $3, $4, 'full', 1, $5)
                    ON CONFLICT (run_id) DO UPDATE SET
                        state = EXCLUDED.state,
                        state_reason = EXCLUDED.state_reason,
                        state_json = EXCLUDED.state_json,
                        updated_at = EXCLUDED.updated_at
                    "#,
                )
                .bind(run_id)
                .bind(state)
                .bind(state_reason)
                .bind(state_json)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    async fn get_run_state_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT state_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("state_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT state_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("state_json")))
            }
        }
    }

    async fn set_run_meta_impl(&self, run_id: &str, meta_json: &str) -> Result<()> {
        let meta_val: serde_json::Value =
            serde_json::from_str(meta_json).unwrap_or(serde_json::Value::Null);
        let started_at = parse_optional_datetime(meta_val.get("started_at"));
        let completed_at = parse_optional_datetime(meta_val.get("completed_at"));
        let elapsed_ms = meta_val.get("elapsed_ms").and_then(|v| v.as_i64());
        let now = Utc::now();

        self.ensure_run_stub(run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET meta_json = ?2,
                        started_at = COALESCE(?3, started_at),
                        completed_at = COALESCE(?4, completed_at),
                        elapsed_ms = COALESCE(?5, elapsed_ms),
                        updated_at = ?6
                    WHERE run_id = ?1
                    "#,
                )
                .bind(run_id)
                .bind(meta_json)
                .bind(started_at.map(fmt_ts))
                .bind(completed_at.map(fmt_ts))
                .bind(elapsed_ms)
                .bind(fmt_ts(now))
                .execute(pool)
                .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query(
                    r#"
                    UPDATE runs
                    SET meta_json = $2,
                        started_at = COALESCE($3, started_at),
                        completed_at = COALESCE($4, completed_at),
                        elapsed_ms = COALESCE($5, elapsed_ms),
                        updated_at = $6
                    WHERE run_id = $1
                    "#,
                )
                .bind(run_id)
                .bind(meta_json)
                .bind(started_at)
                .bind(completed_at)
                .bind(elapsed_ms)
                .bind(now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    async fn get_run_meta_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT meta_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("meta_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT meta_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("meta_json")))
            }
        }
    }

    async fn set_run_summary_impl(&self, run_id: &str, summary_json: &str) -> Result<()> {
        let now = Utc::now();
        self.ensure_run_stub(run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("UPDATE runs SET summary_json = ?2, updated_at = ?3 WHERE run_id = ?1")
                    .bind(run_id)
                    .bind(summary_json)
                    .bind(fmt_ts(now))
                    .execute(pool)
                    .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("UPDATE runs SET summary_json = $2, updated_at = $3 WHERE run_id = $1")
                    .bind(run_id)
                    .bind(summary_json)
                    .bind(now)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(())
    }

    async fn get_run_summary_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT summary_json FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("summary_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT summary_json FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("summary_json")))
            }
        }
    }

    async fn store_run_yaml_impl(&self, run_id: &str, yaml_content: &str) -> Result<()> {
        let now = Utc::now();
        self.ensure_run_stub(run_id).await?;
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                sqlx::query("UPDATE runs SET yaml_source = ?2, updated_at = ?3 WHERE run_id = ?1")
                    .bind(run_id)
                    .bind(yaml_content)
                    .bind(fmt_ts(now))
                    .execute(pool)
                    .await?;
            }
            SqlBackend::Postgres(pool) => {
                sqlx::query("UPDATE runs SET yaml_source = $2, updated_at = $3 WHERE run_id = $1")
                    .bind(run_id)
                    .bind(yaml_content)
                    .bind(now)
                    .execute(pool)
                    .await?;
            }
        }
        Ok(())
    }

    async fn get_run_yaml_impl(&self, run_id: &str) -> Result<Option<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query("SELECT yaml_source FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("yaml_source")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query("SELECT yaml_source FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(pool)
                    .await?;
                Ok(row.and_then(|r| r.get::<Option<String>, _>("yaml_source")))
            }
        }
    }

    async fn set_vu_context_impl(
        &self,
        run_id: &str,
        vu_id: u32,
        key: &str,
        value: &str,
    ) -> Result<()> {
        self.ensure_run_stub(run_id).await?;
        let trace_key = format!("vu:{vu_id}:{key}");
        let fields = ParsedStepTraceFields::from_value(value);
        let trace = StepTraceRecord {
            run_id: run_id.to_string(),
            trace_key,
            vu_id,
            iteration: u64::try_from(fields.iteration).unwrap_or(0),
            task_id: fields.task_id,
            step_name: fields.step_name,
            retry_attempt: u32::try_from(fields.retry_attempt).unwrap_or(1),
            status: fields.status,
            latency_ms: u64::try_from(fields.latency_ms).unwrap_or(0),
            executed_at: fields.executed_at,
            result_json: value.to_string(),
            shard_id: String::new(),
            shard_epoch: 1,
        };
        self.insert_step_trace_impl(&trace).await
    }

    async fn get_vu_context_impl(
        &self,
        run_id: &str,
        vu_id: u32,
        key: &str,
    ) -> Result<Option<String>> {
        let trace_key = format!("vu:{vu_id}:{key}");
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = ?1 AND trace_key = ?2",
                )
                .bind(run_id)
                .bind(trace_key)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| r.get::<String, _>("result_json")))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = $1 AND trace_key = $2",
                )
                .bind(run_id)
                .bind(trace_key)
                .fetch_optional(pool)
                .await?;
                Ok(row.map(|r| r.get::<String, _>("result_json")))
            }
        }
    }

    async fn get_run_results_impl(&self, run_id: &str) -> Result<Vec<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = ?1 AND status != 'Context' ORDER BY id ASC",
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("result_json"))
                    .filter(|s| s.contains("\"task_id\"") && s.contains("\"status\""))
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT result_json FROM step_traces WHERE run_id = $1 AND status != 'Context' ORDER BY id ASC",
                )
                .bind(run_id)
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("result_json"))
                    .filter(|s| s.contains("\"task_id\"") && s.contains("\"status\""))
                    .collect())
            }
        }
    }

    async fn list_runs_impl(&self) -> Result<Vec<String>> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT run_id FROM runs WHERE plan_json IS NOT NULL AND plan_json != '' ORDER BY run_id ASC",
                )
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("run_id"))
                    .collect())
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT run_id FROM runs WHERE plan_json IS NOT NULL AND plan_json != '' ORDER BY run_id ASC",
                )
                .fetch_all(pool)
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.get::<String, _>("run_id"))
                    .collect())
            }
        }
    }

    async fn inspect_run_summary_impl(&self, run_id: &str) -> Result<RunListItem> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, namespace, env, state_json, started_at, completed_at,
                           submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
                           test_case_id, test_case_version, suite_run_id, schedule_id
                    FROM runs WHERE run_id = ?1
                    "#,
                )
                .bind(run_id)
                .fetch_optional(pool)
                .await?;
                let Some(r) = row else {
                    return Ok(empty_run_list_item(run_id));
                };
                Ok(row_to_run_list_item_sqlite(&r))
            }
            SqlBackend::Postgres(pool) => {
                let row = sqlx::query(
                    r#"
                    SELECT run_id, namespace, env, state_json, started_at, completed_at,
                           submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
                           test_case_id, test_case_version, suite_run_id, schedule_id
                    FROM runs WHERE run_id = $1
                    "#,
                )
                .bind(run_id)
                .fetch_optional(pool)
                .await?;
                let Some(r) = row else {
                    return Ok(empty_run_list_item(run_id));
                };
                Ok(row_to_run_list_item_postgres(&r))
            }
        }
    }

    async fn list_runs_paginated_impl(&self, filter: &RunListFilter) -> Result<PaginatedRuns> {
        let nf = NormalizedFilters::from_filter(filter);
        match &self.backend {
            SqlBackend::Sqlite(pool) => list_runs_paginated_sqlite(pool, &nf).await,
            SqlBackend::Postgres(pool) => list_runs_paginated_postgres(pool, &nf).await,
        }
    }

    async fn delete_run_impl(&self, run_id: &str) -> Result<bool> {
        match &self.backend {
            SqlBackend::Sqlite(pool) => {
                let res = sqlx::query("DELETE FROM runs WHERE run_id = ?1")
                    .bind(run_id)
                    .execute(pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
            SqlBackend::Postgres(pool) => {
                let res = sqlx::query("DELETE FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .execute(pool)
                    .await?;
                Ok(res.rows_affected() > 0)
            }
        }
    }

    async fn prune_runs_impl(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        let ttl_chrono =
            ttl.map(|d| chrono::Duration::from_std(d).unwrap_or(chrono::Duration::MAX));

        type PruneCandidate = (String, Option<DateTime<Utc>>);
        let (scanned, skipped_active, candidates): (usize, usize, Vec<PruneCandidate>) = match &self
            .backend
        {
            SqlBackend::Sqlite(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, state, COALESCE(completed_at, started_at, submitted_at) AS anchor_ts
                    FROM runs
                    WHERE plan_json IS NOT NULL AND plan_json != ''
                    ORDER BY COALESCE(completed_at, started_at, submitted_at, '') DESC, run_id DESC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                let scanned = rows.len();
                let mut skipped_active = 0usize;
                let mut candidates = Vec::new();
                for r in rows {
                    let state: String = r.get("state");
                    if is_active_state_str(&state) {
                        skipped_active += 1;
                        continue;
                    }
                    let anchor = parse_opt_ts(r.get("anchor_ts"));
                    candidates.push((r.get::<String, _>("run_id"), anchor));
                }
                (scanned, skipped_active, candidates)
            }
            SqlBackend::Postgres(pool) => {
                let rows = sqlx::query(
                    r#"
                    SELECT run_id, state, COALESCE(completed_at, started_at, submitted_at) AS anchor_ts
                    FROM runs
                    WHERE plan_json IS NOT NULL AND plan_json != ''
                    ORDER BY COALESCE(completed_at, started_at, submitted_at) DESC NULLS LAST, run_id DESC
                    "#,
                )
                .fetch_all(pool)
                .await?;
                let scanned = rows.len();
                let mut skipped_active = 0usize;
                let mut candidates = Vec::new();
                for r in rows {
                    let state: String = r.get("state");
                    if is_active_state_str(&state) {
                        skipped_active += 1;
                        continue;
                    }
                    let anchor: Option<DateTime<Utc>> = r.get("anchor_ts");
                    candidates.push((r.get::<String, _>("run_id"), anchor));
                }
                (scanned, skipped_active, candidates)
            }
        };

        let mut kept: Vec<String> = Vec::new();
        let mut to_delete: Vec<String> = Vec::new();
        for (run_id, anchor) in candidates {
            if let (Some(max_age), Some(ts)) = (ttl_chrono, anchor)
                && now - ts >= max_age
            {
                to_delete.push(run_id);
                continue;
            }
            kept.push(run_id);
        }

        if let Some(max_keep) = max_runs
            && kept.len() > max_keep
        {
            to_delete.extend(kept.into_iter().skip(max_keep));
        }

        let mut deleted = 0usize;
        if !to_delete.is_empty() {
            match &self.backend {
                SqlBackend::Sqlite(pool) => {
                    let mut tx = pool.begin().await?;
                    for run_id in to_delete {
                        let res = sqlx::query("DELETE FROM runs WHERE run_id = ?1")
                            .bind(run_id)
                            .execute(&mut *tx)
                            .await?;
                        if res.rows_affected() > 0 {
                            deleted += 1;
                        }
                    }
                    tx.commit().await?;
                }
                SqlBackend::Postgres(pool) => {
                    let mut tx = pool.begin().await?;
                    for run_id in to_delete {
                        let res = sqlx::query("DELETE FROM runs WHERE run_id = $1")
                            .bind(run_id)
                            .execute(&mut *tx)
                            .await?;
                        if res.rows_affected() > 0 {
                            deleted += 1;
                        }
                    }
                    tx.commit().await?;
                }
            }
        }

        Ok(RetentionPruneReport {
            scanned,
            deleted,
            skipped_active,
        })
    }

    async fn try_acquire_lease_impl(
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

    async fn upsert_manager_impl(&self, m: &ManagerRecord) -> Result<()> {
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

    async fn list_managers_impl(&self) -> Result<Vec<ManagerRecord>> {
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

    async fn upsert_worker_impl(&self, w: &WorkerRecord) -> Result<()> {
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

    async fn list_workers_impl(&self) -> Result<Vec<WorkerRecord>> {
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

    async fn create_shards_impl(&self, shards: &[RunShardRecord]) -> Result<()> {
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

    async fn list_run_shards_impl(&self, run_id: &str) -> Result<Vec<RunShardRecord>> {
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

    async fn list_active_shards_impl(&self) -> Result<Vec<RunShardRecord>> {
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

    async fn enqueue_run_with_state_impl(&self, run_id: &str, now: DateTime<Utc>) -> Result<()> {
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

    async fn list_queued_runs_fifo_impl(&self, limit: usize) -> Result<Vec<(String, u32)>> {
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

    async fn transition_queued_run_to_pending_with_shards_impl(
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

    async fn claim_next_shard_impl(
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

    async fn renew_shard_leases_impl(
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

    async fn complete_shard_impl(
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

    async fn complete_shard_fenced_impl(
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

    async fn get_shard_impl(&self, shard_id: &str) -> Result<Option<RunShardRecord>> {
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

    async fn list_expired_running_shards_impl(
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

    async fn list_overdue_requeued_shards_impl(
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

    async fn requeue_shard_for_failover_impl(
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

    async fn fail_shard_impl(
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

    async fn list_running_distributed_runs_impl(&self) -> Result<Vec<String>> {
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

    async fn reap_expired_shards_impl(&self, now: DateTime<Utc>) -> Result<Vec<RunShardRecord>> {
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

    async fn mark_stale_workers_offline_impl(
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

    async fn mark_manager_offline_impl(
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

    async fn mark_stale_managers_offline_impl(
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

    async fn mark_worker_offline_impl(&self, worker_id: &str, now: DateTime<Utc>) -> Result<bool> {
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

    async fn release_leases_by_holder_impl(&self, holder_id: &str) -> Result<usize> {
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

    async fn release_worker_queued_shards_impl(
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

    async fn insert_metric_bucket_impl(&self, b: &MetricBucketRecord) -> Result<()> {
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

    async fn list_metric_buckets_impl(&self, run_id: &str) -> Result<Vec<MetricBucketRecord>> {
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

    async fn insert_step_trace_impl(&self, t: &StepTraceRecord) -> Result<()> {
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

    async fn list_step_traces_impl(&self, run_id: &str) -> Result<Vec<StepTraceRecord>> {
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

    async fn put_run_artifact_impl(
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

    async fn get_run_artifact_impl(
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

    async fn list_run_artifacts_impl(&self, run_id: &str) -> Result<Vec<RunArtifactRecord>> {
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
}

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
    async fn insert_data_source_impl(&self, rec: &DataSourceRecord) -> Result<()> {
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

    async fn get_data_source_impl(&self, id_or_name: &str) -> Result<Option<DataSourceRecord>> {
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

    async fn list_data_sources_impl(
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

    async fn update_data_source_impl(&self, rec: &DataSourceRecord) -> Result<()> {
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

    async fn delete_data_source_impl(&self, id_or_name: &str) -> Result<Option<DataSourceRecord>> {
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

    async fn count_data_sources_by_sha256_impl(&self, sha256: &str) -> Result<u64> {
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

    async fn is_data_source_in_active_run_impl(&self, sha256: &str) -> Result<bool> {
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

    async fn upsert_data_feed_lease_impl(&self, lease: &DataFeedLeaseRecord) -> Result<()> {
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

    async fn get_data_feed_lease_impl(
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

    async fn list_run_data_feed_leases_impl(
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

    async fn claim_data_feed_batch_impl(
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

    async fn insert_live_snapshot_impl(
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

    async fn list_live_snapshots_impl(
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

    async fn set_live_summary_if_active_impl(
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

    async fn list_active_run_ids_impl(&self) -> Result<Vec<String>> {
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

    async fn get_server_setting_impl(&self, key: &str) -> Result<Option<(String, DateTime<Utc>)>> {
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

    async fn set_server_setting_impl(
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

    async fn get_concurrency_limits_impl(&self) -> Result<Option<PersistedConcurrencyLimits>> {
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

    async fn set_concurrency_limits_impl(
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

    async fn get_storage_pool_settings_impl(&self) -> Result<Option<PersistedStoragePoolSettings>> {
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

    async fn get_flight_limits_impl(&self) -> Result<Option<PersistedFlightLimits>> {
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

    async fn set_flight_limits_impl(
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

    async fn set_storage_pool_settings_impl(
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

fn is_active_state_str(state: &str) -> bool {
    state.eq_ignore_ascii_case("submitted")
        || state.eq_ignore_ascii_case("compiling")
        || state.eq_ignore_ascii_case("pending")
        || state.eq_ignore_ascii_case("queued")
        || state.eq_ignore_ascii_case("running")
}

fn empty_run_list_item(run_id: &str) -> RunListItem {
    RunListItem {
        run_id: run_id.to_string(),
        namespace: String::new(),
        env: "default".to_string(),
        state: serde_json::Value::String("Unknown".to_string()),
        started_at: None,
        completed_at: None,
        elapsed_ms: None,
        replayable: false,
        test_case_id: None,
        test_case_version: None,
        suite_run_id: None,
        schedule_id: None,
        progress: None,
    }
}

fn extract_active_progress_from_summary(
    state: &serde_json::Value,
    summary_json: Option<&str>,
) -> Option<crate::engine::state::RunProgress> {
    let state_label = state.as_str().unwrap_or("");
    if !is_active_state_str(state_label) {
        return None;
    }
    let raw = summary_json?.trim();
    if raw.is_empty() {
        return None;
    }
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    let progress_val = val.get("progress")?;
    serde_json::from_value(progress_val.clone()).ok()
}

fn row_to_run_list_item_sqlite(r: &sqlx::sqlite::SqliteRow) -> RunListItem {
    let state_json: String = r.get("state_json");
    let state = match serde_json::from_str(&state_json) {
        Ok(v) => v,
        Err(_) => serde_json::Value::String(state_json),
    };
    let started_at =
        parse_opt_ts(r.get("started_at")).or_else(|| parse_opt_ts(r.get("submitted_at")));
    let completed_at = parse_opt_ts(r.get("completed_at"));
    let elapsed_ms = r
        .get::<Option<i64>, _>("elapsed_ms")
        .and_then(|v| u64::try_from(v).ok());
    let test_case_version = r
        .get::<Option<i64>, _>("test_case_version")
        .and_then(|v| u32::try_from(v).ok());
    let summary_json: Option<String> = r.try_get("summary_json").ok().flatten();
    let progress = extract_active_progress_from_summary(&state, summary_json.as_deref());
    RunListItem {
        run_id: r.get("run_id"),
        namespace: r.get("namespace"),
        env: r.get("env"),
        state,
        started_at,
        completed_at,
        elapsed_ms,
        replayable: r.get::<i32, _>("replayable") != 0,
        test_case_id: r.get("test_case_id"),
        test_case_version,
        suite_run_id: r.get("suite_run_id"),
        schedule_id: r.get("schedule_id"),
        progress,
    }
}

fn row_to_run_list_item_postgres(r: &sqlx::postgres::PgRow) -> RunListItem {
    let state_json: String = r.get("state_json");
    let state = match serde_json::from_str(&state_json) {
        Ok(v) => v,
        Err(_) => serde_json::Value::String(state_json),
    };
    let started_at: Option<DateTime<Utc>> = r
        .get::<Option<DateTime<Utc>>, _>("started_at")
        .or_else(|| r.get("submitted_at"));
    let completed_at: Option<DateTime<Utc>> = r.get("completed_at");
    let elapsed_ms = r
        .get::<Option<i64>, _>("elapsed_ms")
        .and_then(|v| u64::try_from(v).ok());
    let test_case_version = r
        .get::<Option<i32>, _>("test_case_version")
        .and_then(|v| u32::try_from(v).ok());
    let summary_json: Option<String> = r.try_get("summary_json").ok().flatten();
    let progress = extract_active_progress_from_summary(&state, summary_json.as_deref());
    RunListItem {
        run_id: r.get("run_id"),
        namespace: r.get("namespace"),
        env: r.get("env"),
        state,
        started_at,
        completed_at,
        elapsed_ms,
        replayable: r.get("replayable"),
        test_case_id: r.get("test_case_id"),
        test_case_version,
        suite_run_id: r.get("suite_run_id"),
        schedule_id: r.get("schedule_id"),
        progress,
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

fn push_sqlite_filters<'a>(qb: &mut QueryBuilder<'a, sqlx::Sqlite>, nf: &'a NormalizedFilters) {
    qb.push(" WHERE plan_json IS NOT NULL AND plan_json != ''");
    if let (Some(exact), Some(like_pat)) = (&nf.ns_exact, &nf.ns_like) {
        qb.push(" AND (namespace = ");
        qb.push_bind(exact.as_str());
        qb.push(" OR namespace LIKE ");
        qb.push_bind(like_pat.as_str());
        qb.push(" ESCAPE '\\')");
    }
    if let Some(st) = &nf.state_mode {
        match st {
            StateFilterMode::Active => {
                qb.push(" AND state IN ('Submitted', 'Compiling', 'Pending', 'Queued', 'Running')");
            }
            StateFilterMode::ExactLower(target) => {
                qb.push(" AND LOWER(state) = ");
                qb.push_bind(target.as_str());
            }
        }
    }
    if let Some(env) = &nf.env_lower {
        qb.push(" AND LOWER(env) = ");
        qb.push_bind(env.as_str());
    }
    if let Some(tc) = &nf.test_case_id {
        qb.push(" AND test_case_id = ");
        qb.push_bind(tc.as_str());
    }
    if let Some(sr) = &nf.suite_run_id {
        qb.push(" AND suite_run_id = ");
        qb.push_bind(sr.as_str());
    }
    if let Some(sc) = &nf.schedule_id {
        qb.push(" AND schedule_id = ");
        qb.push_bind(sc.as_str());
    }
}

fn push_postgres_filters<'a>(qb: &mut QueryBuilder<'a, sqlx::Postgres>, nf: &'a NormalizedFilters) {
    qb.push(" WHERE plan_json IS NOT NULL AND plan_json != ''");
    if let (Some(exact), Some(like_pat)) = (&nf.ns_exact, &nf.ns_like) {
        qb.push(" AND (namespace = ");
        qb.push_bind(exact.as_str());
        qb.push(" OR namespace LIKE ");
        qb.push_bind(like_pat.as_str());
        qb.push(" ESCAPE '\\')");
    }
    if let Some(st) = &nf.state_mode {
        match st {
            StateFilterMode::Active => {
                qb.push(" AND state IN ('Submitted', 'Compiling', 'Pending', 'Queued', 'Running')");
            }
            StateFilterMode::ExactLower(target) => {
                qb.push(" AND LOWER(state) = ");
                qb.push_bind(target.as_str());
            }
        }
    }
    if let Some(env) = &nf.env_lower {
        qb.push(" AND LOWER(env) = ");
        qb.push_bind(env.as_str());
    }
    if let Some(tc) = &nf.test_case_id {
        qb.push(" AND test_case_id = ");
        qb.push_bind(tc.as_str());
    }
    if let Some(sr) = &nf.suite_run_id {
        qb.push(" AND suite_run_id = ");
        qb.push_bind(sr.as_str());
    }
    if let Some(sc) = &nf.schedule_id {
        qb.push(" AND schedule_id = ");
        qb.push_bind(sc.as_str());
    }
}

async fn list_runs_paginated_sqlite(
    pool: &SqlitePool,
    nf: &NormalizedFilters,
) -> Result<PaginatedRuns> {
    let mut count_qb = QueryBuilder::<sqlx::Sqlite>::new("SELECT COUNT(*) AS cnt FROM runs");
    push_sqlite_filters(&mut count_qb, nf);
    let total_i64: i64 = count_qb.build().fetch_one(pool).await?.get("cnt");
    let total = usize::try_from(total_i64).unwrap_or(0);

    let mut data_qb = QueryBuilder::<sqlx::Sqlite>::new(
        r#"
        SELECT run_id, namespace, env, state_json, started_at, completed_at,
               submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
               test_case_id, test_case_version, suite_run_id, schedule_id, summary_json
        FROM runs
        "#,
    );
    push_sqlite_filters(&mut data_qb, nf);
    data_qb.push(" ORDER BY COALESCE(started_at, submitted_at, '') DESC, run_id DESC LIMIT ");
    data_qb.push_bind(nf.limit);
    data_qb.push(" OFFSET ");
    data_qb.push_bind(nf.offset);

    let rows = data_qb.build().fetch_all(pool).await?;
    let items = rows.iter().map(row_to_run_list_item_sqlite).collect();

    Ok(PaginatedRuns {
        items,
        total,
        limit: usize::try_from(nf.limit).unwrap_or(50),
        offset: usize::try_from(nf.offset).unwrap_or(0),
    })
}

async fn list_runs_paginated_postgres(
    pool: &PgPool,
    nf: &NormalizedFilters,
) -> Result<PaginatedRuns> {
    let mut count_qb = QueryBuilder::<sqlx::Postgres>::new("SELECT COUNT(*) AS cnt FROM runs");
    push_postgres_filters(&mut count_qb, nf);
    let total_i64: i64 = count_qb.build().fetch_one(pool).await?.get("cnt");
    let total = usize::try_from(total_i64).unwrap_or(0);

    let mut data_qb = QueryBuilder::<sqlx::Postgres>::new(
        r#"
        SELECT run_id, namespace, env, state_json, started_at, completed_at,
               submitted_at, elapsed_ms, (yaml_source IS NOT NULL) AS replayable,
               test_case_id, test_case_version, suite_run_id, schedule_id, summary_json
        FROM runs
        "#,
    );
    push_postgres_filters(&mut data_qb, nf);
    data_qb
        .push(" ORDER BY COALESCE(started_at, submitted_at) DESC NULLS LAST, run_id DESC LIMIT ");
    data_qb.push_bind(nf.limit);
    data_qb.push(" OFFSET ");
    data_qb.push_bind(nf.offset);

    let rows = data_qb.build().fetch_all(pool).await?;
    let items = rows.iter().map(row_to_run_list_item_postgres).collect();

    Ok(PaginatedRuns {
        items,
        total,
        limit: usize::try_from(nf.limit).unwrap_or(50),
        offset: usize::try_from(nf.offset).unwrap_or(0),
    })
}

fn gzip_compress(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes)?;
    Ok(encoder.finish()?)
}

fn gzip_decompress(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(bytes);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

async fn init_sqlite_schema(pool: &SqlitePool) -> Result<()> {
    let stmts = [
        r#"
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY,
            namespace TEXT NOT NULL DEFAULT '',
            env TEXT NOT NULL DEFAULT 'default',
            state TEXT NOT NULL DEFAULT 'Submitted',
            state_reason TEXT,
            state_json TEXT NOT NULL DEFAULT '"Submitted"',
            trace_mode TEXT NOT NULL DEFAULT 'full',
            virtual_users INTEGER NOT NULL DEFAULT 1,
            plan_json TEXT,
            yaml_source TEXT,
            meta_json TEXT,
            summary_json TEXT,
            replayed_from_run_id TEXT,
            test_case_id TEXT,
            test_case_version INTEGER,
            suite_run_id TEXT,
            schedule_id TEXT,
            submitted_at TEXT,
            queued_at TEXT,
            started_at TEXT,
            completed_at TEXT,
            elapsed_ms INTEGER,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_runs_started ON runs (started_at DESC, run_id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_runs_state_queued ON runs (state, queued_at)",
        "CREATE INDEX IF NOT EXISTS idx_runs_namespace ON runs (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_runs_env ON runs (env)",
        "CREATE INDEX IF NOT EXISTS idx_runs_test_case ON runs (test_case_id)",
        "CREATE INDEX IF NOT EXISTS idx_runs_suite_run ON runs (suite_run_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_shards (
            shard_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_index INTEGER NOT NULL,
            total_shards INTEGER NOT NULL,
            vu_start INTEGER NOT NULL,
            vu_end INTEGER NOT NULL,
            status TEXT NOT NULL,
            target_worker_id TEXT,
            worker_id TEXT,
            manager_id TEXT,
            lease_expires_at TEXT,
            error_message TEXT,
            created_at TEXT NOT NULL,
            started_at TEXT,
            completed_at TEXT,
            updated_at TEXT NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            reassignment_count INTEGER NOT NULL DEFAULT 0,
            reassigned_from_worker_id TEXT,
            requeue_deadline_at TEXT,
            is_elastic INTEGER NOT NULL DEFAULT 0
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_shards_status_lease ON run_shards (status, lease_expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_shards_run ON run_shards (run_id)",
        "CREATE INDEX IF NOT EXISTS idx_shards_worker ON run_shards (worker_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_metric_buckets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            bucket_start TEXT NOT NULL,
            step_name TEXT NOT NULL,
            protocol TEXT NOT NULL,
            passed_count INTEGER NOT NULL,
            failed_count INTEGER NOT NULL,
            unrecovered_failures INTEGER NOT NULL,
            min_latency_ms INTEGER NOT NULL,
            max_latency_ms INTEGER NOT NULL,
            sum_latency_ms INTEGER NOT NULL,
            histogram_bytes BLOB NOT NULL,
            custom_metrics_json TEXT NOT NULL,
            vu_stats_json TEXT NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_buckets_run_time ON run_metric_buckets (run_id, bucket_start)",
        r#"
        CREATE TABLE IF NOT EXISTS step_traces (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            trace_key TEXT NOT NULL,
            vu_id INTEGER NOT NULL,
            iteration INTEGER NOT NULL,
            task_id TEXT NOT NULL,
            step_name TEXT NOT NULL,
            retry_attempt INTEGER NOT NULL,
            status TEXT NOT NULL,
            latency_ms INTEGER NOT NULL,
            executed_at TEXT NOT NULL,
            result_json TEXT NOT NULL,
            shard_id TEXT NOT NULL DEFAULT '',
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            UNIQUE (run_id, trace_key)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_traces_run_id ON step_traces (run_id, id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_artifacts (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            artifact_name TEXT NOT NULL,
            content_type TEXT NOT NULL,
            compressed_bytes BLOB NOT NULL,
            uncompressed_size INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (run_id, artifact_name)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS managers (
            manager_id TEXT PRIMARY KEY,
            hostname TEXT NOT NULL,
            http_addr TEXT NOT NULL,
            grpc_addr TEXT NOT NULL,
            mode TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'Online',
            is_scheduler_leader INTEGER NOT NULL DEFAULT 0,
            cpu_pct REAL NOT NULL DEFAULT 0.0,
            rss_mb REAL NOT NULL DEFAULT 0.0,
            started_at TEXT NOT NULL,
            last_heartbeat_at TEXT NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS workers (
            worker_id TEXT PRIMARY KEY,
            manager_id TEXT NOT NULL,
            hostname TEXT NOT NULL,
            kind TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL,
            max_vus INTEGER NOT NULL,
            active_vus INTEGER NOT NULL,
            available_vus INTEGER NOT NULL,
            effective_available_vus INTEGER NOT NULL,
            active_shards INTEGER NOT NULL DEFAULT 0,
            cpu_pct REAL NOT NULL DEFAULT 0.0,
            mem_used_mb REAL NOT NULL DEFAULT 0.0,
            mem_total_mb REAL NOT NULL DEFAULT 0.0,
            mem_pct REAL NOT NULL DEFAULT 0.0,
            accepting_work INTEGER NOT NULL DEFAULT 1,
            tags_json TEXT NOT NULL DEFAULT '{}',
            started_at TEXT NOT NULL,
            last_heartbeat_at TEXT NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS cluster_leases (
            lease_name TEXT PRIMARY KEY,
            holder_id TEXT NOT NULL,
            expires_at TEXT NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS profiles (
            key_id TEXT PRIMARY KEY,
            env TEXT NOT NULL,
            kind TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT '',
            name TEXT NOT NULL,
            payload BLOB NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_profiles_env_kind ON profiles (env, kind)",
        r#"
        CREATE TABLE IF NOT EXISTS catalog_records (
            key_id TEXT PRIMARY KEY,
            entity_type TEXT NOT NULL,
            payload BLOB NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_catalog_entity ON catalog_records (entity_type, key_id)",
        r#"
        CREATE TABLE IF NOT EXISTS data_sources (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            namespace TEXT NOT NULL DEFAULT 'default',
            format TEXT NOT NULL,
            file_path TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            row_count INTEGER NOT NULL,
            byte_size INTEGER NOT NULL,
            headers_json TEXT NOT NULL DEFAULT '[]',
            tags_json TEXT NOT NULL DEFAULT '[]',
            index_format TEXT NOT NULL DEFAULT 'elias_fano',
            index_byte_size INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_data_sources_ns ON data_sources (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_data_sources_sha ON data_sources (sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS data_feed_leases (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            source_name TEXT NOT NULL,
            file_sha256 TEXT NOT NULL,
            rng_seed INTEGER NOT NULL,
            next_cursor INTEGER NOT NULL DEFAULT 0,
            total_scheduled INTEGER NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (run_id, source_name)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_feed_leases_sha ON data_feed_leases (file_sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS run_live_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            captured_at TEXT NOT NULL,
            interval_label TEXT NOT NULL,
            summary_json TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_live_snapshots_run ON run_live_snapshots (run_id, captured_at DESC)",
        r#"
        CREATE TABLE IF NOT EXISTS server_settings (
            key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
    ];
    for sql in stmts {
        sqlx::query(sql).execute(pool).await?;
    }
    let ds_cols = sqlx::query("PRAGMA table_info(data_sources)")
        .fetch_all(pool)
        .await?;
    let has_idx_fmt = ds_cols
        .iter()
        .any(|r| r.get::<String, _>("name") == "index_format");
    if !has_idx_fmt {
        sqlx::query(
            "ALTER TABLE data_sources ADD COLUMN index_format TEXT NOT NULL DEFAULT 'elias_fano'",
        )
        .execute(pool)
        .await?;
    }
    let has_idx_size = ds_cols
        .iter()
        .any(|r| r.get::<String, _>("name") == "index_byte_size");
    if !has_idx_size {
        sqlx::query(
            "ALTER TABLE data_sources ADD COLUMN index_byte_size INTEGER NOT NULL DEFAULT 0",
        )
        .execute(pool)
        .await?;
    }
    let mgr_cols = sqlx::query("PRAGMA table_info(managers)")
        .fetch_all(pool)
        .await?;
    let has_mgr_status = mgr_cols
        .iter()
        .any(|r| r.get::<String, _>("name") == "status");
    if !has_mgr_status {
        sqlx::query("ALTER TABLE managers ADD COLUMN status TEXT NOT NULL DEFAULT 'Online'")
            .execute(pool)
            .await?;
    }
    let shard_cols = sqlx::query("PRAGMA table_info(run_shards)")
        .fetch_all(pool)
        .await?;
    for (col, ddl) in [
        ("shard_epoch", "ALTER TABLE run_shards ADD COLUMN shard_epoch INTEGER NOT NULL DEFAULT 1"),
        ("reassignment_count", "ALTER TABLE run_shards ADD COLUMN reassignment_count INTEGER NOT NULL DEFAULT 0"),
        ("reassigned_from_worker_id", "ALTER TABLE run_shards ADD COLUMN reassigned_from_worker_id TEXT"),
        ("requeue_deadline_at", "ALTER TABLE run_shards ADD COLUMN requeue_deadline_at TEXT"),
        ("is_elastic", "ALTER TABLE run_shards ADD COLUMN is_elastic INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !shard_cols.iter().any(|r| r.get::<String, _>("name") == col) {
            sqlx::query(ddl).execute(pool).await?;
        }
    }
    let bkt_cols = sqlx::query("PRAGMA table_info(run_metric_buckets)")
        .fetch_all(pool)
        .await?;
    if !bkt_cols.iter().any(|r| r.get::<String, _>("name") == "shard_epoch") {
        sqlx::query("ALTER TABLE run_metric_buckets ADD COLUMN shard_epoch INTEGER NOT NULL DEFAULT 1")
            .execute(pool)
            .await?;
    }
    let tr_cols = sqlx::query("PRAGMA table_info(step_traces)")
        .fetch_all(pool)
        .await?;
    for (col, ddl) in [
        ("shard_id", "ALTER TABLE step_traces ADD COLUMN shard_id TEXT NOT NULL DEFAULT ''"),
        ("shard_epoch", "ALTER TABLE step_traces ADD COLUMN shard_epoch INTEGER NOT NULL DEFAULT 1"),
    ] {
        if !tr_cols.iter().any(|r| r.get::<String, _>("name") == col) {
            sqlx::query(ddl).execute(pool).await?;
        }
    }
    Ok(())
}

async fn init_postgres_schema(pool: &PgPool) -> Result<()> {
    let stmts = [
        r#"
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY,
            namespace TEXT NOT NULL DEFAULT '',
            env TEXT NOT NULL DEFAULT 'default',
            state TEXT NOT NULL DEFAULT 'Submitted',
            state_reason TEXT,
            state_json TEXT NOT NULL DEFAULT '"Submitted"',
            trace_mode TEXT NOT NULL DEFAULT 'full',
            virtual_users INTEGER NOT NULL DEFAULT 1,
            plan_json TEXT,
            yaml_source TEXT,
            meta_json TEXT,
            summary_json TEXT,
            replayed_from_run_id TEXT,
            test_case_id TEXT,
            test_case_version INTEGER,
            suite_run_id TEXT,
            schedule_id TEXT,
            submitted_at TIMESTAMPTZ,
            queued_at TIMESTAMPTZ,
            started_at TIMESTAMPTZ,
            completed_at TIMESTAMPTZ,
            elapsed_ms BIGINT,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_runs_started ON runs (started_at DESC, run_id DESC)",
        "CREATE INDEX IF NOT EXISTS idx_runs_state_queued ON runs (state, queued_at)",
        "CREATE INDEX IF NOT EXISTS idx_runs_namespace ON runs (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_runs_env ON runs (env)",
        "CREATE INDEX IF NOT EXISTS idx_runs_test_case ON runs (test_case_id)",
        "CREATE INDEX IF NOT EXISTS idx_runs_suite_run ON runs (suite_run_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_shards (
            shard_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_index INTEGER NOT NULL,
            total_shards INTEGER NOT NULL,
            vu_start INTEGER NOT NULL,
            vu_end INTEGER NOT NULL,
            status TEXT NOT NULL,
            target_worker_id TEXT,
            worker_id TEXT,
            manager_id TEXT,
            lease_expires_at TIMESTAMPTZ,
            error_message TEXT,
            created_at TIMESTAMPTZ NOT NULL,
            started_at TIMESTAMPTZ,
            completed_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            reassignment_count INTEGER NOT NULL DEFAULT 0,
            reassigned_from_worker_id TEXT,
            requeue_deadline_at TIMESTAMPTZ,
            is_elastic BOOLEAN NOT NULL DEFAULT FALSE
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_shards_status_lease ON run_shards (status, lease_expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_shards_run ON run_shards (run_id)",
        "CREATE INDEX IF NOT EXISTS idx_shards_worker ON run_shards (worker_id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_metric_buckets (
            id BIGSERIAL PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            shard_id TEXT NOT NULL,
            worker_id TEXT NOT NULL,
            bucket_start TIMESTAMPTZ NOT NULL,
            step_name TEXT NOT NULL,
            protocol TEXT NOT NULL,
            passed_count BIGINT NOT NULL,
            failed_count BIGINT NOT NULL,
            unrecovered_failures BIGINT NOT NULL,
            min_latency_ms BIGINT NOT NULL,
            max_latency_ms BIGINT NOT NULL,
            sum_latency_ms BIGINT NOT NULL,
            histogram_bytes BYTEA NOT NULL,
            custom_metrics_json TEXT NOT NULL,
            vu_stats_json TEXT NOT NULL,
            shard_epoch INTEGER NOT NULL DEFAULT 1
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_buckets_run_time ON run_metric_buckets (run_id, bucket_start)",
        r#"
        CREATE TABLE IF NOT EXISTS step_traces (
            id BIGSERIAL PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            trace_key TEXT NOT NULL,
            vu_id INTEGER NOT NULL,
            iteration BIGINT NOT NULL,
            task_id TEXT NOT NULL,
            step_name TEXT NOT NULL,
            retry_attempt INTEGER NOT NULL,
            status TEXT NOT NULL,
            latency_ms BIGINT NOT NULL,
            executed_at TIMESTAMPTZ NOT NULL,
            result_json TEXT NOT NULL,
            shard_id TEXT NOT NULL DEFAULT '',
            shard_epoch INTEGER NOT NULL DEFAULT 1,
            UNIQUE (run_id, trace_key)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_traces_run_id ON step_traces (run_id, id)",
        r#"
        CREATE TABLE IF NOT EXISTS run_artifacts (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            artifact_name TEXT NOT NULL,
            content_type TEXT NOT NULL,
            compressed_bytes BYTEA NOT NULL,
            uncompressed_size BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (run_id, artifact_name)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS managers (
            manager_id TEXT PRIMARY KEY,
            hostname TEXT NOT NULL,
            http_addr TEXT NOT NULL,
            grpc_addr TEXT NOT NULL,
            mode TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'Online',
            is_scheduler_leader BOOLEAN NOT NULL DEFAULT FALSE,
            cpu_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            rss_mb DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            started_at TIMESTAMPTZ NOT NULL,
            last_heartbeat_at TIMESTAMPTZ NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS workers (
            worker_id TEXT PRIMARY KEY,
            manager_id TEXT NOT NULL,
            hostname TEXT NOT NULL,
            kind TEXT NOT NULL,
            version TEXT NOT NULL,
            status TEXT NOT NULL,
            max_vus INTEGER NOT NULL,
            active_vus INTEGER NOT NULL,
            available_vus INTEGER NOT NULL,
            effective_available_vus INTEGER NOT NULL,
            active_shards INTEGER NOT NULL DEFAULT 0,
            cpu_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            mem_used_mb DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            mem_total_mb DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            mem_pct DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            accepting_work BOOLEAN NOT NULL DEFAULT TRUE,
            tags_json TEXT NOT NULL DEFAULT '{}',
            started_at TIMESTAMPTZ NOT NULL,
            last_heartbeat_at TIMESTAMPTZ NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS cluster_leases (
            lease_name TEXT PRIMARY KEY,
            holder_id TEXT NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS profiles (
            key_id TEXT PRIMARY KEY,
            env TEXT NOT NULL,
            kind TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT '',
            name TEXT NOT NULL,
            payload BYTEA NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_profiles_env_kind ON profiles (env, kind)",
        r#"
        CREATE TABLE IF NOT EXISTS catalog_records (
            key_id TEXT PRIMARY KEY,
            entity_type TEXT NOT NULL,
            payload BYTEA NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_catalog_entity ON catalog_records (entity_type, key_id)",
        r#"
        CREATE TABLE IF NOT EXISTS data_sources (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            namespace TEXT NOT NULL DEFAULT 'default',
            format TEXT NOT NULL,
            file_path TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            row_count BIGINT NOT NULL,
            byte_size BIGINT NOT NULL,
            headers_json TEXT NOT NULL DEFAULT '[]',
            tags_json TEXT NOT NULL DEFAULT '[]',
            index_format TEXT NOT NULL DEFAULT 'elias_fano',
            index_byte_size BIGINT NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_data_sources_ns ON data_sources (namespace)",
        "CREATE INDEX IF NOT EXISTS idx_data_sources_sha ON data_sources (sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS data_feed_leases (
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            source_name TEXT NOT NULL,
            file_sha256 TEXT NOT NULL,
            rng_seed BIGINT NOT NULL,
            next_cursor BIGINT NOT NULL DEFAULT 0,
            total_scheduled BIGINT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (run_id, source_name)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_feed_leases_sha ON data_feed_leases (file_sha256)",
        r#"
        CREATE TABLE IF NOT EXISTS run_live_snapshots (
            id BIGSERIAL PRIMARY KEY,
            run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
            captured_at TIMESTAMPTZ NOT NULL,
            interval_label TEXT NOT NULL,
            summary_json TEXT NOT NULL
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_live_snapshots_run ON run_live_snapshots (run_id, captured_at DESC)",
        r#"
        CREATE TABLE IF NOT EXISTS server_settings (
            key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )
        "#,
    ];
    for sql in stmts {
        sqlx::query(sql).execute(pool).await?;
    }
    sqlx::query(
        "ALTER TABLE data_sources ADD COLUMN IF NOT EXISTS index_format TEXT NOT NULL DEFAULT 'elias_fano'",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "ALTER TABLE data_sources ADD COLUMN IF NOT EXISTS index_byte_size BIGINT NOT NULL DEFAULT 0",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        "ALTER TABLE managers ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'Online'",
    )
    .execute(pool)
    .await?;
    for ddl in [
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS shard_epoch INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS reassignment_count INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS reassigned_from_worker_id TEXT",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS requeue_deadline_at TIMESTAMPTZ",
        "ALTER TABLE run_shards ADD COLUMN IF NOT EXISTS is_elastic BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE run_metric_buckets ADD COLUMN IF NOT EXISTS shard_epoch INTEGER NOT NULL DEFAULT 1",
        "ALTER TABLE step_traces ADD COLUMN IF NOT EXISTS shard_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE step_traces ADD COLUMN IF NOT EXISTS shard_epoch INTEGER NOT NULL DEFAULT 1",
    ] {
        sqlx::query(ddl).execute(pool).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn seed_test_run(
        store: &SqlStore,
        run_id: &str,
        namespace: &str,
        env: &str,
        state_json: &str,
        started_at: DateTime<Utc>,
        completed_at: Option<DateTime<Utc>>,
    ) {
        let plan_json = serde_json::json!({
            "run_id": run_id,
            "namespace": namespace,
            "config": { "env": env },
            "metadata": { "submitted_at": started_at.to_rfc3339() }
        })
        .to_string();
        store.store_run(run_id, &plan_json).unwrap();
        store.set_run_state(run_id, state_json).unwrap();
        let meta_json = serde_json::json!({
            "started_at": started_at.to_rfc3339(),
            "completed_at": completed_at.map(|t| t.to_rfc3339()),
            "elapsed_ms": 42
        })
        .to_string();
        store.set_run_meta(run_id, &meta_json).unwrap();
        store.set_vu_context(run_id, 0, "step1", "ok").unwrap();
        store.store_run_yaml(run_id, "test: seeded\n").unwrap();
    }

    async fn verify_store_parity(store: &SqlStore) {
        let now = Utc::now();
        let day = chrono::Duration::days(1);

        // 1. Basic run lifecycle + KV isolation
        store
            .set_run_state("run-life", r#"{"status":"running"}"#)
            .unwrap();
        assert_eq!(
            store.get_run_state("run-life").unwrap().unwrap(),
            r#"{"status":"running"}"#
        );
        store
            .set_vu_context("run-life", 42, "auth_token", "secret123")
            .unwrap();
        assert_eq!(
            store
                .get_vu_context("run-life", 42, "auth_token")
                .unwrap()
                .unwrap(),
            "secret123"
        );
        store
            .store_run("run-life", r#"{"run_id":"run-life","namespace":"smoke"}"#)
            .unwrap();
        store
            .set_run_summary("run-life", r#"{"total_steps":1}"#)
            .unwrap();
        assert_eq!(
            store.get_run_summary("run-life").unwrap().unwrap(),
            r#"{"total_steps":1}"#
        );
        store.store_run_yaml("run-life", "test: smoke\n").unwrap();
        assert_eq!(
            store.get_run_yaml("run-life").unwrap().unwrap(),
            "test: smoke\n"
        );
        assert!(store.delete_run("run-life").unwrap());
        assert!(!store.delete_run("missing-run").unwrap());

        // 2. Delete isolation preserves profiles & catalog records
        seed_test_run(
            store,
            "run-a",
            "orders/read",
            "dev",
            "\"Completed\"",
            now - day * 10,
            Some(now - day * 10),
        );
        seed_test_run(
            store,
            "run-b",
            "orders/write",
            "stage",
            "\"Completed\"",
            now - day * 2,
            Some(now - day * 2),
        );
        seed_test_run(
            store,
            "run-active",
            "orders/pay",
            "stage",
            "\"Running\"",
            now - day * 60,
            None,
        );
        store
            .put_raw("profile:dev:auth:orders_oauth", b"enc:v1:abc")
            .unwrap();
        store.put_raw("tc:item:tc-1", br#"{"id":"tc-1"}"#).unwrap();

        assert!(store.delete_run("run-a").unwrap());
        assert!(store.get_run("run-a").unwrap().is_none());
        assert!(store.get_run("run-b").unwrap().is_some());
        assert_eq!(
            store
                .get_raw("profile:dev:auth:orders_oauth")
                .unwrap()
                .unwrap(),
            b"enc:v1:abc"
        );
        assert_eq!(
            store.get_raw("tc:item:tc-1").unwrap().unwrap(),
            br#"{"id":"tc-1"}"#
        );

        // 3. Pagination & filtering
        let page = store
            .list_runs_paginated(&RunListFilter {
                namespace: Some("orders".to_string()),
                state: Some("active".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.total, 1);
        assert_eq!(page.items[0].run_id, "run-active");

        // 4. Prune protects active runs and deletes expired/excess
        seed_test_run(
            store,
            "run-expired",
            "orders/old",
            "dev",
            "\"Completed\"",
            now - day * 40,
            Some(now - day * 40),
        );
        let report = store
            .prune_runs(Some(Duration::from_secs(30 * 86_400)), Some(0), now)
            .unwrap();
        assert_eq!(report.deleted, 2);
        assert_eq!(report.skipped_active, 1);
        assert!(store.get_run("run-active").unwrap().is_some());
        assert!(
            store
                .get_raw("profile:dev:auth:orders_oauth")
                .unwrap()
                .is_some()
        );

        // 5. Artifacts gzip round-trip & 25MB guard
        let csv_bytes = b"user_id,tier\nu1,gold\nu2,silver\n";
        store
            .put_run_artifact("run-active", "users.csv", "text/csv", csv_bytes)
            .await
            .unwrap();
        let loaded_art = store
            .get_run_artifact("run-active", "users.csv")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded_art.bytes, csv_bytes);
        let oversized = vec![b'a'; MAX_ARTIFACT_UNCOMPRESSED_BYTES + 1];
        assert!(
            store
                .put_run_artifact("run-active", "too_big.csv", "text/csv", &oversized)
                .await
                .is_err()
        );

        // 6. Metric buckets, leases, managers, workers, shards
        store
            .insert_metric_bucket(&MetricBucketRecord {
                run_id: "run-active".to_string(),
                shard_id: "s0".to_string(),
                worker_id: "w1".to_string(),
                bucket_start: now,
                step_name: "checkout".to_string(),
                protocol: "http".to_string(),
                passed_count: 10,
                failed_count: 1,
                unrecovered_failures: 1,
                min_latency_ms: 2,
                max_latency_ms: 50,
                sum_latency_ms: 120,
                histogram_bytes: vec![1, 2, 3],
                custom_metrics_json: "[]".to_string(),
                vu_stats_json: "[]".to_string(),
                shard_epoch: 1,
            })
            .await
            .unwrap();
        assert_eq!(
            store.list_metric_buckets("run-active").await.unwrap().len(),
            1
        );

        assert!(
            store
                .try_acquire_lease("scheduler", "mgr-1", 30, now)
                .await
                .unwrap()
        );
        assert!(
            !store
                .try_acquire_lease("scheduler", "mgr-2", 30, now + chrono::Duration::seconds(5))
                .await
                .unwrap()
        );
        assert!(
            store
                .try_acquire_lease(
                    "scheduler",
                    "mgr-2",
                    30,
                    now + chrono::Duration::seconds(31)
                )
                .await
                .unwrap()
        );

        store
            .upsert_manager(&ManagerRecord {
                manager_id: "mgr-1".to_string(),
                hostname: "host-1".to_string(),
                http_addr: "0.0.0.0:8080".to_string(),
                grpc_addr: "0.0.0.0:50051".to_string(),
                mode: "manager-only".to_string(),
                version: "0.4.4".to_string(),
                status: "Online".to_string(),
                is_scheduler_leader: true,
                cpu_pct: 5.0,
                rss_mb: 64.0,
                started_at: now,
                last_heartbeat_at: now,
            })
            .await
            .unwrap();
        assert_eq!(store.list_managers().await.unwrap().len(), 1);

        store
            .upsert_worker(&WorkerRecord {
                worker_id: "w-1".to_string(),
                manager_id: "mgr-1".to_string(),
                hostname: "worker-1".to_string(),
                kind: "remote".to_string(),
                version: "0.4.4".to_string(),
                status: "Online".to_string(),
                max_vus: 500,
                active_vus: 20,
                available_vus: 480,
                effective_available_vus: 480,
                active_shards: 1,
                cpu_pct: 12.0,
                mem_used_mb: 128.0,
                mem_total_mb: 1024.0,
                mem_pct: 12.5,
                accepting_work: true,
                tags_json: "{}".to_string(),
                started_at: now,
                last_heartbeat_at: now,
            })
            .await
            .unwrap();
        assert_eq!(store.list_workers().await.unwrap().len(), 1);

        store
            .create_shards(&[RunShardRecord {
                shard_id: "sh-1".to_string(),
                run_id: "run-active".to_string(),
                shard_index: 0,
                total_shards: 1,
                vu_start: 0,
                vu_end: 10,
                status: "Queued".to_string(),
                target_worker_id: Some("w-1".to_string()),
                worker_id: None,
                manager_id: None,
                lease_expires_at: None,
                error_message: None,
                created_at: now,
                started_at: None,
                completed_at: None,
                updated_at: now,
                shard_epoch: 1,
                reassignment_count: 0,
                reassigned_from_worker_id: None,
                requeue_deadline_at: None,
                is_elastic: false,
            }])
            .await
            .unwrap();
        assert_eq!(store.list_run_shards("run-active").await.unwrap().len(), 1);

        // 7. Data sources metadata + atomic data_feed_leases batch claims
        let ds_sha = "a".repeat(64);
        let ds_rec = DataSourceRecord {
            id: "ds-1".to_string(),
            name: "users_prod".to_string(),
            namespace: "orders".to_string(),
            format: "csv".to_string(),
            file_path: format!("{ds_sha}.data"),
            sha256: ds_sha.clone(),
            row_count: 1000,
            byte_size: 4096,
            headers_json: r#"["id","email"]"#.to_string(),
            tags_json: r#"["prod","pii"]"#.to_string(),
            index_format: "elias_fano".to_string(),
            index_byte_size: 256,
            created_at: now,
            updated_at: now,
        };
        store.insert_data_source(&ds_rec).await.unwrap();
        assert_eq!(
            store
                .get_data_source("users_prod")
                .await
                .unwrap()
                .unwrap()
                .id,
            "ds-1"
        );
        assert_eq!(
            store.get_data_source("ds-1").await.unwrap().unwrap().name,
            "users_prod"
        );
        assert_eq!(
            store
                .list_data_sources(Some("orders"), Some("pii"))
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .list_data_sources(Some("orders"), Some("missing"))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.count_data_sources_by_sha256(&ds_sha).await.unwrap(),
            1
        );

        store
            .upsert_data_feed_lease(&DataFeedLeaseRecord {
                run_id: "run-active".to_string(),
                source_name: "customers".to_string(),
                file_sha256: ds_sha.clone(),
                rng_seed: 0xDEAD_BEEF_CAFE_BABEu64,
                next_cursor: 0,
                total_scheduled: 10,
                updated_at: now,
            })
            .await
            .unwrap();
        assert!(store.is_data_source_in_active_run(&ds_sha).await.unwrap());

        let prom = PrometheusMetrics::new();
        let c1 = store
            .claim_data_feed_batch("run-active", "customers", 6, Some(&prom))
            .await
            .unwrap();
        assert_eq!(
            c1,
            DataFeedBatchClaim {
                start_cursor: 0,
                end_cursor: 6,
                total_scheduled: 10,
                exhausted: false,
            }
        );
        let c2 = store
            .claim_data_feed_batch("run-active", "customers", 6, Some(&prom))
            .await
            .unwrap();
        assert_eq!(
            c2,
            DataFeedBatchClaim {
                start_cursor: 6,
                end_cursor: 10,
                total_scheduled: 10,
                exhausted: true,
            }
        );
        let c3 = store
            .claim_data_feed_batch("run-active", "customers", 6, Some(&prom))
            .await
            .unwrap();
        assert_eq!(
            c3,
            DataFeedBatchClaim {
                start_cursor: 10,
                end_cursor: 10,
                total_scheduled: 10,
                exhausted: true,
            }
        );
        let lease_loaded = store
            .get_data_feed_lease("run-active", "customers")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease_loaded.rng_seed, 0xDEAD_BEEF_CAFE_BABEu64);
        assert_eq!(lease_loaded.next_cursor, 10);

        assert!(
            store
                .delete_data_source("users_prod")
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.count_data_sources_by_sha256(&ds_sha).await.unwrap(),
            0
        );

        // Cleanup
        assert!(store.delete_run("run-active").unwrap());
        assert!(store.delete_raw("profile:dev:auth:orders_oauth").unwrap());
        assert!(store.delete_raw("tc:item:tc-1").unwrap());
    }

    #[tokio::test]
    async fn test_sqlite_sql_store_parity_and_sync_bridge() {
        let temp = tempdir().unwrap();
        let store = SqlStore::new(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(store.backend_kind(), StorageBackendKind::Sqlite);
        store.ping().unwrap();
        verify_store_parity(&store).await;
        store.flush().unwrap();
    }

    #[tokio::test]
    async fn test_postgres_sql_store_parity_when_configured() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        if url.trim().is_empty() {
            return;
        }
        let temp = tempdir().unwrap();
        let store = SqlStore::connect(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            database_url: Some(url),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(store.backend_kind(), StorageBackendKind::Postgres);
        store.ping_async().await.unwrap();
        verify_store_parity(&store).await;
    }
}
