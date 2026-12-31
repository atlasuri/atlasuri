use crate::admin::auth::{ServerAuthConfig, server_auth_middleware};
use crate::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use crate::cluster::coordinator::ClusterCoordinator;
use crate::cluster::manager_grpc::{ManagerGrpcService, serve_manager_grpc};
use crate::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use crate::cluster::{ClusterServerConfig, LEADER_LEASE_TTL_SECS, LEASE_RETENTION, local_hostname};
use crate::engine::config::{
    LiveStatsInterval, MAX_ACTIVE_VUS_CAP, MAX_CONCURRENT_RUNS_CAP, StorageConfig,
    validate_concurrency_limits,
};
use crate::engine::feed_store::FeedStore;
use crate::engine::storage::ControlPlaneStore;
use crate::engine::storage::sql_store::{SqlStore, StorageBackendKind};
use crate::mcp::server::{McpBackend, McpServer, McpTransport};
use crate::metrics::{LiveRunRegistry, refresh_active_runs_live_telemetry};
use crate::profiles::SledProfileStore;
use crate::testcases::scheduler::TestScheduler;
use crate::testcases::store::SledTestCaseStore;
use crate::testcases::suite_runner::TestExecutionContext;
use actix_web::{
    App, HttpResponse, HttpServer, Responder, get, http::header, middleware::from_fn, web,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use rust_embed::Embed;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

#[derive(Serialize, Clone)]
pub struct SystemStatus {
    pub atlasuri_core: String,
    pub storage_backend: String,
    pub storage_status: String,
    pub cluster_mode: String,
    pub managers_online: usize,
    pub workers_online: usize,
    pub sled_store: String,
    pub postgres_store: String,
    pub mcp_server: String,
    pub uptime_seconds: u64,
    pub version: String,
    pub live_stats_interval: String,
}

#[derive(Serialize, Clone)]
pub struct SystemMetricSnapshot {
    pub timestamp: u64,
    pub cpu_usage: f32,
    pub memory_used: u64,
    pub memory_total: u64,
    pub network_rx: u64,
    pub network_tx: u64,
    pub tasks_created: usize,
    pub tasks_completed: usize,
}

pub const DEFAULT_CAPACITY_RETRY_AFTER_SECS: u64 = 5;
pub const MIN_CAPACITY_RETRY_AFTER_SECS: u64 = 1;
pub const MAX_CAPACITY_RETRY_AFTER_SECS: u64 = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConcurrencyLimitName {
    MaxConcurrentRuns,
    MaxActiveVus,
}

impl ConcurrencyLimitName {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MaxConcurrentRuns => "max_concurrent_runs",
            Self::MaxActiveVus => "max_active_vus",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitExceeded {
    pub limit_name: ConcurrencyLimitName,
    pub current_usage: usize,
    pub configured_limit: usize,
    pub requested: usize,
    pub retry_after_secs: u64,
    pub reason: String,
    pub active_runs: usize,
    pub max_concurrent_runs: usize,
    pub active_vus: u32,
    pub max_active_vus: u32,
}

impl LimitExceeded {
    #[must_use]
    pub fn to_error_json(&self) -> serde_json::Value {
        serde_json::json!({
            "error": "Concurrency limit exceeded",
            "code": "concurrency_limit_exceeded",
            "details": self.to_string(),
            "limit_name": self.limit_name.as_str(),
            "current_usage": self.current_usage,
            "configured_limit": self.configured_limit,
            "requested": self.requested,
            "retry_after_secs": self.retry_after_secs,
            "active_runs": self.active_runs,
            "max_concurrent_runs": self.max_concurrent_runs,
            "active_vus": self.active_vus,
            "max_active_vus": self.max_active_vus,
        })
    }

    #[must_use]
    pub fn from_http_rejection(
        status_code: u16,
        retry_after_header: Option<u64>,
        body: &str,
    ) -> Option<Self> {
        if status_code != 429 {
            return None;
        }
        let parsed = serde_json::from_str::<serde_json::Value>(body).ok()?;
        let limit_name = match parsed.get("limit_name").and_then(|v| v.as_str()) {
            Some("max_concurrent_runs") => ConcurrencyLimitName::MaxConcurrentRuns,
            Some("max_active_vus") => ConcurrencyLimitName::MaxActiveVus,
            _ => {
                let active_runs = parsed
                    .get("active_runs")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let max_runs = parsed
                    .get("max_concurrent_runs")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                if max_runs > 0 && active_runs >= max_runs {
                    ConcurrencyLimitName::MaxConcurrentRuns
                } else {
                    ConcurrencyLimitName::MaxActiveVus
                }
            }
        };
        let active_runs = parsed
            .get("active_runs")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize;
        let max_concurrent_runs = parsed
            .get("max_concurrent_runs")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize;
        let active_vus = parsed
            .get("active_vus")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let max_active_vus = parsed
            .get("max_active_vus")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let current_usage = parsed
            .get("current_usage")
            .and_then(|v| v.as_u64())
            .map_or_else(
                || match limit_name {
                    ConcurrencyLimitName::MaxConcurrentRuns => active_runs,
                    ConcurrencyLimitName::MaxActiveVus => active_vus as usize,
                },
                |v| v as usize,
            );
        let configured_limit = parsed
            .get("configured_limit")
            .and_then(|v| v.as_u64())
            .map_or_else(
                || match limit_name {
                    ConcurrencyLimitName::MaxConcurrentRuns => max_concurrent_runs,
                    ConcurrencyLimitName::MaxActiveVus => max_active_vus as usize,
                },
                |v| v as usize,
            );
        let requested = parsed
            .get("requested")
            .and_then(|v| v.as_u64())
            .unwrap_or(1) as usize;
        let retry_after_secs = retry_after_header
            .or_else(|| parsed.get("retry_after_secs").and_then(|v| v.as_u64()))
            .unwrap_or(DEFAULT_CAPACITY_RETRY_AFTER_SECS)
            .clamp(MIN_CAPACITY_RETRY_AFTER_SECS, MAX_CAPACITY_RETRY_AFTER_SECS);
        let reason = parsed
            .get("details")
            .and_then(|v| v.as_str())
            .or_else(|| parsed.get("error").and_then(|v| v.as_str()))
            .unwrap_or("Concurrency limit exceeded")
            .to_string();
        Some(Self {
            limit_name,
            current_usage,
            configured_limit,
            requested,
            retry_after_secs,
            reason,
            active_runs,
            max_concurrent_runs,
            active_vus,
            max_active_vus,
        })
    }
}

impl std::error::Error for LimitExceeded {}

impl fmt::Display for LimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (limit: {}, usage: {}/{}, retry_after_secs: {}, runs: {}/{}, vus: {}/{})",
            self.reason,
            self.limit_name.as_str(),
            self.current_usage,
            self.configured_limit,
            self.retry_after_secs,
            self.active_runs,
            self.max_concurrent_runs,
            self.active_vus,
            self.max_active_vus
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConcurrencySettingsSnapshot {
    pub max_concurrent_runs: usize,
    pub max_active_vus: u32,
    pub active_runs: usize,
    pub active_vus: u32,
    pub max_concurrent_runs_cap: usize,
    pub max_active_vus_cap: u32,
    pub over_limit: bool,
    pub updated_at: Option<DateTime<Utc>>,
    pub source: String,
}

#[derive(Debug, Clone)]
struct LimiterMetadata {
    updated_at: Option<DateTime<Utc>>,
    source: String,
}

pub struct RunLimiter {
    max_concurrent_runs: AtomicUsize,
    max_active_vus: AtomicU32,
    pub active_runs: AtomicUsize,
    pub active_vus: AtomicU32,
    next_permit_id: AtomicU64,
    active_deadlines: hotpath::wrap::std::sync::Mutex<HashMap<u64, Instant>>,
    default_retry_after_secs: u64,
    guard: hotpath::wrap::std::sync::Mutex<()>,
    meta: hotpath::wrap::std::sync::Mutex<LimiterMetadata>,
}

impl RunLimiter {
    #[must_use]
    pub fn new(max_concurrent_runs: usize, max_active_vus: u32) -> Self {
        let default_retry_after_secs = std::env::var("ATLASURI_CAPACITY_RETRY_AFTER_SECS")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&v| v >= MIN_CAPACITY_RETRY_AFTER_SECS)
            .unwrap_or(DEFAULT_CAPACITY_RETRY_AFTER_SECS)
            .clamp(MIN_CAPACITY_RETRY_AFTER_SECS, MAX_CAPACITY_RETRY_AFTER_SECS);
        Self {
            max_concurrent_runs: AtomicUsize::new(max_concurrent_runs),
            max_active_vus: AtomicU32::new(max_active_vus),
            active_runs: AtomicUsize::new(0),
            active_vus: AtomicU32::new(0),
            next_permit_id: AtomicU64::new(1),
            active_deadlines: hotpath::mutex!(
                Mutex::new(HashMap::new()),
                label = "limiter_deadlines"
            ),
            default_retry_after_secs,
            guard: hotpath::mutex!(Mutex::new(()), label = "limiter_guard"),
            meta: hotpath::mutex!(
                Mutex::new(LimiterMetadata {
                    updated_at: None,
                    source: "default".to_string(),
                }),
                label = "limiter_meta"
            ),
        }
    }

    #[must_use]
    pub fn max_concurrent_runs(&self) -> usize {
        self.max_concurrent_runs.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn max_active_vus(&self) -> u32 {
        self.max_active_vus.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn active_runs(&self) -> usize {
        self.active_runs.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn active_vus(&self) -> u32 {
        self.active_vus.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn metadata(&self) -> (Option<DateTime<Utc>>, String) {
        let guard = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        (guard.updated_at, guard.source.clone())
    }

    pub fn set_metadata(&self, updated_at: Option<DateTime<Utc>>, source: impl Into<String>) {
        let mut guard = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        guard.updated_at = updated_at;
        guard.source = source.into();
    }

    /// Validates and updates runtime concurrency limits without killing in-flight runs.
    pub fn update_limits(
        &self,
        max_concurrent_runs: usize,
        max_active_vus: u32,
        updated_at: Option<DateTime<Utc>>,
        source: impl Into<String>,
    ) -> std::result::Result<(), String> {
        validate_concurrency_limits(max_concurrent_runs, max_active_vus)?;
        let _lock = self.guard.lock().unwrap_or_else(|e| e.into_inner());
        self.max_concurrent_runs
            .store(max_concurrent_runs, Ordering::Release);
        self.max_active_vus.store(max_active_vus, Ordering::Release);
        let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        meta.updated_at = updated_at;
        meta.source = source.into();
        Ok(())
    }

    /// Applies persisted limits from another Manager only if `updated_at` is newer.
    pub fn sync_if_newer(
        &self,
        max_concurrent_runs: usize,
        max_active_vus: u32,
        updated_at: DateTime<Utc>,
    ) -> bool {
        if validate_concurrency_limits(max_concurrent_runs, max_active_vus).is_err() {
            return false;
        }
        let _lock = self.guard.lock().unwrap_or_else(|e| e.into_inner());
        let mut meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current_ts) = meta.updated_at
            && updated_at <= current_ts
        {
            return false;
        }
        self.max_concurrent_runs
            .store(max_concurrent_runs, Ordering::Release);
        self.max_active_vus.store(max_active_vus, Ordering::Release);
        meta.updated_at = Some(updated_at);
        meta.source = "persisted".to_string();
        true
    }

    #[must_use]
    pub fn snapshot(&self) -> ConcurrencySettingsSnapshot {
        let _lock = self.guard.lock().unwrap_or_else(|e| e.into_inner());
        let max_runs = self.max_concurrent_runs.load(Ordering::Acquire);
        let max_vus = self.max_active_vus.load(Ordering::Acquire);
        let cur_runs = self.active_runs.load(Ordering::Acquire);
        let cur_vus = self.active_vus.load(Ordering::Acquire);
        let meta = self.meta.lock().unwrap_or_else(|e| e.into_inner());
        ConcurrencySettingsSnapshot {
            max_concurrent_runs: max_runs,
            max_active_vus: max_vus,
            active_runs: cur_runs,
            active_vus: cur_vus,
            max_concurrent_runs_cap: MAX_CONCURRENT_RUNS_CAP,
            max_active_vus_cap: MAX_ACTIVE_VUS_CAP,
            over_limit: cur_runs > max_runs || cur_vus > max_vus,
            updated_at: meta.updated_at,
            source: meta.source.clone(),
        }
    }

    fn suggested_retry_after_secs(&self) -> u64 {
        let now = Instant::now();
        let earliest = self
            .active_deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .copied()
            .filter(|&deadline| deadline > now)
            .min();
        match earliest {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(now);
                let secs = ((remaining.as_millis().saturating_add(999)) / 1000) as u64;
                secs.clamp(MIN_CAPACITY_RETRY_AFTER_SECS, MAX_CAPACITY_RETRY_AFTER_SECS)
            }
            None => self.default_retry_after_secs,
        }
    }

    pub fn try_acquire(
        self: &Arc<Self>,
        requested_vus: u32,
    ) -> std::result::Result<RunPermit, LimitExceeded> {
        self.try_acquire_with_hint(requested_vus, None)
    }

    #[hotpath::measure]
    pub fn try_acquire_with_hint(
        self: &Arc<Self>,
        requested_vus: u32,
        estimated_duration: Option<Duration>,
    ) -> std::result::Result<RunPermit, LimitExceeded> {
        let _lock = self.guard.lock().unwrap_or_else(|e| e.into_inner());
        let max_runs = self.max_concurrent_runs.load(Ordering::Acquire);
        let max_vus = self.max_active_vus.load(Ordering::Acquire);
        let cur_runs = self.active_runs.load(Ordering::Acquire);
        let cur_vus = self.active_vus.load(Ordering::Acquire);

        if cur_runs >= max_runs {
            let retry_after_secs = self.suggested_retry_after_secs();
            return Err(LimitExceeded {
                limit_name: ConcurrencyLimitName::MaxConcurrentRuns,
                current_usage: cur_runs,
                configured_limit: max_runs,
                requested: 1,
                retry_after_secs,
                reason: "Maximum concurrent runs reached".to_string(),
                active_runs: cur_runs,
                max_concurrent_runs: max_runs,
                active_vus: cur_vus,
                max_active_vus: max_vus,
            });
        }

        if cur_vus.saturating_add(requested_vus) > max_vus {
            let retry_after_secs = self.suggested_retry_after_secs();
            return Err(LimitExceeded {
                limit_name: ConcurrencyLimitName::MaxActiveVus,
                current_usage: cur_vus as usize,
                configured_limit: max_vus as usize,
                requested: requested_vus as usize,
                retry_after_secs,
                reason: format!("Requested {} VUs exceeds available capacity", requested_vus),
                active_runs: cur_runs,
                max_concurrent_runs: max_runs,
                active_vus: cur_vus,
                max_active_vus: max_vus,
            });
        }

        let permit_id = self.next_permit_id.fetch_add(1, Ordering::Relaxed);
        if let Some(dur) = estimated_duration
            && !dur.is_zero()
            && let Some(deadline) = Instant::now().checked_add(dur)
        {
            self.active_deadlines
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(permit_id, deadline);
        }

        self.active_runs.fetch_add(1, Ordering::AcqRel);
        self.active_vus.fetch_add(requested_vus, Ordering::AcqRel);

        Ok(RunPermit {
            limiter: Arc::clone(self),
            permit_id,
            vus: requested_vus,
        })
    }
}

/// Estimates run duration from `ExecutionPlan` so `RunLimiter` can suggest `Retry-After` delays.
#[must_use]
pub fn estimated_plan_duration(plan: &crate::engine::state::ExecutionPlan) -> Duration {
    let ramp_ms = plan.config.ramp_up.as_ref().map_or(0, |r| r.duration_ms);
    let total_ms = match plan.config.run_duration_ms {
        Some(dur) => ramp_ms.saturating_add(dur),
        None => plan.config.timeout_ms,
    };
    Duration::from_millis(total_ms)
}

pub struct RunPermit {
    limiter: Arc<RunLimiter>,
    permit_id: u64,
    vus: u32,
}

impl Drop for RunPermit {
    fn drop(&mut self) {
        self.limiter
            .active_deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.permit_id);
        self.limiter.active_runs.fetch_sub(1, Ordering::AcqRel);
        self.limiter
            .active_vus
            .fetch_sub(self.vus, Ordering::AcqRel);
    }
}

/// Initializes [`RunLimiter`] at startup applying CLI/env override precedence over persisted settings.
pub async fn init_limiter_from_store(store: &SqlStore, config: &StorageConfig) -> Arc<RunLimiter> {
    let persisted = match store.get_concurrency_limits_async().await {
        Ok(val) => val,
        Err(e) => {
            warn!("failed loading persisted concurrency_limits from SQL store: {e}");
            None
        }
    };

    let any_override = config.max_concurrent_runs_override || config.max_active_vus_override;
    let max_runs = if config.max_concurrent_runs_override {
        config.max_concurrent_runs
    } else if let Some(ref p) = persisted {
        p.max_concurrent_runs
    } else {
        config.max_concurrent_runs
    };
    let max_vus = if config.max_active_vus_override {
        config.max_active_vus
    } else if let Some(ref p) = persisted {
        p.max_active_vus
    } else {
        config.max_active_vus
    };

    let limiter = Arc::new(RunLimiter::new(max_runs, max_vus));
    if any_override {
        // Explicit CLI/env overrides take precedence over older persisted settings,
        // while newer runtime PUT updates after startup continue syncing across Managers.
        limiter.set_metadata(Some(Utc::now()), "cli_or_env");
    } else if let Some(p) = persisted {
        limiter.set_metadata(Some(p.updated_at), "persisted");
    } else {
        limiter.set_metadata(None, "default");
    }
    limiter
}

/// Synchronizes in-memory [`RunLimiter`] from persisted `server_settings` when a newer write exists.
#[hotpath::measure]
pub async fn sync_concurrency_limits_from_store(
    store: &SqlStore,
    limiter: &RunLimiter,
) -> Result<bool> {
    let Some(persisted) = store.get_concurrency_limits_async().await? else {
        return Ok(false);
    };
    Ok(limiter.sync_if_newer(
        persisted.max_concurrent_runs,
        persisted.max_active_vus,
        persisted.updated_at,
    ))
}

pub struct AppState {
    pub status: Arc<RwLock<SystemStatus>>,
    pub metrics_history: Arc<RwLock<VecDeque<SystemMetricSnapshot>>>,
    pub store: Arc<SqlStore>,
    pub feed_store: Arc<FeedStore>,
    pub profiles: Arc<SledProfileStore>,
    pub testcases: Arc<SledTestCaseStore>,
    pub limiter: Arc<RunLimiter>,
    pub auth: Arc<ServerAuthConfig>,
    pub prometheus: Arc<PrometheusMetrics>,
    pub retention_ttl: Option<Duration>,
    pub retention_max_runs: Option<usize>,
    pub distributed_dispatch: bool,
    pub run_runtime: tokio::runtime::Handle,
    pub live_stats_interval: LiveStatsInterval,
    pub live_registry: Arc<LiveRunRegistry>,
}

impl AppState {
    /// Returns a multi-threaded Tokio runtime handle for dispatching background `RunManager` tasks
    /// safely from single-threaded Actix-web HTTP worker threads.
    #[must_use]
    pub fn run_runtime_handle(&self) -> tokio::runtime::Handle {
        if self.run_runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            self.run_runtime.clone()
        } else {
            crate::engine::manager::multi_thread_runtime_handle()
        }
    }
}

#[get("/health")]
async fn health() -> impl Responder {
    HttpResponse::Ok().json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

#[get("/metrics")]
async fn prometheus_metrics(data: web::Data<AppState>) -> impl Responder {
    if let Ok(runs) = data.store.list_runs() {
        data.prometheus.set_sled_runs_stored(runs.len() as u64);
    }
    if let Ok(summary) = data.testcases.counts_summary() {
        data.prometheus.set_testcase_inventory(&summary);
    }
    if let Ok(topo) =
        crate::cluster::topology::build_cluster_topology(&data.store, Utc::now()).await
    {
        data.prometheus.set_cluster_topology(&topo.summary);
    }
    let (pool_total, pool_idle) = data.store.pool_stats();
    data.prometheus
        .set_db_pool_metrics(data.store.max_connections(), pool_total, pool_idle);
    refresh_active_runs_live_telemetry(
        &data.store,
        &data.live_registry,
        &data.prometheus,
        data.live_stats_interval,
        false,
    )
    .await;
    let body = crate::admin::secrets_api::render_metrics(&data.prometheus, &data.limiter);
    HttpResponse::Ok()
        .content_type("text/plain; version=0.0.4; charset=utf-8")
        .body(body)
}

#[get("/api/status")]
async fn status(data: web::Data<AppState>) -> impl Responder {
    let mut current_status = data.status.read().await.clone();
    if let Ok(topo) =
        crate::cluster::topology::build_cluster_topology(&data.store, Utc::now()).await
    {
        current_status.managers_online = topo.summary.managers_online;
        current_status.workers_online = topo.summary.workers_online;
    }
    HttpResponse::Ok().json(current_status)
}

#[derive(Embed)]
#[folder = "ui/dist"]
struct AdminUiAssets;

fn serve_embedded_index() -> HttpResponse {
    match AdminUiAssets::get("index.html") {
        Some(asset) => HttpResponse::Ok()
            .content_type("text/html; charset=utf-8")
            .insert_header((header::CACHE_CONTROL, "no-cache"))
            .body(asset.data.into_owned()),
        None => HttpResponse::ServiceUnavailable()
            .content_type("text/plain; charset=utf-8")
            .body(
                "Admin UI assets not built. Run: npm --prefix ui ci && npm --prefix ui run build",
            ),
    }
}

#[get("/")]
async fn index() -> impl Responder {
    serve_embedded_index()
}

#[get("/{tail:.*}")]
async fn serve_ui_asset(path: web::Path<String>) -> impl Responder {
    let raw = path.into_inner();
    let tail = raw.trim_start_matches('/');
    if tail.is_empty() {
        return serve_embedded_index();
    }
    if tail == "api"
        || tail.starts_with("api/")
        || tail == "debug"
        || tail.starts_with("debug/")
        || tail == ".gitkeep"
    {
        return HttpResponse::NotFound().finish();
    }
    if let Some(asset) = AdminUiAssets::get(tail) {
        let mime = mime_guess::from_path(tail).first_or_octet_stream();
        let cache_control = if tail.starts_with("assets/") {
            "public, max-age=31536000, immutable"
        } else {
            "no-cache"
        };
        return HttpResponse::Ok()
            .content_type(mime.as_ref())
            .insert_header((header::CACHE_CONTROL, cache_control))
            .body(asset.data.into_owned());
    }

    let last_segment = tail.rsplit('/').next().unwrap_or("");
    if tail.starts_with("assets/") || last_segment.contains('.') {
        return HttpResponse::NotFound().finish();
    }

    serve_embedded_index()
}

pub fn configure_admin_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(health)
        .service(prometheus_metrics)
        .service(status);
    crate::admin::pprof::configure_pprof_routes(cfg);
    crate::admin::api::configure_api_routes(cfg);
    crate::admin::cluster_api::configure_cluster_routes(cfg);
    cfg.service(index).service(serve_ui_asset);
}

pub async fn start_admin_server(
    host: String,
    port: u16,
    config: StorageConfig,
    mcp_port: Option<u16>,
    auth: Arc<ServerAuthConfig>,
    cluster: ClusterServerConfig,
) -> Result<()> {
    info!(
        "Starting Atlasuri Admin UI & API on http://{}:{}",
        host, port
    );

    let sql_store = Arc::new(SqlStore::connect(&config).await?);
    let feed_store = Arc::new(FeedStore::from_env(sql_store.data_dir())?);
    let profile_store = Arc::new(SledProfileStore::new(sql_store.clone())?);
    let testcase_store = Arc::new(SledTestCaseStore::new(sql_store.clone()));
    let limiter = init_limiter_from_store(&sql_store, &config).await;
    match sql_store.get_flight_limits_async().await {
        Ok(Some(persisted)) => {
            if let Err(e) = crate::engine::config::set_current_flight_limits(
                persisted.max_bytes,
                persisted.max_rows,
            ) {
                warn!("failed applying persisted arrow_flight_limits: {e}");
            }
        }
        Ok(None) => {}
        Err(e) => warn!("failed loading persisted arrow_flight_limits from SQL store: {e}"),
    }
    let prometheus = Arc::new(PrometheusMetrics::new());
    if let Ok(initial_runs) = sql_store.list_runs() {
        prometheus.set_sled_runs_stored(initial_runs.len() as u64);
    }
    if let Ok(summary) = testcase_store.counts_summary() {
        prometheus.set_testcase_inventory(&summary);
    }

    let (pool_total, pool_idle) = sql_store.pool_stats();
    prometheus.set_db_pool_metrics(sql_store.max_connections(), pool_total, pool_idle);

    let backend_kind = sql_store.backend_kind();
    let backend_label = backend_kind.as_str().to_string();
    info!(
        backend = %backend_label,
        manager_id = %cluster.manager_id,
        manager_only = cluster.manager_only,
        db_max_connections = sql_store.max_connections(),
        db_max_connections_source = %sql_store.db_max_connections_source(),
        "Initialized unified SQL storage"
    );

    let hostname = local_hostname();
    let http_addr = format!("http://{host}:{port}");
    let grpc_listener = tokio::net::TcpListener::bind((host.as_str(), cluster.grpc_port)).await?;
    let local_grpc_port = grpc_listener.local_addr()?.port();
    let grpc_addr = format!("http://{host}:{local_grpc_port}");
    let autoscaler_cfg = crate::cluster::autoscaler::AutoscalerConfig::from_env(
        grpc_addr.clone(),
        cluster.embedded_worker_max_vus.max(1),
    );
    let webhook_client = if autoscaler_cfg.webhook_url.is_some() {
        match crate::cluster::autoscaler::ScaleWebhookClient::new(autoscaler_cfg.clone()) {
            Ok(c) => Some(Arc::new(c)),
            Err(e) => {
                warn!("failed to initialize scale webhook client: {e}");
                None
            }
        }
    } else {
        None
    };
    let coordinator = ClusterCoordinator::new(
        sql_store.clone(),
        cluster.manager_id.clone(),
        hostname,
        http_addr,
        grpc_addr,
        cluster.manager_only,
    )
    .with_prometheus(Arc::clone(&prometheus))
    .with_autoscaler(autoscaler_cfg, webhook_client)
    .with_limiter_max_vus(limiter.max_active_vus() as u64);
    let now = Utc::now();
    if let Err(e) = coordinator.heartbeat_manager_once(0.0, 0.0, now).await {
        warn!(manager_id = %cluster.manager_id, "initial manager registration heartbeat failed: {e}");
    }
    let coordinator_cancel = tokio_util::sync::CancellationToken::new();
    let embedded_worker_cancel = tokio_util::sync::CancellationToken::new();
    let grpc_cancel = tokio_util::sync::CancellationToken::new();

    let live_registry = Arc::new(LiveRunRegistry::new());

    let grpc_service = ManagerGrpcService::new(
        sql_store.clone(),
        profile_store.clone(),
        coordinator.clone(),
        cluster.worker_token.clone(),
        Some(prometheus.clone()),
    )
    .with_feed_store(Arc::clone(&feed_store))
    .with_live_registry(Arc::clone(&live_registry))
    .with_limiter(Arc::clone(&limiter));
    let headroom_svc = grpc_service.clone();
    let bg_coordinator = coordinator
        .clone()
        .with_adaptive_headroom_fn(Arc::new(move || headroom_svc.compute_adaptive_headroom_vus()));
    bg_coordinator.spawn_background_tasks(None, coordinator_cancel.clone());
    let grpc_cancel_task = grpc_cancel.clone();
    let grpc_handle = tokio::spawn(async move {
        if let Err(e) = serve_manager_grpc(grpc_listener, grpc_service, grpc_cancel_task).await {
            error!("Cluster gRPC server exited with error: {e:#}");
        }
    });

    let embedded_worker_handle: Option<(String, tokio::task::JoinHandle<()>)> =
        if !cluster.manager_only {
            let mut embedded_cfg = WorkerAgentConfig::remote_default(
                format!("http://127.0.0.1:{local_grpc_port}"),
                cluster.embedded_worker_max_vus,
            );
            let embedded_worker_id = format!("{}-embedded", cluster.manager_id);
            embedded_cfg.worker_id = embedded_worker_id.clone();
            embedded_cfg.kind = "embedded".to_string();
            embedded_cfg.worker_token = cluster.worker_token.clone();
            let embedded_cancel_task = embedded_worker_cancel.clone();
            let handle = tokio::spawn(async move {
                let agent = WorkerAgent::new(embedded_cfg);
                if let Err(e) = agent.run(embedded_cancel_task).await {
                    error!("Embedded worker agent exited with error: {e:#}");
                }
            });
            Some((embedded_worker_id, handle))
        } else {
            None
        };

    let initial_pg_status = match backend_kind {
        StorageBackendKind::Postgres => "Green".to_string(),
        StorageBackendKind::Sqlite => "Disabled (SQLite)".to_string(),
    };

    let initial_mcp_status = if let Some(mp) = mcp_port {
        format!("Green (:{})", mp)
    } else {
        "Disabled".to_string()
    };

    let shared_status = Arc::new(RwLock::new(SystemStatus {
        atlasuri_core: "Active".to_string(),
        storage_backend: backend_label,
        storage_status: "Healthy".to_string(),
        cluster_mode: coordinator.mode.clone(),
        managers_online: 1,
        workers_online: usize::from(!cluster.manager_only),
        sled_store: "Green".to_string(),
        postgres_store: initial_pg_status,
        mcp_server: initial_mcp_status,
        uptime_seconds: 0,
        version: env!("CARGO_PKG_VERSION").to_string(),
        live_stats_interval: config.live_stats_interval.as_str().to_string(),
    }));

    // Spawn Simulator Server on port + 1
    let sim_store = sql_store.clone();
    let sim_port = port + 1;
    tokio::spawn(async move {
        if let Err(e) = crate::simulator::server::run_simulator(sim_port, sim_store).await {
            error!("Simulator server failed: {}", e);
        }
    });

    // Spawn Embedded MCP Server (SSE) if enabled
    if let Some(mp) = mcp_port {
        let mcp_backend = McpBackend::Embedded {
            store: sql_store.clone(),
            profiles: profile_store.clone(),
            testcases: testcase_store.clone(),
            limiter: limiter.clone(),
            prometheus: Some(prometheus.clone()),
        };
        let mcp_host = host.clone();
        let mcp_status = shared_status.clone();
        let mcp_auth = Arc::clone(&auth);
        tokio::spawn(async move {
            let server = McpServer::new(
                McpTransport::Sse {
                    host: mcp_host,
                    port: mp,
                },
                mcp_backend,
            )
            .with_auth(mcp_auth);
            if let Err(e) = server.start().await {
                error!("Embedded MCP server failed: {}", e);
                let mut lock = mcp_status.write().await;
                lock.mcp_server = "Offline".to_string();
            }
        });
    }

    let metrics_history = Arc::new(RwLock::new(VecDeque::with_capacity(720)));
    let run_runtime = crate::engine::manager::multi_thread_runtime_handle();

    let app_state = web::Data::new(AppState {
        status: shared_status.clone(),
        metrics_history: metrics_history.clone(),
        store: sql_store.clone(),
        feed_store: feed_store.clone(),
        profiles: profile_store.clone(),
        testcases: testcase_store.clone(),
        limiter: limiter.clone(),
        auth: Arc::clone(&auth),
        prometheus: prometheus.clone(),
        retention_ttl: config.retention_ttl,
        retention_max_runs: config.retention_max_runs,
        distributed_dispatch: true,
        run_runtime: run_runtime.clone(),
        live_stats_interval: config.live_stats_interval,
        live_registry: Arc::clone(&live_registry),
    });

    let scheduler_coord = coordinator.clone();
    let scheduler_manager_id = cluster.manager_id.clone();
    let scheduler_cancel = coordinator_cancel.clone();
    let scheduler = TestScheduler::new(TestExecutionContext {
        store: sql_store.clone(),
        profiles: profile_store.clone(),
        testcases: testcase_store.clone(),
        limiter: limiter.clone(),
        prometheus: Some(prometheus.clone()),
        run_runtime: Some(run_runtime),
    });
    tokio::spawn(async move {
        scheduler
            .run_loop_with_lease_cancel(
                scheduler_manager_id,
                Arc::clone(&scheduler_coord.is_scheduler_leader),
                scheduler_cancel,
            )
            .await;
    });

    // Spawn Background Health Monitor
    let monitor_status = shared_status.clone();
    let monitor_config = config.clone();
    let health_store = sql_store.clone();
    tokio::spawn(async move {
        let start_time = Instant::now();
        let mut interval = tokio::time::interval(Duration::from_millis(
            monitor_config.health_check_interval_ms,
        ));

        loop {
            interval.tick().await;
            let uptime = start_time.elapsed().as_secs();

            let ping_ok = match health_store.ping_async().await {
                Ok(()) => true,
                Err(e) => {
                    warn!("SQL storage health ping failed: {}", e);
                    false
                }
            };
            let storage_status = if ping_ok {
                "Healthy".to_string()
            } else {
                "Degraded".to_string()
            };
            let sled_status = if ping_ok {
                "Green".to_string()
            } else {
                "Offline".to_string()
            };
            let pg_status = match health_store.backend_kind() {
                StorageBackendKind::Postgres => {
                    if ping_ok {
                        "Green".to_string()
                    } else {
                        "Offline".to_string()
                    }
                }
                StorageBackendKind::Sqlite => "Disabled (SQLite)".to_string(),
            };

            let mut write_lock = monitor_status.write().await;
            write_lock.uptime_seconds = uptime;
            write_lock.storage_status = storage_status;
            write_lock.sled_store = sled_status;
            write_lock.postgres_store = pg_status;
        }
    });

    // Spawn System Metrics Collector
    let monitor_metrics = metrics_history.clone();
    let monitor_store = sql_store.clone();
    let monitor_tc = testcase_store.clone();
    let monitor_prom = prometheus.clone();
    tokio::spawn(async move {
        let mut sys = sysinfo::System::new_all();
        let mut networks = sysinfo::Networks::new_with_refreshed_list();
        let pid = sysinfo::get_current_pid().ok();
        let mut interval = tokio::time::interval(Duration::from_secs(10));

        loop {
            interval.tick().await;

            sys.refresh_cpu_usage();
            sys.refresh_memory();
            networks.refresh();

            let cpu_usage = sys.global_cpu_info().cpu_usage();
            let memory_used = sys.used_memory();
            let memory_total = sys.total_memory();
            let (proc_cpu_usage, proc_memory_used) =
                sample_current_process_resources(&mut sys, pid);

            let mut network_rx = 0;
            let mut network_tx = 0;
            for (_interface_name, data) in &networks {
                network_rx += data.received();
                network_tx += data.transmitted();
            }

            let mut tasks_created = 0;
            let mut tasks_completed = 0;
            if let Ok(runs) = monitor_store.list_runs() {
                tasks_created = runs.len();
                for run_id in runs {
                    if let Ok(Some(state)) = monitor_store.get_run_state(&run_id)
                        && (state.contains("Completed")
                            || state.contains("Failed")
                            || state.contains("Cancelled"))
                    {
                        tasks_completed += 1;
                    }
                }
            }

            monitor_prom.set_process_resources(proc_cpu_usage, proc_memory_used, memory_total);
            monitor_prom.set_sled_runs_stored(tasks_created as u64);
            if let Ok(summary) = monitor_tc.counts_summary() {
                monitor_prom.set_testcase_inventory(&summary);
            }

            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);

            let mut metrics_lock = monitor_metrics.write().await;
            if metrics_lock.len() >= 720 {
                metrics_lock.pop_front();
            }
            metrics_lock.push_back(SystemMetricSnapshot {
                timestamp,
                cpu_usage,
                memory_used,
                memory_total,
                network_rx,
                network_tx,
                tasks_created,
                tasks_completed,
            });
        }
    });

    // Spawn periodic live in-run telemetry snapshot & progress publisher
    {
        let live_store = sql_store.clone();
        let live_reg = Arc::clone(&live_registry);
        let live_prom = prometheus.clone();
        let live_interval = config.live_stats_interval;
        let live_cancel = coordinator_cancel.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(live_interval.as_duration());
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = live_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        refresh_active_runs_live_telemetry(
                            &live_store,
                            &live_reg,
                            &live_prom,
                            live_interval,
                            true,
                        )
                        .await;
                    }
                }
            }
        });
    }

    // Spawn periodic multi-Manager concurrency limit sync from SqlStore (5s interval)
    {
        let sync_store = sql_store.clone();
        let sync_limiter = Arc::clone(&limiter);
        let sync_cancel = coordinator_cancel.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = sync_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        if let Err(e) =
                            sync_concurrency_limits_from_store(&sync_store, &sync_limiter).await
                        {
                            warn!("failed syncing concurrency_limits from SQL store: {e}");
                        }
                    }
                }
            }
        });
    }

    // Spawn periodic retention sweeper when TTL or max_runs is enabled (leader-lease guarded)
    if config.retention_ttl.is_some() || config.retention_max_runs.is_some() {
        let ret_store = sql_store.clone();
        let ret_prom = prometheus.clone();
        let ret_manager_id = cluster.manager_id.clone();
        let ttl = config.retention_ttl;
        let max_runs = config.retention_max_runs;
        let sweep_interval = config.retention_sweep_interval.max(Duration::from_secs(1));
        let initial_delay = sweep_interval.min(Duration::from_secs(30));
        let ret_cancel = coordinator_cancel.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = ret_cancel.cancelled() => return,
                _ = tokio::time::sleep(initial_delay) => {}
            }
            let mut ticker = tokio::time::interval(sweep_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ret_cancel.cancelled() => break,
                    _ = ticker.tick() => {}
                }
                let now = Utc::now();
                let acquired = match ret_store
                    .try_acquire_lease(LEASE_RETENTION, &ret_manager_id, LEADER_LEASE_TTL_SECS, now)
                    .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        warn!(manager_id = %ret_manager_id, "retention lease check failed: {e}");
                        false
                    }
                };
                if !acquired {
                    continue;
                }
                match ret_store.prune_runs(ttl, max_runs, now) {
                    Ok(report) => {
                        if report.deleted > 0 {
                            info!(
                                scanned = report.scanned,
                                deleted = report.deleted,
                                skipped_active = report.skipped_active,
                                "retention sweep pruned expired/excess runs"
                            );
                            ret_prom.add_retention_pruned(report.deleted as u64);
                        }
                        if let Ok(remaining) = ret_store.list_runs() {
                            ret_prom.set_sled_runs_stored(remaining.len() as u64);
                        }
                    }
                    Err(e) => {
                        warn!("retention sweep failed: {}", e);
                    }
                }
            }
        });
    }

    let server = HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes)
    })
    .disable_signals()
    .shutdown_timeout(1)
    .bind((host.as_str(), port))?
    .run();
    let http_handle = server.handle();
    let mut http_task = tokio::spawn(server);

    let shutdown_signal = tokio_util::sync::CancellationToken::new();
    let signal_trigger = shutdown_signal.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        let _ = s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        signal_trigger.cancel();
    });

    let mut http_result: std::io::Result<()> = Ok(());
    let mut http_done = false;
    tokio::select! {
        res = &mut http_task => {
            http_done = true;
            match res {
                Ok(r) => http_result = r,
                Err(e) => warn!("Admin HTTP server task panicked: {e}"),
            }
        }
        _ = shutdown_signal.cancelled() => {
            info!(manager_id = %cluster.manager_id, "shutdown signal received; starting graceful cluster deregistration");
        }
    }

    // Ordered sub-second shutdown:
    // 1. Stop manager heartbeats and lease renewals immediately.
    coordinator_cancel.cancel();
    // 2. Drain embedded worker while local gRPC is still serving.
    embedded_worker_cancel.cancel();
    // 3. Mark manager Offline and release all held leader leases.
    match tokio::time::timeout(
        Duration::from_secs(3),
        coordinator.deregister_self(Utc::now()),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(e)) => warn!(manager_id = %cluster.manager_id, "manager deregistration failed: {e}"),
        Err(_) => warn!(manager_id = %cluster.manager_id, "manager deregistration timed out"),
    }
    // 4. Stop HTTP server gracefully.
    if !http_done {
        let _ = tokio::time::timeout(Duration::from_millis(1500), http_handle.stop(true)).await;
        if let Ok(Ok(r)) = tokio::time::timeout(Duration::from_millis(500), http_task).await
            && http_result.is_ok()
        {
            http_result = r;
        }
    }
    // 5. Wait for embedded worker drain & belt-and-suspenders mark offline.
    if let Some((worker_id, handle)) = embedded_worker_handle {
        if tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .is_err()
        {
            warn!(worker_id = %worker_id, "embedded worker drain timed out");
        }
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            sql_store.mark_worker_offline(&worker_id, Utc::now()),
        )
        .await;
    }
    // 6. Stop gRPC server after worker deregistration has landed.
    grpc_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), grpc_handle).await;

    if let Err(e) = sql_store.flush() {
        warn!("Failed to flush SQL store on shutdown: {}", e);
    } else {
        info!("Flushed SQL store cleanly on shutdown");
    }

    http_result?;
    Ok(())
}

/// Samples the current `atlasuri` process CPU percentage and resident memory (RSS) in bytes.
fn sample_current_process_resources(
    sys: &mut sysinfo::System,
    pid: Option<sysinfo::Pid>,
) -> (f64, u64) {
    if let Some(p) = pid
        && sys.refresh_process(p)
        && let Some(proc_info) = sys.process(p)
    {
        return (f64::from(proc_info.cpu_usage()), proc_info.memory());
    }
    (0.0, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sample_current_process_resources_returns_process_rss_and_cpu() {
        let mut sys = sysinfo::System::new();
        sys.refresh_memory();
        let pid = sysinfo::get_current_pid().ok();
        assert!(pid.is_some(), "current process pid should be available");

        let (cpu_pct, rss_bytes) = sample_current_process_resources(&mut sys, pid);
        assert!(cpu_pct.is_finite() && cpu_pct >= 0.0);
        assert!(rss_bytes > 0, "process RSS must be non-zero");
        assert!(
            rss_bytes < sys.total_memory(),
            "process RSS ({rss_bytes}) should be less than total system memory ({})",
            sys.total_memory()
        );
    }

    #[test]
    fn test_sample_current_process_resources_missing_pid_returns_zero() {
        let mut sys = sysinfo::System::new();
        assert_eq!(sample_current_process_resources(&mut sys, None), (0.0, 0));
    }
}
