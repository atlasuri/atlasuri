use crate::admin::auth::{ServerAuthConfig, server_auth_middleware};
use crate::admin::metrics::{PrometheusMetrics, http_metrics_middleware};
use crate::cluster::coordinator::ClusterCoordinator;
use crate::cluster::manager_grpc::{ManagerGrpcService, serve_manager_grpc};
use crate::cluster::worker_agent::{WorkerAgent, WorkerAgentConfig};
use crate::cluster::{ClusterServerConfig, LEADER_LEASE_TTL_SECS, LEASE_RETENTION, local_hostname};
use crate::engine::config::StorageConfig;
use crate::engine::feed_store::FeedStore;
use crate::engine::storage::ControlPlaneStore;
use crate::engine::storage::sql_store::{SqlStore, StorageBackendKind};
use crate::mcp::server::{McpBackend, McpServer, McpTransport};
use crate::profiles::SledProfileStore;
use crate::testcases::scheduler::TestScheduler;
use crate::testcases::store::SledTestCaseStore;
use crate::testcases::suite_runner::TestExecutionContext;
use actix_web::{
    App, HttpResponse, HttpServer, Responder, get, http::header, middleware::from_fn, web,
};
use anyhow::Result;
use chrono::Utc;
use rust_embed::Embed;
use serde::Serialize;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

#[derive(Serialize, Clone)]
pub struct SystemStatus {
    pub evento_core: String,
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

#[derive(Debug, Clone)]
pub struct LimitExceeded {
    pub reason: String,
    pub active_runs: usize,
    pub max_concurrent_runs: usize,
    pub active_vus: u32,
    pub max_active_vus: u32,
}

impl fmt::Display for LimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (runs: {}/{}, vus: {}/{})",
            self.reason,
            self.active_runs,
            self.max_concurrent_runs,
            self.active_vus,
            self.max_active_vus
        )
    }
}

pub struct RunLimiter {
    pub max_concurrent_runs: usize,
    pub max_active_vus: u32,
    pub active_runs: AtomicUsize,
    pub active_vus: AtomicU32,
    guard: Mutex<()>,
}

impl RunLimiter {
    #[must_use]
    pub fn new(max_concurrent_runs: usize, max_active_vus: u32) -> Self {
        Self {
            max_concurrent_runs,
            max_active_vus,
            active_runs: AtomicUsize::new(0),
            active_vus: AtomicU32::new(0),
            guard: Mutex::new(()),
        }
    }

    pub fn try_acquire(
        self: &Arc<Self>,
        requested_vus: u32,
    ) -> std::result::Result<RunPermit, LimitExceeded> {
        let _lock = self.guard.lock().unwrap_or_else(|e| e.into_inner());
        let cur_runs = self.active_runs.load(Ordering::SeqCst);
        let cur_vus = self.active_vus.load(Ordering::SeqCst);

        if cur_runs >= self.max_concurrent_runs {
            return Err(LimitExceeded {
                reason: "Maximum concurrent runs reached".to_string(),
                active_runs: cur_runs,
                max_concurrent_runs: self.max_concurrent_runs,
                active_vus: cur_vus,
                max_active_vus: self.max_active_vus,
            });
        }

        if cur_vus.saturating_add(requested_vus) > self.max_active_vus {
            return Err(LimitExceeded {
                reason: format!("Requested {} VUs exceeds available capacity", requested_vus),
                active_runs: cur_runs,
                max_concurrent_runs: self.max_concurrent_runs,
                active_vus: cur_vus,
                max_active_vus: self.max_active_vus,
            });
        }

        self.active_runs.fetch_add(1, Ordering::SeqCst);
        self.active_vus.fetch_add(requested_vus, Ordering::SeqCst);

        Ok(RunPermit {
            limiter: Arc::clone(self),
            vus: requested_vus,
        })
    }
}

pub struct RunPermit {
    limiter: Arc<RunLimiter>,
    vus: u32,
}

impl Drop for RunPermit {
    fn drop(&mut self) {
        self.limiter.active_runs.fetch_sub(1, Ordering::SeqCst);
        self.limiter
            .active_vus
            .fetch_sub(self.vus, Ordering::SeqCst);
    }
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
    let body = data.prometheus.render(&data.limiter);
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
    if tail == "api" || tail.starts_with("api/") || tail == ".gitkeep" {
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
    info!("Starting Evento Admin UI & API on http://{}:{}", host, port);

    let sql_store = Arc::new(SqlStore::connect(&config).await?);
    let feed_store = Arc::new(FeedStore::from_env(sql_store.data_dir())?);
    let profile_store = Arc::new(SledProfileStore::new(sql_store.clone())?);
    let testcase_store = Arc::new(SledTestCaseStore::new(sql_store.clone()));
    let limiter = Arc::new(RunLimiter::new(
        config.max_concurrent_runs,
        config.max_active_vus,
    ));
    let prometheus = Arc::new(PrometheusMetrics::new());
    if let Ok(initial_runs) = sql_store.list_runs() {
        prometheus.set_sled_runs_stored(initial_runs.len() as u64);
    }
    if let Ok(summary) = testcase_store.counts_summary() {
        prometheus.set_testcase_inventory(&summary);
    }

    let backend_kind = sql_store.backend_kind();
    let backend_label = backend_kind.as_str().to_string();
    info!(backend = %backend_label, manager_id = %cluster.manager_id, manager_only = cluster.manager_only, "Initialized unified SQL storage");

    let hostname = local_hostname();
    let http_addr = format!("http://{host}:{port}");
    let grpc_listener = tokio::net::TcpListener::bind((host.as_str(), cluster.grpc_port)).await?;
    let local_grpc_port = grpc_listener.local_addr()?.port();
    let grpc_addr = format!("http://{host}:{local_grpc_port}");
    let coordinator = ClusterCoordinator::new(
        sql_store.clone(),
        cluster.manager_id.clone(),
        hostname,
        http_addr,
        grpc_addr,
        cluster.manager_only,
    )
    .with_prometheus(Arc::clone(&prometheus));
    let now = Utc::now();
    if let Err(e) = coordinator.heartbeat_manager_once(0.0, 0.0, now).await {
        warn!(manager_id = %cluster.manager_id, "initial manager registration heartbeat failed: {e}");
    }
    let cluster_cancel = tokio_util::sync::CancellationToken::new();
    coordinator.spawn_background_tasks(None, cluster_cancel.clone());

    let grpc_service = ManagerGrpcService::new(
        sql_store.clone(),
        profile_store.clone(),
        coordinator.clone(),
        cluster.worker_token.clone(),
        Some(prometheus.clone()),
    )
    .with_feed_store(Arc::clone(&feed_store));
    let grpc_cancel = cluster_cancel.clone();
    tokio::spawn(async move {
        if let Err(e) = serve_manager_grpc(grpc_listener, grpc_service, grpc_cancel).await {
            error!("Cluster gRPC server exited with error: {e:#}");
        }
    });

    if !cluster.manager_only {
        let mut embedded_cfg = WorkerAgentConfig::remote_default(
            format!("http://127.0.0.1:{local_grpc_port}"),
            cluster.embedded_worker_max_vus,
        );
        embedded_cfg.worker_id = format!("{}-embedded", cluster.manager_id);
        embedded_cfg.kind = "embedded".to_string();
        embedded_cfg.worker_token = cluster.worker_token.clone();
        let embedded_cancel = cluster_cancel.clone();
        tokio::spawn(async move {
            let agent = WorkerAgent::new(embedded_cfg);
            if let Err(e) = agent.run(embedded_cancel).await {
                error!("Embedded worker agent exited with error: {e:#}");
            }
        });
    }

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
        evento_core: "Active".to_string(),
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
    });

    let scheduler_coord = coordinator.clone();
    let scheduler_manager_id = cluster.manager_id.clone();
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
            .run_loop_with_lease(
                scheduler_manager_id,
                Arc::clone(&scheduler_coord.is_scheduler_leader),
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

    // Spawn periodic retention sweeper when TTL or max_runs is enabled (leader-lease guarded)
    if config.retention_ttl.is_some() || config.retention_max_runs.is_some() {
        let ret_store = sql_store.clone();
        let ret_prom = prometheus.clone();
        let ret_manager_id = cluster.manager_id.clone();
        let ttl = config.retention_ttl;
        let max_runs = config.retention_max_runs;
        let sweep_interval = config.retention_sweep_interval.max(Duration::from_secs(1));
        let initial_delay = sweep_interval.min(Duration::from_secs(30));
        tokio::spawn(async move {
            tokio::time::sleep(initial_delay).await;
            let mut ticker = tokio::time::interval(sweep_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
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

    HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .wrap(from_fn(http_metrics_middleware))
            .wrap(from_fn(server_auth_middleware))
            .configure(configure_admin_routes)
    })
    .bind((host.as_str(), port))?
    .run()
    .await?;

    cluster_cancel.cancel();

    if let Err(e) = sql_store.flush() {
        warn!("Failed to flush SQL store on shutdown: {}", e);
    } else {
        info!("Flushed SQL store cleanly on shutdown");
    }

    Ok(())
}

/// Samples the current `evento` process CPU percentage and resident memory (RSS) in bytes.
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
