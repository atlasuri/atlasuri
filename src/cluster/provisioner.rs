use crate::cluster::autoscaler::{ScaleWebhookPayload, verify_hmac_sha256_signature};
use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tracing::{info, warn};

const MAX_SEEN_EVENTS: usize = 512;

/// Configuration for the standalone webhook-driven elastic worker provisioner.
#[derive(Clone)]
pub struct ProvisionerConfig {
    pub listen: String,
    pub manager_url: String,
    pub worker_max_vus: u32,
    pub min_workers: u32,
    pub max_workers: u32,
    pub webhook_secret: Option<String>,
    pub worker_token: Option<String>,
    pub pool: Option<String>,
    pub allow_active_eviction: bool,
}

impl std::fmt::Debug for ProvisionerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProvisionerConfig")
            .field("listen", &self.listen)
            .field("manager_url", &self.manager_url)
            .field("worker_max_vus", &self.worker_max_vus)
            .field("min_workers", &self.min_workers)
            .field("max_workers", &self.max_workers)
            .field(
                "webhook_secret",
                &self.webhook_secret.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "worker_token",
                &self.worker_token.as_ref().map(|_| "<redacted>"),
            )
            .field("pool", &self.pool)
            .field("allow_active_eviction", &self.allow_active_eviction)
            .finish()
    }
}

/// Container settings for [`PodmanContainerBackend`].
#[derive(Debug, Clone)]
pub struct PodmanBackendConfig {
    pub image: String,
    pub network: Option<String>,
    pub cpu_limit: Option<String>,
    pub memory_limit: Option<String>,
}

/// Abstraction over worker lifecycle execution (`local` subprocesses, `podman`, or test mocks).
#[async_trait]
pub trait ProvisionerBackend: Send + Sync {
    async fn spawn_worker(&self, worker_id: &str, cfg: &ProvisionerConfig) -> Result<()>;
    async fn stop_worker(&self, worker_id: &str) -> Result<()>;
}

/// Spawns and stops child `atlasuri worker` processes using the current binary.
pub struct LocalProcessBackend {
    binary_path: PathBuf,
    children: Arc<Mutex<HashMap<String, Child>>>,
}

impl LocalProcessBackend {
    pub fn from_current_exe() -> Result<Self> {
        let exe = std::env::current_exe().context("failed to locate current atlasuri binary")?;
        Ok(Self {
            binary_path: exe,
            children: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    #[must_use]
    pub fn with_binary(binary_path: PathBuf) -> Self {
        Self {
            binary_path,
            children: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl ProvisionerBackend for LocalProcessBackend {
    async fn spawn_worker(&self, worker_id: &str, cfg: &ProvisionerConfig) -> Result<()> {
        let mut cmd = Command::new(&self.binary_path);
        cmd.arg("worker")
            .arg("--manager")
            .arg(&cfg.manager_url)
            .arg("--max-vus")
            .arg(cfg.worker_max_vus.max(1).to_string())
            .arg("--worker-id")
            .arg(worker_id)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        if let Some(ref token) = cfg.worker_token {
            cmd.arg("--worker-token").arg(token);
        }
        if let Some(ref pool) = cfg.pool
            && !pool.trim().is_empty()
        {
            cmd.arg("--tags").arg(format!("pool={}", pool.trim()));
        }
        let child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn local worker '{worker_id}'"))?;
        self.children
            .lock()
            .await
            .insert(worker_id.to_string(), child);
        info!(worker_id, manager = %cfg.manager_url, "spawned local worker process");
        Ok(())
    }

    async fn stop_worker(&self, worker_id: &str) -> Result<()> {
        let child_opt = self.children.lock().await.remove(worker_id);
        let Some(mut child) = child_opt else {
            return Ok(());
        };
        #[cfg(unix)]
        if let Some(pid) = child.id() {
            let _ = Command::new("kill")
                .arg("-TERM")
                .arg(pid.to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
            let wait_res = tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await;
            if wait_res.is_ok() {
                info!(worker_id, "gracefully stopped local worker process");
                return Ok(());
            }
        }
        let _ = child.kill().await;
        let _ = child.wait().await;
        info!(worker_id, "terminated local worker process");
        Ok(())
    }
}

/// Spawns and stops `atlasuri worker` Podman containers with managed labels.
pub struct PodmanContainerBackend {
    podman: PodmanBackendConfig,
}

impl PodmanContainerBackend {
    #[must_use]
    pub fn new(podman: PodmanBackendConfig) -> Self {
        Self { podman }
    }
}

#[async_trait]
impl ProvisionerBackend for PodmanContainerBackend {
    async fn spawn_worker(&self, worker_id: &str, cfg: &ProvisionerConfig) -> Result<()> {
        let pool_label = cfg
            .pool
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("all");

        let mut cmd = Command::new("podman");
        cmd.arg("run")
            .arg("-d")
            .arg("--rm")
            .arg("--name")
            .arg(worker_id)
            .arg("--label")
            .arg("atlasuri.managed=true")
            .arg("--label")
            .arg(format!("atlasuri.pool={pool_label}"));
        if let Some(ref net) = self.podman.network
            && !net.trim().is_empty()
        {
            cmd.arg("--network").arg(net.trim());
        }
        if let Some(ref cpus) = self.podman.cpu_limit
            && !cpus.trim().is_empty()
        {
            cmd.arg("--cpus").arg(cpus.trim());
        }
        if let Some(ref mem) = self.podman.memory_limit
            && !mem.trim().is_empty()
        {
            cmd.arg("--memory").arg(mem.trim());
        }
        if let Some(ref token) = cfg.worker_token {
            cmd.arg("-e").arg(format!("ATLASURI_WORKER_TOKEN={token}"));
        }
        cmd.arg(&self.podman.image)
            .arg("worker")
            .arg("--manager")
            .arg(&cfg.manager_url)
            .arg("--max-vus")
            .arg(cfg.worker_max_vus.max(1).to_string())
            .arg("--worker-id")
            .arg(worker_id);
        if let Some(ref pool) = cfg.pool
            && !pool.trim().is_empty()
        {
            cmd.arg("--tags").arg(format!("pool={}", pool.trim()));
        }

        let out = cmd
            .output()
            .await
            .with_context(|| format!("failed to invoke podman for worker '{worker_id}'"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            bail!("podman run failed for '{worker_id}': {stderr}");
        }
        info!(worker_id, image = %self.podman.image, "spawned podman worker container");
        Ok(())
    }

    async fn stop_worker(&self, worker_id: &str) -> Result<()> {
        let out = Command::new("podman")
            .arg("stop")
            .arg("-t")
            .arg("15")
            .arg(worker_id)
            .output()
            .await
            .with_context(|| format!("failed to stop podman worker '{worker_id}'"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            warn!(worker_id, error = %stderr.trim(), "podman stop returned non-zero status");
        } else {
            info!(worker_id, "stopped podman worker container");
        }
        Ok(())
    }
}

struct ProvisionerState {
    seq: u64,
    managed_workers: Vec<String>,
    seen_event_ids: VecDeque<String>,
    seen_event_set: HashSet<String>,
    last_scale_at: Option<DateTime<Utc>>,
    last_desired_workers: u32,
    last_error: Option<String>,
}

/// Result of reconciling one scale webhook payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReconcileOutcome {
    pub duplicate: bool,
    pub clamped_desired: u32,
    pub previous_workers: usize,
    pub current_workers: usize,
    pub spawned: Vec<String>,
    pub stopped: Vec<String>,
}

/// Read-only status snapshot exposed on `GET /status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProvisionerStatus {
    pub min_workers: u32,
    pub max_workers: u32,
    pub worker_max_vus: u32,
    pub pool: Option<String>,
    pub allow_active_eviction: bool,
    pub managed_workers: Vec<String>,
    pub last_desired_workers: u32,
    pub last_scale_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

/// Serialized controller guarding worker spawn/stop invariants and event deduplication.
#[derive(Clone)]
pub struct ProvisionerController {
    pub config: ProvisionerConfig,
    backend: Arc<dyn ProvisionerBackend>,
    state: Arc<Mutex<ProvisionerState>>,
}

impl ProvisionerController {
    #[must_use]
    pub fn new(config: ProvisionerConfig, backend: Arc<dyn ProvisionerBackend>) -> Self {
        let min_w = config.min_workers;
        let max_w = config.max_workers.max(min_w);
        let mut normalized = config;
        normalized.max_workers = max_w;
        Self {
            config: normalized,
            backend,
            state: Arc::new(Mutex::new(ProvisionerState {
                seq: 0,
                managed_workers: Vec::new(),
                seen_event_ids: VecDeque::new(),
                seen_event_set: HashSet::new(),
                last_scale_at: None,
                last_desired_workers: min_w,
                last_error: None,
            })),
        }
    }

    /// Spawns `min_workers` up front before serving scale webhooks.
    pub async fn bootstrap_min_workers(&self) -> Result<Vec<String>> {
        let mut state = self.state.lock().await;
        let mut spawned = Vec::new();
        while state.managed_workers.len() < self.config.min_workers as usize {
            state.seq += 1;
            let id = format!("atlasuri-auto-worker-{}", state.seq);
            self.backend.spawn_worker(&id, &self.config).await?;
            state.managed_workers.push(id.clone());
            spawned.push(id);
        }
        if !spawned.is_empty() {
            state.last_scale_at = Some(Utc::now());
        }
        Ok(spawned)
    }

    /// Reconciles managed worker count against `payload.desired_workers` with idle-first scale-down.
    pub async fn reconcile(&self, payload: &ScaleWebhookPayload) -> Result<ReconcileOutcome> {
        let mut state = self.state.lock().await;
        let prev = state.managed_workers.len();
        let clamped = payload
            .desired_workers
            .clamp(self.config.min_workers, self.config.max_workers);

        if state.seen_event_set.contains(&payload.event_id) {
            return Ok(ReconcileOutcome {
                duplicate: true,
                clamped_desired: clamped,
                previous_workers: prev,
                current_workers: prev,
                spawned: Vec::new(),
                stopped: Vec::new(),
            });
        }
        if !payload.event_id.is_empty() {
            state.seen_event_ids.push_back(payload.event_id.clone());
            state.seen_event_set.insert(payload.event_id.clone());
            while state.seen_event_ids.len() > MAX_SEEN_EVENTS {
                if let Some(old) = state.seen_event_ids.pop_front() {
                    state.seen_event_set.remove(&old);
                }
            }
        }

        state.last_desired_workers = clamped;
        let target = clamped as usize;
        let mut spawned = Vec::new();
        let mut stopped = Vec::new();

        if target > state.managed_workers.len() {
            while state.managed_workers.len() < target {
                state.seq += 1;
                let id = format!("atlasuri-auto-worker-{}", state.seq);
                if let Err(e) = self.backend.spawn_worker(&id, &self.config).await {
                    state.last_error = Some(e.to_string());
                    return Err(e);
                }
                state.managed_workers.push(id.clone());
                spawned.push(id);
            }
        } else if target < state.managed_workers.len() {
            let idle_set: HashSet<&str> = payload
                .idle_worker_ids
                .iter()
                .map(String::as_str)
                .collect();
            // 1. Stop managed workers explicitly reported idle first (never touch unmanaged IDs).
            while state.managed_workers.len() > target {
                let Some(pos) = state
                    .managed_workers
                    .iter()
                    .rposition(|id| idle_set.contains(id.as_str()))
                else {
                    break;
                };
                let victim = state.managed_workers.remove(pos);
                if let Err(e) = self.backend.stop_worker(&victim).await {
                    state.last_error = Some(e.to_string());
                    warn!(worker_id = %victim, error = %e, "failed to stop idle worker");
                }
                stopped.push(victim);
            }
            // 2. Evict newest busy managed worker only when explicitly permitted.
            if self.config.allow_active_eviction {
                while state.managed_workers.len() > target {
                    let Some(victim) = state.managed_workers.pop() else {
                        break;
                    };
                    if let Err(e) = self.backend.stop_worker(&victim).await {
                        state.last_error = Some(e.to_string());
                        warn!(worker_id = %victim, error = %e, "failed to evict active worker");
                    }
                    stopped.push(victim);
                }
            }
        }

        if !spawned.is_empty() || !stopped.is_empty() {
            state.last_scale_at = Some(Utc::now());
            state.last_error = None;
        }

        Ok(ReconcileOutcome {
            duplicate: false,
            clamped_desired: clamped,
            previous_workers: prev,
            current_workers: state.managed_workers.len(),
            spawned,
            stopped,
        })
    }

    /// Returns a snapshot of current provisioner state.
    pub async fn status(&self) -> ProvisionerStatus {
        let state = self.state.lock().await;
        ProvisionerStatus {
            min_workers: self.config.min_workers,
            max_workers: self.config.max_workers,
            worker_max_vus: self.config.worker_max_vus,
            pool: self.config.pool.clone(),
            allow_active_eviction: self.config.allow_active_eviction,
            managed_workers: state.managed_workers.clone(),
            last_desired_workers: state.last_desired_workers,
            last_scale_at: state.last_scale_at,
            last_error: state.last_error.clone(),
        }
    }

    /// Stops and removes all workers spawned by this provisioner.
    pub async fn shutdown_all(&self) {
        let victims: Vec<String> = {
            let mut state = self.state.lock().await;
            std::mem::take(&mut state.managed_workers)
        };
        for id in victims.into_iter().rev() {
            if let Err(e) = self.backend.stop_worker(&id).await {
                warn!(worker_id = %id, error = %e, "failed to stop worker during provisioner shutdown");
            }
        }
    }
}

async fn handle_health() -> HttpResponse {
    HttpResponse::Ok().json(serde_json::json!({ "status": "ok" }))
}

async fn handle_status(controller: web::Data<ProvisionerController>) -> HttpResponse {
    HttpResponse::Ok().json(controller.status().await)
}

async fn handle_scale(
    req: HttpRequest,
    body: web::Bytes,
    controller: web::Data<ProvisionerController>,
) -> HttpResponse {
    if let Some(ref secret) = controller.config.webhook_secret {
        let sig_hdr = req
            .headers()
            .get("X-Atlasuri-Signature")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !verify_hmac_sha256_signature(secret.as_bytes(), &body, sig_hdr) {
            return HttpResponse::Unauthorized().json(serde_json::json!({
                "error": "invalid or missing X-Atlasuri-Signature"
            }));
        }
    }

    let payload: ScaleWebhookPayload = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(e) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "error": format!("invalid webhook payload: {e}")
            }));
        }
    };

    match controller.reconcile(&payload).await {
        Ok(outcome) => HttpResponse::Ok().json(outcome),
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": e.to_string()
        })),
    }
}

/// Builds the Actix `App` routes for the provisioner (reused in live HTTP tests).
pub fn configure_provisioner_app(cfg: &mut web::ServiceConfig, controller: ProvisionerController) {
    cfg.app_data(web::Data::new(controller))
        .route("/health", web::get().to(handle_health))
        .route("/status", web::get().to(handle_status))
        .route("/scale", web::post().to(handle_scale));
}

/// Runs the standalone provisioner HTTP server until `Ctrl-C` / `SIGTERM`, cleaning up all workers on exit.
pub async fn run_provisioner_server(
    config: ProvisionerConfig,
    backend: Arc<dyn ProvisionerBackend>,
) -> Result<()> {
    let listen = config.listen.clone();
    let controller = ProvisionerController::new(config, backend);
    controller
        .bootstrap_min_workers()
        .await
        .context("failed to bootstrap min_workers")?;

    let ctrl_for_srv = controller.clone();
    let server = HttpServer::new(move || {
        let c = ctrl_for_srv.clone();
        App::new().configure(move |cfg| configure_provisioner_app(cfg, c.clone()))
    })
    .bind(&listen)
    .with_context(|| format!("failed to bind provisioner listener on '{listen}'"))?
    .run();

    let handle = server.handle();
    let srv_task = tokio::spawn(server);
    info!(listen = %listen, "atlasuri provisioner listening for signed scale webhooks");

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

    info!("shutting down provisioner and stopping all managed workers");
    handle.stop(true).await;
    let _ = srv_task.await;
    controller.shutdown_all().await;
    Ok(())
}
