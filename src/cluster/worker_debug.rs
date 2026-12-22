use crate::admin::auth::ServerAuthConfig;
use crate::admin::metrics::escape_label_value;
use crate::admin::pprof::{
    CpuProfileQuery, HeapProfileQuery, capture_cpu_profile_response, capture_heap_profile_response,
};
use crate::cluster::proto::WorkerFeedMetricsDelta;
use actix_web::{App, HttpRequest, HttpResponse, HttpServer, Responder, get, http::header, web};
use anyhow::{Context, Result};
use std::fmt::Write as _;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use subtle::ConstantTimeEq as _;
use tokio_util::sync::CancellationToken;

/// Atomic per-worker runtime and resource metrics exposed via `atlasuri worker --debug-port`.
///
/// Labels are bounded to worker-level attributes (`worker_id`, `status`, `result`) and never
/// include high-cardinality `run_id` labels.
#[derive(Debug)]
pub struct WorkerMetricsState {
    worker_id: String,
    max_vus: AtomicU32,
    active_vus: AtomicU32,
    active_shards: AtomicU32,
    cpu_pct_bits: AtomicU64,
    mem_used_bytes: AtomicU64,
    mem_total_bytes: AtomicU64,
    steps_passed_total: AtomicU64,
    steps_failed_total: AtomicU64,
    shards_completed_total: AtomicU64,
    shards_failed_total: AtomicU64,
    feed_cache_hit_shared: AtomicU64,
    feed_cache_hit_local: AtomicU64,
    feed_cache_miss: AtomicU64,
    feed_stream_rx_bytes: AtomicU64,
}

impl WorkerMetricsState {
    /// Creates a new per-worker metrics state.
    #[must_use]
    pub fn new(worker_id: impl Into<String>, max_vus: u32) -> Self {
        Self {
            worker_id: worker_id.into(),
            max_vus: AtomicU32::new(max_vus),
            active_vus: AtomicU32::new(0),
            active_shards: AtomicU32::new(0),
            cpu_pct_bits: AtomicU64::new(0.0f64.to_bits()),
            mem_used_bytes: AtomicU64::new(0),
            mem_total_bytes: AtomicU64::new(0),
            steps_passed_total: AtomicU64::new(0),
            steps_failed_total: AtomicU64::new(0),
            shards_completed_total: AtomicU64::new(0),
            shards_failed_total: AtomicU64::new(0),
            feed_cache_hit_shared: AtomicU64::new(0),
            feed_cache_hit_local: AtomicU64::new(0),
            feed_cache_miss: AtomicU64::new(0),
            feed_stream_rx_bytes: AtomicU64::new(0),
        }
    }

    /// Updates live worker capacity and resource gauges from the heartbeat loop.
    pub fn update_heartbeat(
        &self,
        active_vus: u32,
        active_shards: u32,
        cpu_pct: f64,
        mem_used_mb: f64,
        mem_total_mb: f64,
    ) {
        self.active_vus.store(active_vus, Ordering::Relaxed);
        self.active_shards.store(active_shards, Ordering::Relaxed);
        let clean_cpu = if cpu_pct.is_finite() && cpu_pct >= 0.0 {
            cpu_pct
        } else {
            0.0
        };
        self.cpu_pct_bits
            .store(clean_cpu.to_bits(), Ordering::Relaxed);
        let used_bytes = if mem_used_mb.is_finite() && mem_used_mb >= 0.0 {
            (mem_used_mb * 1024.0 * 1024.0) as u64
        } else {
            0
        };
        let total_bytes = if mem_total_mb.is_finite() && mem_total_mb >= 0.0 {
            (mem_total_mb * 1024.0 * 1024.0) as u64
        } else {
            0
        };
        self.mem_used_bytes.store(used_bytes, Ordering::Relaxed);
        self.mem_total_bytes.store(total_bytes, Ordering::Relaxed);
    }

    /// Records completed/failed shard and step counters.
    pub fn record_shard_finished(&self, failed: bool, steps_passed: u64, steps_failed: u64) {
        if failed {
            self.shards_failed_total.fetch_add(1, Ordering::Relaxed);
        } else {
            self.shards_completed_total.fetch_add(1, Ordering::Relaxed);
        }
        if steps_passed > 0 {
            self.steps_passed_total
                .fetch_add(steps_passed, Ordering::Relaxed);
        }
        if steps_failed > 0 {
            self.steps_failed_total
                .fetch_add(steps_failed, Ordering::Relaxed);
        }
    }

    /// Accumulates worker feed cache and stream byte deltas.
    pub fn add_feed_metrics(&self, delta: &WorkerFeedMetricsDelta) {
        if delta.cache_hit_shared > 0 {
            self.feed_cache_hit_shared
                .fetch_add(delta.cache_hit_shared, Ordering::Relaxed);
        }
        if delta.cache_hit_local > 0 {
            self.feed_cache_hit_local
                .fetch_add(delta.cache_hit_local, Ordering::Relaxed);
        }
        if delta.cache_miss > 0 {
            self.feed_cache_miss
                .fetch_add(delta.cache_miss, Ordering::Relaxed);
        }
        if delta.stream_rx_bytes > 0 {
            self.feed_stream_rx_bytes
                .fetch_add(delta.stream_rx_bytes, Ordering::Relaxed);
        }
    }

    /// Renders per-worker metrics in Prometheus `0.0.4` text exposition format.
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let wid = escape_label_value(&self.worker_id);

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_max_vus Configured maximum Virtual Users on this worker"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_max_vus gauge");
        let _ = writeln!(
            out,
            "atlasuri_worker_max_vus{{worker_id=\"{wid}\"}} {}",
            self.max_vus.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_active_vus Currently running Virtual Users on this worker"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_active_vus gauge");
        let _ = writeln!(
            out,
            "atlasuri_worker_active_vus{{worker_id=\"{wid}\"}} {}",
            self.active_vus.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_active_shards Currently executing shards on this worker"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_active_shards gauge");
        let _ = writeln!(
            out,
            "atlasuri_worker_active_shards{{worker_id=\"{wid}\"}} {}",
            self.active_shards.load(Ordering::Relaxed)
        );

        let cpu_pct = f64::from_bits(self.cpu_pct_bits.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_cpu_percent Latest sampled worker CPU percentage"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_cpu_percent gauge");
        let _ = writeln!(
            out,
            "atlasuri_worker_cpu_percent{{worker_id=\"{wid}\"}} {:.4}",
            cpu_pct
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_memory_used_bytes Latest sampled worker memory used in bytes"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_memory_used_bytes gauge");
        let _ = writeln!(
            out,
            "atlasuri_worker_memory_used_bytes{{worker_id=\"{wid}\"}} {}",
            self.mem_used_bytes.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_memory_total_bytes Latest sampled worker memory limit/total in bytes"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_memory_total_bytes gauge");
        let _ = writeln!(
            out,
            "atlasuri_worker_memory_total_bytes{{worker_id=\"{wid}\"}} {}",
            self.mem_total_bytes.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_steps_total Total executed steps on this worker by status"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_steps_total counter");
        let _ = writeln!(
            out,
            "atlasuri_worker_steps_total{{worker_id=\"{wid}\",status=\"passed\"}} {}",
            self.steps_passed_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "atlasuri_worker_steps_total{{worker_id=\"{wid}\",status=\"failed\"}} {}",
            self.steps_failed_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_shards_total Total finished shards on this worker by status"
        );
        let _ = writeln!(out, "# TYPE atlasuri_worker_shards_total counter");
        let _ = writeln!(
            out,
            "atlasuri_worker_shards_total{{worker_id=\"{wid}\",status=\"completed\"}} {}",
            self.shards_completed_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "atlasuri_worker_shards_total{{worker_id=\"{wid}\",status=\"failed\"}} {}",
            self.shards_failed_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_data_feed_cache_requests_total Worker data feed cache lookups by result"
        );
        let _ = writeln!(
            out,
            "# TYPE atlasuri_worker_data_feed_cache_requests_total counter"
        );
        let _ = writeln!(
            out,
            "atlasuri_worker_data_feed_cache_requests_total{{worker_id=\"{wid}\",result=\"hit_shared\"}} {}",
            self.feed_cache_hit_shared.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "atlasuri_worker_data_feed_cache_requests_total{{worker_id=\"{wid}\",result=\"hit_local\"}} {}",
            self.feed_cache_hit_local.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "atlasuri_worker_data_feed_cache_requests_total{{worker_id=\"{wid}\",result=\"miss\"}} {}",
            self.feed_cache_miss.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP atlasuri_worker_data_feed_stream_rx_bytes_total Total data feed bytes streamed to this worker"
        );
        let _ = writeln!(
            out,
            "# TYPE atlasuri_worker_data_feed_stream_rx_bytes_total counter"
        );
        let _ = writeln!(
            out,
            "atlasuri_worker_data_feed_stream_rx_bytes_total{{worker_id=\"{wid}\"}} {}",
            self.feed_stream_rx_bytes.load(Ordering::Relaxed)
        );

        out
    }
}

#[derive(Clone)]
struct WorkerDebugState {
    worker_id: String,
    worker_token: Option<String>,
    metrics: Arc<WorkerMetricsState>,
}

fn check_worker_debug_auth(
    req: &HttpRequest,
    expected_token: Option<&str>,
) -> Option<HttpResponse> {
    let expected = expected_token.map(str::trim).filter(|s| !s.is_empty())?;
    let auth_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let Some(candidate) = ServerAuthConfig::extract_bearer_token(auth_header) else {
        return Some(
            HttpResponse::Unauthorized()
                .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
                .json(serde_json::json!({
                    "error": "missing or malformed Authorization: Bearer <token> header",
                    "code": "unauthorized"
                })),
        );
    };
    let cand_bytes = candidate.as_bytes();
    let exp_bytes = expected.as_bytes();
    let valid = cand_bytes.len() == exp_bytes.len() && bool::from(cand_bytes.ct_eq(exp_bytes));
    if !valid {
        return Some(
            HttpResponse::Unauthorized()
                .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
                .json(serde_json::json!({
                    "error": "invalid bearer token",
                    "code": "unauthorized"
                })),
        );
    }
    None
}

#[get("/health")]
async fn worker_health(data: web::Data<WorkerDebugState>) -> impl Responder {
    HttpResponse::Ok().json(serde_json::json!({
        "status": "ok",
        "role": "worker",
        "worker_id": data.worker_id,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

#[get("/metrics")]
async fn worker_metrics(data: web::Data<WorkerDebugState>) -> impl Responder {
    let body = data.metrics.render_prometheus();
    HttpResponse::Ok()
        .content_type("text/plain; version=0.0.4; charset=utf-8")
        .body(body)
}

#[get("/debug/pprof/profile")]
async fn worker_cpu_profile(
    req: HttpRequest,
    data: web::Data<WorkerDebugState>,
    query: web::Query<CpuProfileQuery>,
) -> impl Responder {
    if let Some(resp) = check_worker_debug_auth(&req, data.worker_token.as_deref()) {
        return resp;
    }
    let q = query.into_inner();
    capture_cpu_profile_response(q.seconds, q.frequency, q.format.as_deref()).await
}

#[get("/debug/pprof/heap")]
async fn worker_heap_profile(
    req: HttpRequest,
    data: web::Data<WorkerDebugState>,
    query: web::Query<HeapProfileQuery>,
) -> impl Responder {
    if let Some(resp) = check_worker_debug_auth(&req, data.worker_token.as_deref()) {
        return resp;
    }
    let q = query.into_inner();
    capture_heap_profile_response(q.format.as_deref()).await
}

/// Handle controlling a running Worker debug/metrics HTTP listener.
pub struct WorkerDebugServerHandle {
    local_addr: SocketAddr,
    stop_handle: actix_web::dev::ServerHandle,
    join_handle: tokio::task::JoinHandle<()>,
}

impl WorkerDebugServerHandle {
    /// Returns the bound local socket address.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Gracefully stops the debug HTTP server.
    pub async fn stop(self) {
        self.stop_handle.stop(true).await;
        let _ = self.join_handle.await;
    }
}

/// Starts the opt-in Worker HTTP debug/metrics server (`/health`, `/metrics`, `/debug/pprof/*`).
///
/// Never reads or requires `DATABASE_URL` or `ATLASURI_MASTER_KEY`.
pub fn start_worker_debug_server(
    host: &str,
    port: u16,
    worker_id: String,
    worker_token: Option<String>,
    metrics: Arc<WorkerMetricsState>,
    cancel: CancellationToken,
) -> Result<WorkerDebugServerHandle> {
    let listener = TcpListener::bind((host, port))
        .with_context(|| format!("failed to bind worker debug listener on {host}:{port}"))?;
    let local_addr = listener.local_addr()?;

    let state = web::Data::new(WorkerDebugState {
        worker_id,
        worker_token: worker_token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty()),
        metrics,
    });

    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .service(worker_health)
            .service(worker_metrics)
            .service(worker_cpu_profile)
            .service(worker_heap_profile)
    })
    .workers(1)
    .listen(listener)?
    .run();

    let stop_handle = server.handle();
    let cancel_handle = stop_handle.clone();
    tokio::spawn(async move {
        cancel.cancelled().await;
        cancel_handle.stop(true).await;
    });

    let join_handle = tokio::spawn(async move {
        if let Err(e) = server.await {
            tracing::error!(error = %e, "worker debug HTTP server exited with error");
        }
    });

    Ok(WorkerDebugServerHandle {
        local_addr,
        stop_handle,
        join_handle,
    })
}
