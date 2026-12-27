use crate::cluster::manager_grpc::RunScopedBundle;
use crate::cluster::proto::{
    ClaimShardRequest, ClusterServiceClient, CompleteShardRequest, DataChunk,
    DataSourceStreamRequest, DeregisterWorkerRequest, HeartbeatAndReportRequest,
    LeaseDataBatchRequest, MetricBucketProto, RegisterWorkerRequest, ShardLiveStateProto,
    StepTraceProto, WorkerFeedMetricsDelta,
};
use crate::cluster::{HEARTBEAT_INTERVAL_SECS, WORKER_OVERLOAD_THRESHOLD_PCT, local_hostname};
use crate::engine::data_source::{
    DataFeedLeaseClient, DistributedFeedSpec, LeasedSpanBatch, OnExhausted,
};
use crate::engine::elias_fano::SidecarOutcomeCounters;
use crate::engine::feed_store::validate_sha256;
use crate::engine::manager::{ShardExecutionSpec, execute_shard_stateless};
use crate::engine::mapped_data_source::{CsvColumnMapping, CsvParseOptions, RowSpan};
use crate::engine::state::{ExecutionPlan, StepResult, StepStatus};
use crate::engine::worker::{BoundedTraceBuffer, DEFAULT_WORKER_TRACE_BUFFER_BYTES};
use crate::metrics::StepTelemetryCollector;
use crate::profiles::{FileProfileLoader, ProfileRegistry};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use chrono::Utc;
use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::AsyncWriteExt as _;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Optional hook supplying `(cpu_pct, mem_used_mb, mem_total_mb)` for deterministic resource tests.
pub type ResourceSampleHook = Arc<dyn Fn() -> (f64, f64, f64) + Send + Sync>;

/// Configuration for [`WorkerAgent`] connecting to a `Manager` over gRPC.
#[derive(Clone)]
pub struct WorkerAgentConfig {
    pub worker_id: String,
    pub manager_url: String,
    pub kind: String,
    pub max_vus: u32,
    pub worker_token: Option<String>,
    pub heartbeat_interval: Duration,
    pub poll_interval: Duration,
    pub dead_man_timeout: Duration,
    pub trace_buffer_max_bytes: usize,
    pub resource_override: Option<ResourceSampleHook>,
    pub debug_port: Option<u16>,
    pub debug_host: String,
    pub tags: HashMap<String, String>,
}

impl std::fmt::Debug for WorkerAgentConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerAgentConfig")
            .field("worker_id", &self.worker_id)
            .field("manager_url", &self.manager_url)
            .field("kind", &self.kind)
            .field("max_vus", &self.max_vus)
            .field(
                "worker_token",
                &self.worker_token.as_ref().map(|_| "<redacted>"),
            )
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("poll_interval", &self.poll_interval)
            .field("dead_man_timeout", &self.dead_man_timeout)
            .field("trace_buffer_max_bytes", &self.trace_buffer_max_bytes)
            .field("resource_override", &self.resource_override.is_some())
            .field("debug_port", &self.debug_port)
            .field("debug_host", &self.debug_host)
            .field("tags", &self.tags)
            .finish()
    }
}

impl WorkerAgentConfig {
    #[must_use]
    pub fn remote_default(manager_url: String, max_vus: u32) -> Self {
        let raw = Uuid::new_v4().simple().to_string();
        Self {
            worker_id: format!("{}-worker-{}", local_hostname(), &raw[..8]),
            manager_url,
            kind: "remote".to_string(),
            max_vus: max_vus.max(1),
            worker_token: None,
            heartbeat_interval: Duration::from_secs(HEARTBEAT_INTERVAL_SECS),
            poll_interval: Duration::from_millis(250),
            dead_man_timeout: Duration::from_secs(30),
            trace_buffer_max_bytes: DEFAULT_WORKER_TRACE_BUFFER_BYTES,
            resource_override: None,
            debug_port: None,
            debug_host: "127.0.0.1".to_string(),
            tags: HashMap::new(),
        }
    }
}

struct ActiveShardEntry {
    run_id: String,
    shard_id: String,
    collector: Arc<StepTelemetryCollector>,
    trace_sink: Arc<BoundedTraceBuffer>,
    cancel_token: CancellationToken,
    graceful_stop: CancellationToken,
    target_vu_tx: Option<tokio::sync::watch::Sender<usize>>,
    active_vu_counter: Arc<std::sync::atomic::AtomicUsize>,
    is_adaptive: bool,
    adaptive_eval_interval_ms: Option<u64>,
    last_bucket_drain_at: Arc<Mutex<Instant>>,
    shard_epoch: u32,
    drain_timeout_ms: u64,
    live_handle_slot: Arc<Mutex<Option<Arc<crate::metrics::LiveShardHandle>>>>,
}

fn effective_heartbeat_interval(base: Duration, min_adaptive_eval_ms: Option<u64>) -> Duration {
    if let Some(eval_ms) = min_adaptive_eval_ms
        && eval_ms <= 5_000
    {
        let sub = Duration::from_millis(eval_ms / 2).max(Duration::from_secs(1));
        base.min(sub)
    } else {
        base
    }
}

fn take_bucket_duration_ms(slot: &Arc<Mutex<Instant>>) -> u64 {
    let now = Instant::now();
    let prev = {
        let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
        let old = *guard;
        *guard = now;
        old
    };
    u64::try_from(now.saturating_duration_since(prev).as_millis().max(1)).unwrap_or(u64::MAX)
}

/// Failover-capable gRPC client cycling across configured Manager endpoints on transport errors.
#[derive(Clone, Debug)]
pub struct FailoverClusterClient {
    urls: Vec<String>,
    worker_token: Option<String>,
    active_idx: Arc<std::sync::atomic::AtomicUsize>,
    clients: Arc<tokio::sync::RwLock<HashMap<String, ClusterServiceClient>>>,
}

impl FailoverClusterClient {
    #[must_use]
    pub fn new(raw_manager_urls: &str, worker_token: Option<String>) -> Self {
        let urls: Vec<String> = raw_manager_urls
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        Self {
            urls,
            worker_token,
            active_idx: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            clients: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        }
    }

    async fn client_for(&self, url: &str) -> Result<ClusterServiceClient> {
        if let Some(c) = self.clients.read().await.get(url).cloned() {
            return Ok(c);
        }
        let endpoint = tonic::transport::Endpoint::from_shared(url.to_string())
            .with_context(|| format!("invalid manager URL '{}'", url))?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(15))
            .tcp_keepalive(Some(Duration::from_secs(5)))
            .http2_keep_alive_interval(Duration::from_secs(5))
            .keep_alive_timeout(Duration::from_secs(3))
            .keep_alive_while_idle(true);
        let channel = endpoint.connect().await?;
        let client =
            ClusterServiceClient::new(channel).with_worker_token(self.worker_token.clone());
        let mut guard = self.clients.write().await;
        let entry = guard
            .entry(url.to_string())
            .or_insert_with(|| client.clone());
        Ok(entry.clone())
    }

    async fn invalidate_client(&self, url: &str) {
        self.clients.write().await.remove(url);
    }

    /// Streams a content-addressed data feed (`.data` or `.ef.v1` sidecar) from an available Manager.
    pub async fn stream_data_source(&self, sha256: &str) -> Result<tonic::Streaming<DataChunk>> {
        self.stream_data_source_kind(sha256, false).await
    }

    /// Best-effort streams a content-addressed Elias-Fano sidecar index (`.ef.v1`) from an available Manager.
    pub async fn stream_data_source_sidecar(
        &self,
        sha256: &str,
    ) -> Result<tonic::Streaming<DataChunk>> {
        self.stream_data_source_kind(sha256, true).await
    }

    /// Sends `DeregisterWorker` across configured Manager URLs with a bounded per-attempt timeout.
    pub async fn deregister_worker(
        &self,
        worker_id: &str,
        draining: bool,
        draining_shard_ids: Vec<String>,
    ) -> Result<()> {
        if self.urls.is_empty() {
            bail!("no manager URLs configured");
        }
        let start = self.active_idx.load(Ordering::Relaxed) % self.urls.len();
        let mut last_err: Option<anyhow::Error> = None;

        for offset in 0..self.urls.len() {
            let idx = (start + offset) % self.urls.len();
            let url = &self.urls[idx];
            let client =
                match tokio::time::timeout(Duration::from_secs(2), self.client_for(url)).await {
                    Ok(Ok(c)) => c,
                    Ok(Err(e)) => {
                        last_err = Some(e);
                        continue;
                    }
                    Err(_) => {
                        last_err = Some(anyhow!("connect timeout to manager '{url}'"));
                        continue;
                    }
                };
            let res = tokio::time::timeout(
                Duration::from_secs(2),
                client.deregister_worker(DeregisterWorkerRequest {
                    worker_id: worker_id.to_string(),
                    draining,
                    draining_shard_ids: draining_shard_ids.clone(),
                }),
            )
            .await;
            match res {
                Ok(Ok(_)) => {
                    self.active_idx.store(idx, Ordering::Relaxed);
                    return Ok(());
                }
                Ok(Err(status)) => {
                    self.invalidate_client(url).await;
                    last_err = Some(anyhow!("DeregisterWorker on '{url}' failed: {status}"));
                }
                Err(_) => {
                    self.invalidate_client(url).await;
                    last_err = Some(anyhow!("DeregisterWorker on '{url}' timed out"));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("DeregisterWorker failed across all managers")))
    }

    async fn stream_data_source_kind(
        &self,
        sha256: &str,
        sidecar: bool,
    ) -> Result<tonic::Streaming<DataChunk>> {
        if self.urls.is_empty() {
            bail!("no manager URLs configured");
        }
        let start = self.active_idx.load(Ordering::Relaxed) % self.urls.len();
        let mut last_err: Option<anyhow::Error> = None;

        for offset in 0..self.urls.len() {
            let idx = (start + offset) % self.urls.len();
            let url = &self.urls[idx];
            let client = match self.client_for(url).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            match client
                .stream_data_source(DataSourceStreamRequest {
                    sha256: sha256.to_string(),
                    offset_bytes: 0,
                    sidecar,
                })
                .await
            {
                Ok(resp) => {
                    self.active_idx.store(idx, Ordering::Relaxed);
                    return Ok(resp.into_inner());
                }
                Err(status) => {
                    let retryable = matches!(
                        status.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Unknown
                            | tonic::Code::Aborted
                    );
                    self.invalidate_client(url).await;
                    last_err = Some(anyhow!(
                        "StreamDataSource from '{}' failed: {}",
                        url,
                        status
                    ));
                    if !retryable {
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("StreamDataSource failed across all managers")))
    }
}

#[async_trait]
impl DataFeedLeaseClient for FailoverClusterClient {
    async fn lease_batch(
        &self,
        run_id: &str,
        source_name: &str,
        batch_size: u64,
    ) -> Result<LeasedSpanBatch> {
        if self.urls.is_empty() {
            bail!("no manager URLs configured");
        }
        let start = self.active_idx.load(Ordering::Relaxed) % self.urls.len();
        let mut last_err: Option<anyhow::Error> = None;

        for offset in 0..self.urls.len() {
            let idx = (start + offset) % self.urls.len();
            let url = &self.urls[idx];
            let client = match self.client_for(url).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            match client
                .lease_data_batch(LeaseDataBatchRequest {
                    run_id: run_id.to_string(),
                    source_name: source_name.to_string(),
                    batch_size,
                })
                .await
            {
                Ok(resp) => {
                    self.active_idx.store(idx, Ordering::Relaxed);
                    let inner = resp.into_inner();
                    let spans = inner
                        .spans
                        .into_iter()
                        .map(|s| RowSpan {
                            start: s.start_byte,
                            len: s.byte_len,
                        })
                        .collect();
                    return Ok(LeasedSpanBatch {
                        spans,
                        exhausted: inner.exhausted,
                        remaining: inner.remaining,
                    });
                }
                Err(status) => {
                    let retryable = matches!(
                        status.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Unknown
                            | tonic::Code::Aborted
                    );
                    self.invalidate_client(url).await;
                    last_err = Some(anyhow!("LeaseDataBatch from '{}' failed: {}", url, status));
                    if !retryable {
                        break;
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| anyhow!("LeaseDataBatch failed across all managers")))
    }
}

/// Worker-side shared/local content-addressed feed cache with refcounted cleanup and metric deltas.
#[derive(Debug)]
pub struct WorkerFeedCache {
    shared_dir: Option<PathBuf>,
    local_dir: PathBuf,
    active_refs: Mutex<HashMap<String, usize>>,
    cache_hit_shared: AtomicU64,
    cache_hit_local: AtomicU64,
    cache_miss: AtomicU64,
    stream_rx_bytes: AtomicU64,
    sidecar_counters: Arc<SidecarOutcomeCounters>,
}

impl WorkerFeedCache {
    #[must_use]
    pub fn from_env(worker_id: &str) -> Self {
        let shared_dir = std::env::var("ATLASURI_SHARED_FEEDS_DIR")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let local_dir = std::env::var("ATLASURI_WORKER_FEEDS_DIR")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                let sanitized: String = worker_id
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect();
                std::env::temp_dir().join("atlasuri-feeds").join(sanitized)
            });
        Self::new(shared_dir, local_dir)
    }

    #[must_use]
    pub fn new(shared_dir: Option<PathBuf>, local_dir: PathBuf) -> Self {
        Self {
            shared_dir,
            local_dir,
            active_refs: Mutex::new(HashMap::new()),
            cache_hit_shared: AtomicU64::new(0),
            cache_hit_local: AtomicU64::new(0),
            cache_miss: AtomicU64::new(0),
            stream_rx_bytes: AtomicU64::new(0),
            sidecar_counters: Arc::new(SidecarOutcomeCounters::default()),
        }
    }

    fn acquire_ref(&self, sha256: &str) {
        let mut guard = self.active_refs.lock().unwrap_or_else(|e| e.into_inner());
        *guard.entry(sha256.to_string()).or_insert(0) += 1;
    }

    /// Ensures `sha256` is readable on local/shared disk, streaming from Manager on miss.
    /// Returns `(local_path, is_local_owned)`.
    pub async fn ensure_feed(
        &self,
        sha256: &str,
        client: &FailoverClusterClient,
    ) -> Result<(PathBuf, bool)> {
        validate_sha256(sha256)?;

        if let Some(shared) = &self.shared_dir {
            let shared_path = shared.join(format!("{sha256}.data"));
            if let Ok(meta) = tokio::fs::metadata(&shared_path).await
                && meta.len() > 0
            {
                self.cache_hit_shared.fetch_add(1, Ordering::Relaxed);
                return Ok((shared_path, false));
            }
        }

        let local_path = self.local_dir.join(format!("{sha256}.data"));
        if let Ok(meta) = tokio::fs::metadata(&local_path).await
            && meta.len() > 0
        {
            self.cache_hit_local.fetch_add(1, Ordering::Relaxed);
            self.ensure_local_sidecar_best_effort(sha256, client).await;
            self.acquire_ref(sha256);
            return Ok((local_path, true));
        }

        self.cache_miss.fetch_add(1, Ordering::Relaxed);
        tokio::fs::create_dir_all(&self.local_dir).await?;
        let tmp_path = self.local_dir.join(format!(".tmp-{}", Uuid::new_v4()));
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        let mut hasher = Sha256::new();

        let mut stream = match client.stream_data_source(sha256).await {
            Ok(s) => s,
            Err(e) => {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(e);
            }
        };

        while let Some(chunk_res) = stream.message().await.transpose() {
            let chunk = match chunk_res {
                Ok(c) => c,
                Err(e) => {
                    drop(file);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return Err(anyhow!("StreamDataSource chunk error: {e}"));
                }
            };
            self.stream_rx_bytes.fetch_add(
                u64::try_from(chunk.data.len()).unwrap_or(0),
                Ordering::Relaxed,
            );
            hasher.update(&chunk.data);
            if let Err(e) = file.write_all(&chunk.data).await {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(e.into());
            }
        }

        if let Err(e) = file.flush().await.and(file.sync_all().await) {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(e.into());
        }
        drop(file);

        let actual_sha = hex::encode(hasher.finalize());
        if actual_sha != sha256 {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            bail!(
                "Streamed feed checksum mismatch: expected {}, got {}",
                sha256,
                actual_sha
            );
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            if let Ok(meta) = tokio::fs::metadata(&tmp_path).await {
                let mut perms = meta.permissions();
                perms.set_mode(0o444);
                let _ = tokio::fs::set_permissions(&tmp_path, perms).await;
            }
        }

        if let Err(e) = tokio::fs::rename(&tmp_path, &local_path).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(e.into());
        }

        self.ensure_local_sidecar_best_effort(sha256, client).await;
        self.acquire_ref(sha256);
        Ok((local_path, true))
    }

    async fn ensure_local_sidecar_best_effort(&self, sha256: &str, client: &FailoverClusterClient) {
        let sc_path = self.local_dir.join(format!("{sha256}.ef.v1"));
        if let Ok(meta) = tokio::fs::metadata(&sc_path).await
            && meta.len() > 0
        {
            return;
        }
        let Ok(mut stream) = client.stream_data_source_sidecar(sha256).await else {
            return;
        };
        let _ = tokio::fs::create_dir_all(&self.local_dir).await;
        let tmp_sc = self.local_dir.join(format!(".tmp-ef-{}", Uuid::new_v4()));
        let Ok(mut sc_file) = tokio::fs::File::create(&tmp_sc).await else {
            return;
        };
        let mut ok = true;
        let mut written = 0u64;
        while let Some(chunk_res) = stream.message().await.transpose() {
            let Ok(chunk) = chunk_res else {
                ok = false;
                break;
            };
            written = written.saturating_add(u64::try_from(chunk.data.len()).unwrap_or(0));
            if sc_file.write_all(&chunk.data).await.is_err() {
                ok = false;
                break;
            }
        }
        if !ok || written == 0 || sc_file.flush().await.and(sc_file.sync_all().await).is_err() {
            drop(sc_file);
            let _ = tokio::fs::remove_file(&tmp_sc).await;
            return;
        }
        drop(sc_file);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            if let Ok(meta) = tokio::fs::metadata(&tmp_sc).await {
                let mut perms = meta.permissions();
                perms.set_mode(0o444);
                let _ = tokio::fs::set_permissions(&tmp_sc, perms).await;
            }
        }
        if tokio::fs::rename(&tmp_sc, &sc_path).await.is_err() {
            let _ = tokio::fs::remove_file(&tmp_sc).await;
        }
    }

    /// Releases active shard references and removes unreferenced local cache files.
    pub async fn release_local_feeds(&self, local_shas: &[String]) {
        let mut to_remove = Vec::new();
        {
            let mut guard = self.active_refs.lock().unwrap_or_else(|e| e.into_inner());
            for sha in local_shas {
                if let Some(cnt) = guard.get_mut(sha) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        guard.remove(sha);
                        to_remove.push(sha.clone());
                    }
                }
            }
        }
        for sha in to_remove {
            let path = self.local_dir.join(format!("{sha}.data"));
            let _ = tokio::fs::remove_file(&path).await;
            let sc_path = self.local_dir.join(format!("{sha}.ef.v1"));
            let _ = tokio::fs::remove_file(&sc_path).await;
        }
    }

    /// Drains accumulated cache, sidecar, and RX byte metric deltas for gRPC reporting.
    #[must_use]
    pub fn drain_metrics_delta(&self) -> Option<WorkerFeedMetricsDelta> {
        let hit_shared = self.cache_hit_shared.swap(0, Ordering::Relaxed);
        let hit_local = self.cache_hit_local.swap(0, Ordering::Relaxed);
        let miss = self.cache_miss.swap(0, Ordering::Relaxed);
        let rx = self.stream_rx_bytes.swap(0, Ordering::Relaxed);
        let (sc_hit, sc_miss, sc_corrupt, sc_ver) = self.sidecar_counters.drain();
        if hit_shared == 0
            && hit_local == 0
            && miss == 0
            && rx == 0
            && sc_hit == 0
            && sc_miss == 0
            && sc_corrupt == 0
            && sc_ver == 0
        {
            None
        } else {
            Some(WorkerFeedMetricsDelta {
                cache_hit_shared: hit_shared,
                cache_hit_local: hit_local,
                cache_miss: miss,
                stream_rx_bytes: rx,
                sidecar_hit: sc_hit,
                sidecar_miss: sc_miss,
                sidecar_corrupt: sc_corrupt,
                sidecar_version_mismatch: sc_ver,
            })
        }
    }
}

/// Stateless remote or embedded VU worker agent driven purely by Manager gRPC RPCs.
pub struct WorkerAgent {
    config: WorkerAgentConfig,
}

impl WorkerAgent {
    #[must_use]
    pub fn new(config: WorkerAgentConfig) -> Self {
        Self { config }
    }

    fn sample_resources(&self, sys: &mut sysinfo::System) -> (f64, f64, f64, f64) {
        if let Some(hook) = &self.config.resource_override {
            let (cpu, mem_used, mem_total) = hook();
            let cpu_pct = sanitize_pct(cpu);
            let mem_used_mb = mem_used.max(0.0);
            let mem_total_mb = mem_total.max(0.0);
            let mem_pct = if mem_total_mb > 0.0 {
                sanitize_pct((mem_used_mb / mem_total_mb) * 100.0)
            } else {
                0.0
            };
            return (cpu_pct, mem_used_mb, mem_total_mb, mem_pct);
        }
        sys.refresh_cpu_usage();
        sys.refresh_memory();
        let cpu_pct = sanitize_pct(f64::from(sys.global_cpu_info().cpu_usage()));
        if let Some((used_mb, total_mb, mem_pct)) = read_linux_cgroup_memory() {
            return (cpu_pct, used_mb, total_mb, mem_pct);
        }
        let used_mb = sys.used_memory() as f64 / (1024.0 * 1024.0);
        let total_mb = sys.total_memory() as f64 / (1024.0 * 1024.0);
        let mem_pct = if total_mb > 0.0 {
            sanitize_pct((used_mb / total_mb) * 100.0)
        } else {
            0.0
        };
        (cpu_pct, used_mb, total_mb, mem_pct)
    }

    /// Runs worker registration, 5s telemetry heartbeats, dead-man switch, shard claiming, and drain.
    pub async fn run(&self, cancel: CancellationToken) -> Result<()> {
        let client = connect_and_register(&self.config, &cancel).await?;
        let Some(client) = client else {
            // Cancelled before initial registration succeeded.
            return Ok(());
        };

        let active_shards: Arc<Mutex<HashMap<String, ActiveShardEntry>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let active_vus = Arc::new(AtomicU32::new(0));
        let draining = Arc::new(AtomicBool::new(false));
        let last_manager_contact = Arc::new(Mutex::new(Instant::now()));
        let feed_cache = Arc::new(WorkerFeedCache::from_env(&self.config.worker_id));
        let worker_metrics = Arc::new(crate::cluster::worker_debug::WorkerMetricsState::new(
            self.config.worker_id.clone(),
            self.config.max_vus,
        ));
        let debug_server_handle = if let Some(port) = self.config.debug_port {
            let handle = crate::cluster::worker_debug::start_worker_debug_server(
                &self.config.debug_host,
                port,
                self.config.worker_id.clone(),
                self.config.worker_token.clone(),
                Arc::clone(&worker_metrics),
                cancel.clone(),
            )?;
            info!(
                worker_id = %self.config.worker_id,
                debug_addr = %handle.local_addr(),
                "started worker debug & metrics HTTP listener"
            );
            Some(handle)
        } else {
            None
        };
        let failover_client = Arc::new(FailoverClusterClient::new(
            &self.config.manager_url,
            self.config.worker_token.clone(),
        ));

        let hostname = local_hostname();
        let version = env!("CARGO_PKG_VERSION").to_string();
        let _ = (&hostname, &version);

        // Heartbeat & Dead-Man's Switch task
        let hb_client = client.clone();
        let hb_cfg = self.config.clone();
        let hb_shards = Arc::clone(&active_shards);
        let hb_active_vus = Arc::clone(&active_vus);
        let hb_draining = Arc::clone(&draining);
        let hb_last_contact = Arc::clone(&last_manager_contact);
        let hb_feed_cache = Arc::clone(&feed_cache);
        let hb_worker_metrics = Arc::clone(&worker_metrics);
        let hb_cancel = cancel.clone();
        let hb_agent = WorkerAgent::new(self.config.clone());
        let hb_handle = tokio::spawn(async move {
            let mut sys = sysinfo::System::new();
            let mut first_tick = true;

            loop {
                if !first_tick {
                    let min_adaptive_eval_ms = {
                        let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                        guard
                            .values()
                            .filter_map(|e| e.adaptive_eval_interval_ms)
                            .min()
                    };
                    let next_interval =
                        effective_heartbeat_interval(hb_cfg.heartbeat_interval, min_adaptive_eval_ms);
                    tokio::select! {
                        _ = hb_cancel.cancelled() => break,
                        _ = sleep(next_interval) => {}
                    }
                } else {
                    first_tick = false;
                    if hb_cancel.is_cancelled() {
                        break;
                    }
                }
                {
                        let (cpu_pct, mem_used_mb, mem_total_mb, mem_pct) = hb_agent.sample_resources(&mut sys);
                        let cur_active_vus = hb_active_vus.load(Ordering::SeqCst);
                        let avail_vus = hb_cfg.max_vus.saturating_sub(cur_active_vus);
                        let is_draining = hb_draining.load(Ordering::SeqCst);
                        let accepting_work = !is_draining
                            && cpu_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                            && mem_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                            && avail_vus > 0;

                        struct ActiveShardSnapshot {
                            run_id: String,
                            shard_id: String,
                            shard_epoch: u32,
                            collector: Arc<StepTelemetryCollector>,
                            trace_sink: Arc<BoundedTraceBuffer>,
                            active_vu_counter: Arc<std::sync::atomic::AtomicUsize>,
                            is_adaptive: bool,
                            last_bucket_drain_at: Arc<Mutex<Instant>>,
                            live_opt: Option<Arc<crate::metrics::LiveShardHandle>>,
                        }

                        let snapshot: Vec<ActiveShardSnapshot> = {
                            let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                            guard
                                .values()
                                .map(|e| {
                                    let live_opt = e
                                        .live_handle_slot
                                        .lock()
                                        .unwrap_or_else(|err| err.into_inner())
                                        .clone();
                                    ActiveShardSnapshot {
                                        run_id: e.run_id.clone(),
                                        shard_id: e.shard_id.clone(),
                                        shard_epoch: e.shard_epoch,
                                        collector: Arc::clone(&e.collector),
                                        trace_sink: Arc::clone(&e.trace_sink),
                                        active_vu_counter: Arc::clone(&e.active_vu_counter),
                                        is_adaptive: e.is_adaptive,
                                        last_bucket_drain_at: Arc::clone(&e.last_bucket_drain_at),
                                        live_opt,
                                    }
                                })
                                .collect()
                        };

                        let active_shard_count = u32::try_from(snapshot.len()).unwrap_or(u32::MAX);
                        let active_shard_ids: Vec<String> =
                            snapshot.iter().map(|s| s.shard_id.clone()).collect();
                        hb_worker_metrics.update_heartbeat(
                            cur_active_vus,
                            active_shard_count,
                            cpu_pct,
                            mem_used_mb,
                            mem_total_mb,
                        );
                        let now_dt = Utc::now();
                        let now_ms = now_dt.timestamp_millis();

                        let mut metric_buckets = Vec::new();
                        let mut step_traces = Vec::new();
                        let mut shard_live_states = Vec::new();
                        for ActiveShardSnapshot {
                            run_id,
                            shard_id,
                            shard_epoch,
                            collector,
                            trace_sink,
                            active_vu_counter,
                            is_adaptive,
                            last_bucket_drain_at,
                            live_opt,
                        } in snapshot
                        {
                            let bucket_duration_ms = take_bucket_duration_ms(&last_bucket_drain_at);
                            if let Ok(drained) = collector.drain_metric_buckets(&shard_id, &hb_cfg.worker_id) {
                                for sb in drained {
                                    metric_buckets.push(to_metric_bucket_proto(
                                        &run_id,
                                        now_ms,
                                        bucket_duration_ms,
                                        shard_epoch,
                                        sb,
                                    ));
                                }
                            }
                            for (trace_key, sr) in trace_sink.drain_batch(500) {
                                step_traces.push(to_step_trace_proto(
                                    &run_id,
                                    &shard_id,
                                    shard_epoch,
                                    trace_key,
                                    sr,
                                ));
                            }
                            if let Some(live) = live_opt {
                                let art = live.capture_artifact(now_dt);
                                let shard_active_vus = if is_adaptive {
                                    u32::try_from(
                                        active_vu_counter
                                            .load(std::sync::atomic::Ordering::Acquire),
                                    )
                                    .unwrap_or(u32::MAX)
                                } else {
                                    live.vu_tracker.vu_progress().active
                                };
                                shard_live_states.push(ShardLiveStateProto {
                                    run_id,
                                    shard_id,
                                    vu_stats_json: serde_json::to_string(&art.vu_stats)
                                        .unwrap_or_else(|_| "[]".to_string()),
                                    resource_stats_json: serde_json::to_string(&art.resources)
                                        .unwrap_or_else(|_| "{}".to_string()),
                                    skip_reasons: art.skip_reasons,
                                    step_traces_truncated: art.step_traces_truncated,
                                    failure_groups_json: serde_json::to_string(&art.failure_groups)
                                        .unwrap_or_else(|_| "[]".to_string()),
                                    active_vus: shard_active_vus,
                                    shard_epoch,
                                });
                            }
                        }

                        let feed_delta = hb_feed_cache.drain_metrics_delta();
                        if let Some(ref d) = feed_delta {
                            hb_worker_metrics.add_feed_metrics(d);
                        }
                        let req = HeartbeatAndReportRequest {
                            worker_id: hb_cfg.worker_id.clone(),
                            active_vus: cur_active_vus,
                            available_vus: avail_vus,
                            active_shards: active_shard_count,
                            cpu_pct,
                            mem_used_mb,
                            mem_total_mb,
                            mem_pct,
                            accepting_work,
                            active_shard_ids,
                            metric_buckets,
                            step_traces,
                            feed_metrics: feed_delta,
                            shard_live_states,
                        };

                        let hb_rpc_timeout = hb_cfg
                            .heartbeat_interval
                            .clamp(Duration::from_secs(3), Duration::from_secs(5));
                        let hb_outcome =
                            tokio::time::timeout(hb_rpc_timeout, hb_client.heartbeat_and_report(req))
                                .await;
                        match hb_outcome {
                            Ok(Ok(resp)) => {
                                *hb_last_contact.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
                                let inner = resp.into_inner();
                                let mut applied_cmd_target = false;
                                {
                                    let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                                    for cmd in inner.commands {
                                        if let Some(entry) = guard.get(&cmd.shard_id) {
                                            if cmd.should_cancel {
                                                info!(worker_id = %hb_cfg.worker_id, shard_id = %cmd.shard_id, "cancelling active shard per manager directive");
                                                entry.cancel_token.cancel();
                                            }
                                            if cmd.graceful_stop || cmd.drain_requested {
                                                info!(worker_id = %hb_cfg.worker_id, shard_id = %cmd.shard_id, drain = cmd.drain_requested, "gracefully stopping shard per manager directive");
                                                entry.graceful_stop.cancel();
                                            }
                                            if let Some(target) = cmd.target_active_vus {
                                                applied_cmd_target = true;
                                                if let Some(tx) = &entry.target_vu_tx {
                                                    let _ = tx.send(target as usize);
                                                }
                                            }
                                        }
                                    }
                                    if !applied_cmd_target
                                        && let Some(worker_target) = inner.target_active_vus
                                    {
                                        let adaptive_entries: Vec<&ActiveShardEntry> = guard
                                            .values()
                                            .filter(|e| e.is_adaptive)
                                            .collect();
                                        if adaptive_entries.len() == 1
                                            && let Some(tx) = &adaptive_entries[0].target_vu_tx
                                        {
                                            let _ = tx.send(worker_target as usize);
                                        }
                                    }
                                }
                            }
                            failure => {
                                match failure {
                                    Ok(Err(e)) => {
                                        warn!(worker_id = %hb_cfg.worker_id, error = %e, "worker heartbeat RPC failed");
                                    }
                                    Err(_) => {
                                        warn!(
                                            worker_id = %hb_cfg.worker_id,
                                            timeout_secs = hb_rpc_timeout.as_secs(),
                                            "worker heartbeat RPC timed out"
                                        );
                                    }
                                    Ok(Ok(_)) => unreachable!(),
                                }
                                let elapsed = hb_last_contact
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .elapsed();
                                if elapsed >= hb_cfg.dead_man_timeout {
                                    error!(
                                        worker_id = %hb_cfg.worker_id,
                                        elapsed_secs = elapsed.as_secs_f64(),
                                        "manager dead-man's switch triggered; halting all active shard VUs"
                                    );
                                    let guard = hb_shards.lock().unwrap_or_else(|e| e.into_inner());
                                    for entry in guard.values() {
                                        entry.cancel_token.cancel();
                                    }
                                }
                            }
                        }
                }
            }
        });

        // Main Shard Claim Loop
        let mut sys = sysinfo::System::new();
        let mut poll_ticker = tokio::time::interval(self.config.poll_interval);
        poll_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = poll_ticker.tick() => {
                    if draining.load(Ordering::SeqCst) {
                        continue;
                    }
                    let cur_active = active_vus.load(Ordering::SeqCst);
                    let avail = self.config.max_vus.saturating_sub(cur_active);
                    if avail == 0 {
                        continue;
                    }
                    let (cpu_pct, _, _, mem_pct) = self.sample_resources(&mut sys);
                    let accepting = cpu_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                        && mem_pct < WORKER_OVERLOAD_THRESHOLD_PCT
                        && avail > 0;
                    if !accepting {
                        continue;
                    }

                    match tokio::time::timeout(
                        Duration::from_secs(5),
                        client.claim_shard(ClaimShardRequest {
                            worker_id: self.config.worker_id.clone(),
                            available_vus: avail,
                            cpu_pct,
                            mem_pct,
                            accepting_work: true,
                        }),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            *last_manager_contact.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
                            let claim = resp.into_inner();
                            if !claim.has_shard {
                                continue;
                            }
                            let vu_count = claim.vu_end.saturating_sub(claim.vu_start);
                            let plan: ExecutionPlan = match serde_json::from_str(&claim.plan_json) {
                                Ok(p) => p,
                                Err(e) => {
                                    error!(shard_id = %claim.shard_id, "invalid plan_json in ClaimShard: {e}");
                                    let _ = complete_shard_failure(
                                        &client,
                                        &self.config.worker_id,
                                        &claim.shard_id,
                                        &claim.run_id,
                                        format!("Corrupt plan_json: {e}"),
                                    ).await;
                                    continue;
                                }
                            };
                            let bundle: RunScopedBundle = match serde_json::from_str(&claim.scoped_bundle_json) {
                                Ok(b) => b,
                                Err(e) => {
                                    error!(shard_id = %claim.shard_id, "invalid scoped_bundle_json in ClaimShard: {e}");
                                    let _ = complete_shard_failure(
                                        &client,
                                        &self.config.worker_id,
                                        &claim.shard_id,
                                        &claim.run_id,
                                        format!("Corrupt scoped_bundle_json: {e}"),
                                    ).await;
                                    continue;
                                }
                            };
                            let overlay = match FileProfileLoader::from_profiles_file(bundle.profiles) {
                                Ok(o) => Arc::new(o),
                                Err(e) => {
                                    let _ = complete_shard_failure(
                                        &client,
                                        &self.config.worker_id,
                                        &claim.shard_id,
                                        &claim.run_id,
                                        format!("Invalid scoped profiles overlay: {e}"),
                                    ).await;
                                    continue;
                                }
                            };
                            let mut artifacts = HashMap::with_capacity(claim.artifacts.len());
                            for art in claim.artifacts {
                                if let Ok(decompressed) = gunzip_bytes(&art.compressed_bytes) {
                                    artifacts.insert(art.artifact_name, decompressed);
                                }
                            }

                            let collector = Arc::new(
                                StepTelemetryCollector::new(&plan.config.trace_mode)
                                    .with_max_stored_traces(claim.max_stored_traces as usize),
                            );
                            let trace_sink = Arc::new(BoundedTraceBuffer::new(self.config.trace_buffer_max_bytes));
                            let shard_cancel = CancellationToken::new();
                            let graceful_stop = CancellationToken::new();
                            let active_vu_counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                            let (is_adaptive, target_vu_tx, target_vu_rx) =
                                if let Some(adaptive_cfg) = &plan.config.adaptive {
                                    let shard_cap = u64::from(vu_count.max(1));
                                    let total_cap = u64::from(claim.total_vus.max(1));
                                    let initial_share = ((u64::from(adaptive_cfg.initial_vus)
                                        * shard_cap)
                                        / total_cap)
                                        .clamp(1, shard_cap)
                                        as usize;
                                    let (tx, rx) = tokio::sync::watch::channel(initial_share);
                                    (true, Some(tx), Some(rx))
                                } else {
                                    (false, None, None)
                                };
                            let shard_epoch = claim.shard_epoch.max(1);
                            let drain_timeout_ms = plan
                                .config
                                .resilience
                                .as_ref()
                                .map_or(15_000, |r| r.drain_timeout_ms);
                            let live_handle_slot = Arc::new(Mutex::new(None));
                            let adaptive_eval_interval_ms = plan
                                .config
                                .adaptive
                                .as_ref()
                                .map(|a| a.evaluation_interval_ms);
                            let last_bucket_drain_at = Arc::new(Mutex::new(Instant::now()));

                            active_vus.fetch_add(vu_count, Ordering::SeqCst);
                            {
                                let mut guard = active_shards.lock().unwrap_or_else(|e| e.into_inner());
                                guard.insert(
                                    claim.shard_id.clone(),
                                    ActiveShardEntry {
                                        run_id: claim.run_id.clone(),
                                        shard_id: claim.shard_id.clone(),
                                        collector: Arc::clone(&collector),
                                        trace_sink: Arc::clone(&trace_sink),
                                        cancel_token: shard_cancel.clone(),
                                        graceful_stop: graceful_stop.clone(),
                                        target_vu_tx,
                                        active_vu_counter: Arc::clone(&active_vu_counter),
                                        is_adaptive,
                                        adaptive_eval_interval_ms,
                                        last_bucket_drain_at: Arc::clone(&last_bucket_drain_at),
                                        shard_epoch,
                                        drain_timeout_ms,
                                        live_handle_slot: Arc::clone(&live_handle_slot),
                                    },
                                );
                            }

                            let shard_client = client.clone();
                            let worker_id_clone = self.config.worker_id.clone();
                            let active_shards_clone = Arc::clone(&active_shards);
                            let active_vus_clone = Arc::clone(&active_vus);
                            let shard_feed_cache = Arc::clone(&feed_cache);
                            let shard_worker_metrics = Arc::clone(&worker_metrics);
                            let shard_failover_client = Arc::clone(&failover_client);
                            let data_feeds_manifest = claim.data_feeds;
                            let shard_id = claim.shard_id;
                            let run_id = claim.run_id;

                            tokio::spawn(async move {
                                let mut distributed_feeds = HashMap::with_capacity(data_feeds_manifest.len());
                                let mut local_owned_shas = Vec::new();
                                let mut feed_prep_err: Option<String> = None;

                                for manifest in data_feeds_manifest {
                                    match shard_feed_cache
                                        .ensure_feed(&manifest.sha256, &shard_failover_client)
                                        .await
                                    {
                                        Ok((local_path, is_local_owned)) => {
                                            if is_local_owned {
                                                local_owned_shas.push(manifest.sha256.clone());
                                            }
                                            let on_exhausted = OnExhausted::parse(
                                                Some(manifest.on_exhausted.as_str()),
                                                plan.config.run_duration_ms.is_some(),
                                            )
                                            .unwrap_or(OnExhausted::StopVu);
                                            let columns = if manifest.columns_json.trim().is_empty()
                                            {
                                                None
                                            } else {
                                                match serde_json::from_str::<CsvColumnMapping>(
                                                    &manifest.columns_json,
                                                ) {
                                                    Ok(c) => Some(c),
                                                    Err(e) => {
                                                        feed_prep_err = Some(format!(
                                                            "Failed parsing columns_json for feed '{}': {e}",
                                                            manifest.source_name
                                                        ));
                                                        break;
                                                    }
                                                }
                                            };
                                            distributed_feeds.insert(
                                                manifest.source_name.clone(),
                                                DistributedFeedSpec {
                                                    source_name: manifest.source_name,
                                                    local_path,
                                                    format: manifest.format,
                                                    csv_options: CsvParseOptions {
                                                        has_header: !manifest.headerless,
                                                        columns,
                                                    },
                                                    lease_batch_size: usize::try_from(
                                                        manifest.lease_batch_size.max(1),
                                                    )
                                                    .unwrap_or(5_000),
                                                    on_exhausted,
                                                    sidecar_counters: Some(Arc::clone(
                                                        &shard_feed_cache.sidecar_counters,
                                                    )),
                                                },
                                            );
                                        }
                                        Err(e) => {
                                            feed_prep_err = Some(format!(
                                                "Failed hydrating data feed '{}': {e:#}",
                                                manifest.source_name
                                            ));
                                            break;
                                        }
                                    }
                                }

                                let exec_res = if let Some(err_msg) = feed_prep_err {
                                    Err(anyhow!(err_msg))
                                } else {
                                    let lease_client: Option<Arc<dyn DataFeedLeaseClient>> =
                                        if distributed_feeds.is_empty() {
                                            None
                                        } else {
                                            Some(shard_failover_client as Arc<dyn DataFeedLeaseClient>)
                                        };
                                    let spec = ShardExecutionSpec {
                                        plan: Arc::new(plan),
                                        vu_start: claim.vu_start,
                                        vu_end: claim.vu_end,
                                        total_vus: claim.total_vus,
                                        run_start_epoch_ms: claim.run_start_epoch_ms,
                                        profiles: Arc::new(ProfileRegistry::new(None, Some(overlay))),
                                        resolved_variables: Arc::new(bundle.resolved_variables),
                                        artifacts,
                                        distributed_feeds,
                                        lease_client,
                                        collector: Arc::clone(&collector),
                                        trace_sink: Arc::clone(&trace_sink),
                                        cancellation: shard_cancel,
                                        live_handle_slot: Some(Arc::clone(&live_handle_slot)),
                                        active_vu_limit: target_vu_rx,
                                        graceful_stop: if is_adaptive {
                                            Some(graceful_stop)
                                        } else {
                                            None
                                        },
                                        active_vu_counter: if is_adaptive {
                                            Some(Arc::clone(&active_vu_counter))
                                        } else {
                                            None
                                        },
                                    };
                                    execute_shard_stateless(spec).await
                                };

                                shard_feed_cache.release_local_feeds(&local_owned_shas).await;

                                let now_ms = Utc::now().timestamp_millis();
                                let final_bucket_duration_ms =
                                    take_bucket_duration_ms(&last_bucket_drain_at);
                                let final_metric_buckets = collector
                                    .drain_metric_buckets(&shard_id, &worker_id_clone)
                                    .unwrap_or_default()
                                    .into_iter()
                                    .map(|sb| {
                                        to_metric_bucket_proto(
                                            &run_id,
                                            now_ms,
                                            final_bucket_duration_ms,
                                            shard_epoch,
                                            sb,
                                        )
                                    })
                                    .collect();
                                let final_step_traces = trace_sink
                                    .drain_batch(10_000)
                                    .into_iter()
                                    .map(|(k, sr)| {
                                        to_step_trace_proto(&run_id, &shard_id, shard_epoch, k, sr)
                                    })
                                    .collect();
                                let feed_metrics = shard_feed_cache.drain_metrics_delta();
                                if let Some(ref d) = feed_metrics {
                                    shard_worker_metrics.add_feed_metrics(d);
                                }
                                let (shard_passed, shard_failed) = collector.step_totals();
                                let shard_is_failed = match &exec_res {
                                    Ok(out) => out.terminal_status == "Failed",
                                    Err(_) => true,
                                };
                                shard_worker_metrics.record_shard_finished(
                                    shard_is_failed,
                                    shard_passed as u64,
                                    shard_failed as u64,
                                );

                                let complete_req = match exec_res {
                                    Ok(out) => CompleteShardRequest { skip_reasons:collector.skip_reasons(),
                                        worker_id: worker_id_clone.clone(),
                                        shard_id: shard_id.clone(),
                                        run_id: run_id.clone(),
                                        terminal_status: out.terminal_status,
                                        error_message: out.error_message.unwrap_or_default(),
                                        hard_error_message: out.hard_error_message.unwrap_or_default(),
                                        vu_stats_json: serde_json::to_string(&out.vu_stats).unwrap_or_else(|_| "[]".to_string()),
                                        resource_stats_json: serde_json::to_string(&out.resources).unwrap_or_else(|_| "{}".to_string()),
                                        step_traces_truncated: out.step_traces_truncated,
                                        final_metric_buckets,
                                        final_step_traces,
                                        feed_metrics,
                                        failure_groups_json: serde_json::to_string(&out.failure_groups)
                                            .unwrap_or_else(|_| "[]".to_string()),
                                        shard_epoch,
                                    },
                                    Err(e) => CompleteShardRequest { skip_reasons:collector.skip_reasons(),
                                        worker_id: worker_id_clone.clone(),
                                        shard_id: shard_id.clone(),
                                        run_id: run_id.clone(),
                                        terminal_status: "Failed".to_string(),
                                        error_message: format!("Shard execution error: {e:#}"),
                                        hard_error_message: format!("Shard execution error: {e:#}"),
                                        vu_stats_json: "[]".to_string(),
                                        resource_stats_json: "{}".to_string(),
                                        step_traces_truncated: collector.is_truncated(),
                                        final_metric_buckets,
                                        final_step_traces,
                                        feed_metrics,
                                        failure_groups_json: serde_json::to_string(&collector.failure_groups())
                                            .unwrap_or_else(|_| "[]".to_string()),
                                        shard_epoch,
                                    },
                                };

                                for attempt in 0..3 {
                                    if shard_client.complete_shard(complete_req.clone()).await.is_ok() {
                                        break;
                                    }
                                    if attempt < 2 {
                                        sleep(Duration::from_millis(150)).await;
                                    }
                                }

                                active_shards_clone
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&shard_id);
                                active_vus_clone.fetch_sub(vu_count, Ordering::SeqCst);
                            });
                        }
                        Ok(Err(e)) => {
                            warn!(worker_id = %self.config.worker_id, error = %e, "claim_shard RPC failed");
                        }
                        Err(_) => {
                            warn!(worker_id = %self.config.worker_id, "claim_shard RPC timed out");
                        }
                    }
                }
            }
        }

        // Graceful SIGTERM / shutdown drain
        draining.store(true, Ordering::SeqCst);
        let (draining_shard_ids, max_drain_ms) = {
            let guard = active_shards.lock().unwrap_or_else(|e| e.into_inner());
            let ids: Vec<String> = guard.keys().cloned().collect();
            let max_ms = guard
                .values()
                .map(|e| e.drain_timeout_ms)
                .max()
                .unwrap_or(5_000)
                .clamp(1_000, 15_000);
            (ids, max_ms)
        };
        let draining_req = DeregisterWorkerRequest {
            worker_id: self.config.worker_id.clone(),
            draining: true,
            draining_shard_ids: draining_shard_ids.clone(),
        };
        let draining_ok = matches!(
            tokio::time::timeout(
                Duration::from_secs(2),
                client.deregister_worker(draining_req),
            )
            .await,
            Ok(Ok(_))
        );
        if !draining_ok
            && let Err(e) = failover_client
                .deregister_worker(&self.config.worker_id, true, draining_shard_ids)
                .await
        {
            warn!(
                worker_id = %self.config.worker_id,
                error = %e,
                "draining deregister_worker RPC failed"
            );
        }

        {
            let guard = active_shards.lock().unwrap_or_else(|e| e.into_inner());
            for entry in guard.values() {
                entry.graceful_stop.cancel();
                entry.cancel_token.cancel();
            }
        }
        let drain_deadline = Instant::now() + Duration::from_millis(max_drain_ms);
        while Instant::now() < drain_deadline {
            if active_shards
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }

        // Wait cleanly for the heartbeat task to stop before sending final Offline deregistration
        // so no in-flight heartbeat races past the Offline state transition.
        let abort_handle = hb_handle.abort_handle();
        if tokio::time::timeout(Duration::from_millis(500), hb_handle)
            .await
            .is_err()
        {
            abort_handle.abort();
        }
        if let Some(debug_handle) = debug_server_handle {
            debug_handle.stop().await;
        }
        let offline_req = DeregisterWorkerRequest {
            worker_id: self.config.worker_id.clone(),
            draining: false,
            draining_shard_ids: Vec::new(),
        };
        let offline_ok = matches!(
            tokio::time::timeout(
                Duration::from_secs(2),
                client.deregister_worker(offline_req),
            )
            .await,
            Ok(Ok(_))
        );
        if !offline_ok {
            if let Err(e) = failover_client
                .deregister_worker(&self.config.worker_id, false, Vec::new())
                .await
            {
                warn!(
                    worker_id = %self.config.worker_id,
                    error = %e,
                    "final offline deregister_worker RPC failed"
                );
            } else {
                info!(
                    worker_id = %self.config.worker_id,
                    "worker gracefully deregistered via failover manager"
                );
            }
        } else {
            info!(
                worker_id = %self.config.worker_id,
                "worker gracefully deregistered"
            );
        }

        Ok(())
    }
}

async fn connect_and_register(
    config: &WorkerAgentConfig,
    cancel: &CancellationToken,
) -> Result<Option<ClusterServiceClient>> {
    let mut sys = sysinfo::System::new();
    let agent = WorkerAgent::new(config.clone());
    let urls: Vec<&str> = config
        .manager_url
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if urls.is_empty() {
        bail!("invalid manager URL '{}'", config.manager_url);
    }
    let mut idx = 0usize;
    loop {
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let target_url = urls[idx % urls.len()];
        idx = idx.wrapping_add(1);
        let endpoint = tonic::transport::Endpoint::from_shared(target_url.to_string())
            .with_context(|| format!("invalid manager URL '{}'", target_url))?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(15))
            .tcp_keepalive(Some(Duration::from_secs(5)))
            .http2_keep_alive_interval(Duration::from_secs(5))
            .keep_alive_timeout(Duration::from_secs(3))
            .keep_alive_while_idle(true);
        match endpoint.connect().await {
            Ok(channel) => {
                let client = ClusterServiceClient::new(channel)
                    .with_worker_token(config.worker_token.clone());
                let (cpu_pct, mem_used_mb, mem_total_mb, _) = agent.sample_resources(&mut sys);
                let req = RegisterWorkerRequest {
                    worker_id: config.worker_id.clone(),
                    hostname: local_hostname(),
                    kind: config.kind.clone(),
                    version: env!("CARGO_PKG_VERSION").to_string(),
                    max_vus: config.max_vus,
                    cpu_pct,
                    mem_used_mb,
                    mem_total_mb,
                    tags_json: serde_json::to_string(&config.tags)
                        .unwrap_or_else(|_| "{}".to_string()),
                };
                match client.register_worker(req).await {
                    Ok(_) => return Ok(Some(client)),
                    Err(e) => {
                        if e.code() == tonic::Code::Unauthenticated
                            || e.code() == tonic::Code::InvalidArgument
                        {
                            return Err(anyhow::anyhow!("worker registration rejected: {e}"));
                        }
                        warn!(worker_id = %config.worker_id, error = %e, "register_worker failed; retrying");
                    }
                }
            }
            Err(e) => {
                warn!(worker_id = %config.worker_id, manager_url = %target_url, error = %e, "failed to connect to manager gRPC; retrying");
            }
        }
        tokio::select! {
            _ = cancel.cancelled() => return Ok(None),
            _ = sleep(Duration::from_millis(250)) => {}
        }
    }
}

async fn complete_shard_failure(
    client: &ClusterServiceClient,
    worker_id: &str,
    shard_id: &str,
    run_id: &str,
    reason: String,
) -> Result<()> {
    let _ = client
        .complete_shard(CompleteShardRequest {
            skip_reasons: Default::default(),
            worker_id: worker_id.to_string(),
            shard_id: shard_id.to_string(),
            run_id: run_id.to_string(),
            terminal_status: "Failed".to_string(),
            error_message: reason.clone(),
            hard_error_message: reason,
            vu_stats_json: "[]".to_string(),
            resource_stats_json: "{}".to_string(),
            step_traces_truncated: false,
            final_metric_buckets: Vec::new(),
            final_step_traces: Vec::new(),
            feed_metrics: None,
            failure_groups_json: "[]".to_string(),
            shard_epoch: 0,
        })
        .await;
    Ok(())
}

fn to_metric_bucket_proto(
    run_id: &str,
    bucket_start_ms: i64,
    bucket_duration_ms: u64,
    shard_epoch: u32,
    b: crate::metrics::SerializedMetricBucket,
) -> MetricBucketProto {
    MetricBucketProto {
        run_id: run_id.to_string(),
        shard_id: b.shard_id,
        worker_id: b.worker_id,
        bucket_start_ms,
        step_name: b.step_name,
        protocol: b.protocol,
        passed_count: b.passed_count,
        failed_count: b.failed_count,
        unrecovered_failures: b.unrecovered_failures,
        min_latency_ms: b.min_latency_ms,
        max_latency_ms: b.max_latency_ms,
        sum_latency_ms: b.sum_latency_ms,
        histogram_v2_deflate: b.histogram_v2_deflate,
        custom_metrics_json: serde_json::to_string(&b.custom_metrics)
            .unwrap_or_else(|_| "[]".to_string()),
        bucket_duration_ms,
        shard_epoch,
    }
}

fn to_step_trace_proto(
    run_id: &str,
    shard_id: &str,
    shard_epoch: u32,
    trace_key: String,
    sr: StepResult,
) -> StepTraceProto {
    let status = match &sr.status {
        StepStatus::Skipped(reason) => format!("Skipped:{reason}"),
        StepStatus::Success => "Success".to_string(),
        StepStatus::Failed(msg) => format!("Failed:{msg}"),
    };
    let result_json = serde_json::to_string(&sr).unwrap_or_else(|_| "{}".to_string());
    StepTraceProto {
        run_id: run_id.to_string(),
        trace_key,
        vu_id: sr.vu_id,
        iteration: sr.iteration,
        task_id: sr.task_id,
        step_name: sr.step_name,
        retry_attempt: sr.retry_attempt,
        status,
        latency_ms: sr.latency_ms,
        executed_at_ms: sr.executed_at.timestamp_millis(),
        result_json,
        shard_epoch,
        shard_id: shard_id.to_string(),
    }
}

fn gunzip_bytes(data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = GzDecoder::new(data);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

fn read_linux_cgroup_memory() -> Option<(f64, f64, f64)> {
    let cur_raw = std::fs::read_to_string("/sys/fs/cgroup/memory.current").ok()?;
    let max_raw = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
    let cur_bytes: u64 = cur_raw.trim().parse().ok()?;
    let max_bytes: u64 = max_raw.trim().parse().ok()?;
    if max_bytes == 0 {
        return None;
    }
    let used_mb = cur_bytes as f64 / (1024.0 * 1024.0);
    let total_mb = max_bytes as f64 / (1024.0 * 1024.0);
    let pct = sanitize_pct((cur_bytes as f64 / max_bytes as f64) * 100.0);
    Some((used_mb, total_mb, pct))
}

fn sanitize_pct(v: f64) -> f64 {
    if v.is_finite() {
        v.clamp(0.0, 100.0)
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_heartbeat_interval_sub_samples_adaptive_shards() {
        let base_5s = Duration::from_secs(5);
        assert_eq!(effective_heartbeat_interval(base_5s, None), base_5s);
        assert_eq!(
            effective_heartbeat_interval(base_5s, Some(5_000)),
            Duration::from_millis(2_500)
        );
        assert_eq!(
            effective_heartbeat_interval(base_5s, Some(4_000)),
            Duration::from_millis(2_000)
        );
        // Floor at 1s even for sub-2s adaptive evaluation intervals
        assert_eq!(
            effective_heartbeat_interval(base_5s, Some(1_000)),
            Duration::from_secs(1)
        );
        // Never slows down a shorter base heartbeat (e.g., integration tests)
        let base_350 = Duration::from_millis(350);
        assert_eq!(
            effective_heartbeat_interval(base_350, Some(5_000)),
            base_350
        );
        // Leaves base untouched when eval interval > 5s
        assert_eq!(effective_heartbeat_interval(base_5s, Some(10_000)), base_5s);
    }
}
