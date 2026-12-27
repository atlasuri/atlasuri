use crate::cluster::NODE_OFFLINE_AFTER_SECS;
use crate::engine::storage::WorkerRecord;
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;
use tracing::{info, warn};
use uuid::Uuid;

const HMAC_BLOCK_SIZE: usize = 64;
const IPAD: u8 = 0x36;
const OPAD: u8 = 0x5c;

/// Computes pure RFC-2104 HMAC-SHA256 hex digest using `sha2`.
#[must_use]
pub fn compute_hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> String {
    let mut key_block = [0u8; HMAC_BLOCK_SIZE];
    if secret.len() > HMAC_BLOCK_SIZE {
        let hashed = Sha256::digest(secret);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }

    let mut inner_pad = [0u8; HMAC_BLOCK_SIZE];
    let mut outer_pad = [0u8; HMAC_BLOCK_SIZE];
    for i in 0..HMAC_BLOCK_SIZE {
        inner_pad[i] = key_block[i] ^ IPAD;
        outer_pad[i] = key_block[i] ^ OPAD;
    }

    let mut inner = Sha256::new();
    inner.update(inner_pad);
    inner.update(payload);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner_digest);
    hex::encode(outer.finalize())
}

/// Verifies `X-Atlasuri-Signature: sha256=<hex>` in constant time.
#[must_use]
pub fn verify_hmac_sha256_signature(secret: &[u8], payload: &[u8], header_value: &str) -> bool {
    let Some(hex_sig) = header_value.trim().strip_prefix("sha256=") else {
        return false;
    };
    let Ok(provided_bytes) = hex::decode(hex_sig.trim()) else {
        return false;
    };
    if provided_bytes.len() != 32 {
        return false;
    }
    let expected_hex = compute_hmac_sha256_hex(secret, payload);
    let Ok(expected_bytes) = hex::decode(expected_hex) else {
        return false;
    };
    bool::from(provided_bytes.ct_eq(&expected_bytes))
}

/// Configuration driving cluster demand gauges and optional signed Scale Webhook emission.
#[derive(Clone)]
pub struct AutoscalerConfig {
    pub unit_worker_vus: u32,
    pub min_workers: u32,
    pub max_workers: u32,
    pub webhook_url: Option<String>,
    pub webhook_secret: Option<String>,
    pub scale_up_cooldown: Duration,
    pub scale_down_cooldown: Duration,
    pub webhook_timeout: Duration,
    pub pool: String,
    pub manager_grpc_url: String,
}

impl std::fmt::Debug for AutoscalerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoscalerConfig")
            .field("unit_worker_vus", &self.unit_worker_vus)
            .field("min_workers", &self.min_workers)
            .field("max_workers", &self.max_workers)
            .field("webhook_url", &self.webhook_url)
            .field(
                "webhook_secret",
                &self.webhook_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("scale_up_cooldown", &self.scale_up_cooldown)
            .field("scale_down_cooldown", &self.scale_down_cooldown)
            .field("webhook_timeout", &self.webhook_timeout)
            .field("pool", &self.pool)
            .field("manager_grpc_url", &self.manager_grpc_url)
            .finish()
    }
}

impl AutoscalerConfig {
    /// Builds configuration from environment variables with safe production defaults.
    #[must_use]
    pub fn from_env(manager_grpc_url: String, default_unit_worker_vus: u32) -> Self {
        let unit_worker_vus = std::env::var("ATLASURI_UNIT_WORKER_VUS")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or_else(|| default_unit_worker_vus.max(1));

        let min_workers = std::env::var("ATLASURI_MIN_WORKERS")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(1);

        let max_workers = std::env::var("ATLASURI_MAX_WORKERS")
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(10)
            .max(min_workers);

        let webhook_url = std::env::var("ATLASURI_SCALE_WEBHOOK_URL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());

        let webhook_secret = std::env::var("ATLASURI_SCALE_WEBHOOK_SECRET")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());

        let scale_up_cooldown = std::env::var("ATLASURI_SCALE_UP_COOLDOWN_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map_or_else(|| Duration::from_secs(15), Duration::from_secs);

        let scale_down_cooldown = std::env::var("ATLASURI_SCALE_DOWN_COOLDOWN_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map_or_else(|| Duration::from_secs(60), Duration::from_secs);

        let pool = std::env::var("ATLASURI_AUTOSCALE_POOL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "all".to_string());

        Self {
            unit_worker_vus,
            min_workers,
            max_workers,
            webhook_url,
            webhook_secret,
            scale_up_cooldown,
            scale_down_cooldown,
            webhook_timeout: Duration::from_secs(5),
            pool,
            manager_grpc_url,
        }
    }
}

/// Demand breakdown embedded in scale webhook payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScaleDemand {
    pub active_vus: u64,
    pub queued_vus: u64,
    pub adaptive_headroom_vus: u64,
    pub queued_runs: u64,
}

/// JSON payload sent by the leader Manager to `ATLASURI_SCALE_WEBHOOK_URL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScaleWebhookPayload {
    pub event_id: String,
    pub timestamp: DateTime<Utc>,
    pub manager_id: String,
    pub manager_grpc_url: String,
    pub pool: String,
    pub current_workers: u32,
    pub desired_workers: u32,
    pub min_workers: u32,
    pub max_workers: u32,
    pub worker_max_vus: u32,
    pub demand: ScaleDemand,
    pub idle_worker_ids: Vec<String>,
}

/// Computed demand snapshot across all online workers and queued runs.
#[derive(Debug, Clone, PartialEq)]
pub struct ClusterDemandReport {
    pub current_workers: u32,
    pub desired_workers: u32,
    pub desired_workers_by_pool: BTreeMap<String, u32>,
    pub active_vus: u64,
    pub queued_vus: u64,
    pub adaptive_headroom_vus: u64,
    pub queued_runs: u64,
    pub cluster_vu_capacity: u64,
    pub vu_demand_ratio: f64,
    pub idle_worker_ids: Vec<String>,
}

/// Computes `ceil(total_demand_vus / unit_worker_vus)` clamped to `[min_workers, effective_max]`.
///
/// `effective_max` is `min(max_workers, ceil(limiter_max_vus / unit_worker_vus))` so autoscaling
/// never provisions past the server's `RunLimiter.max_active_vus()` ceiling.
#[must_use]
pub fn compute_desired_workers(
    total_demand_vus: u64,
    unit_worker_vus: u32,
    min_workers: u32,
    max_workers: u32,
    limiter_max_vus: Option<u64>,
) -> u32 {
    let unit = u64::from(unit_worker_vus.max(1));
    let min_w = min_workers;
    let raw_max = max_workers.max(min_w);
    let limiter_cap = limiter_max_vus.map_or(raw_max, |cap| {
        if cap == 0 {
            min_w
        } else {
            let max_by_limiter = cap.div_ceil(unit);
            u32::try_from(max_by_limiter).unwrap_or(u32::MAX)
        }
    });
    let effective_max = raw_max.min(limiter_cap.max(min_w));
    let needed = if total_demand_vus == 0 {
        0
    } else {
        u32::try_from(total_demand_vus.div_ceil(unit)).unwrap_or(u32::MAX)
    };
    needed.clamp(min_w, effective_max)
}

/// Computes cluster-wide and per-pool desired workers plus idle worker hints.
#[must_use]
pub fn compute_cluster_demand(
    workers: &[WorkerRecord],
    queued_runs: u64,
    queued_vus_total: u64,
    queued_vus_by_pool: &BTreeMap<String, u64>,
    adaptive_headroom_vus: u64,
    cfg: &AutoscalerConfig,
    limiter_max_vus: Option<u64>,
    now: DateTime<Utc>,
) -> ClusterDemandReport {
    let mut online_workers: Vec<&WorkerRecord> = workers
        .iter()
        .filter(|w| {
            !w.status.eq_ignore_ascii_case("offline")
                && !w.status.eq_ignore_ascii_case("draining")
                && (now - w.last_heartbeat_at).num_seconds() <= NODE_OFFLINE_AFTER_SECS
        })
        .collect();
    online_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));

    let current_workers = u32::try_from(online_workers.len()).unwrap_or(u32::MAX);
    let active_vus: u64 = online_workers
        .iter()
        .fold(0u64, |acc, w| acc.saturating_add(u64::from(w.active_vus)));
    let cluster_vu_capacity: u64 = online_workers
        .iter()
        .fold(0u64, |acc, w| acc.saturating_add(u64::from(w.max_vus)));
    let total_demand_vus = active_vus
        .saturating_add(queued_vus_total)
        .saturating_add(adaptive_headroom_vus);

    let desired_workers = compute_desired_workers(
        total_demand_vus,
        cfg.unit_worker_vus,
        cfg.min_workers,
        cfg.max_workers,
        limiter_max_vus,
    );

    let mut desired_workers_by_pool = BTreeMap::new();
    desired_workers_by_pool.insert("all".to_string(), desired_workers);

    let mut pool_names: BTreeMap<String, u64> = BTreeMap::new();
    for w in &online_workers {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&w.tags_json)
            && let Some(p) = val.get("pool").and_then(|v| v.as_str()).map(str::trim)
            && !p.is_empty()
            && !p.eq_ignore_ascii_case("all")
            && !p.eq_ignore_ascii_case("auto")
        {
            *pool_names.entry(p.to_string()).or_insert(0) += u64::from(w.active_vus);
        }
    }
    for (pool, q_vus) in queued_vus_by_pool {
        if !pool.is_empty() && !pool.eq_ignore_ascii_case("all") && !pool.eq_ignore_ascii_case("auto")
        {
            *pool_names.entry(pool.clone()).or_insert(0) += *q_vus;
        }
    }
    for (pool, pool_demand_vus) in pool_names {
        let extra = if pool == "load" {
            adaptive_headroom_vus
        } else {
            0
        };
        let desired_pool = compute_desired_workers(
            pool_demand_vus.saturating_add(extra),
            cfg.unit_worker_vus,
            0,
            cfg.max_workers,
            limiter_max_vus,
        );
        desired_workers_by_pool.insert(pool, desired_pool);
    }

    let idle_worker_ids: Vec<String> = online_workers
        .iter()
        .filter(|w| w.active_shards == 0 && w.active_vus == 0)
        .map(|w| w.worker_id.clone())
        .collect();

    let vu_demand_ratio = if cluster_vu_capacity == 0 {
        if total_demand_vus > 0 {
            total_demand_vus as f64
        } else {
            0.0
        }
    } else {
        total_demand_vus as f64 / cluster_vu_capacity as f64
    };

    ClusterDemandReport {
        current_workers,
        desired_workers,
        desired_workers_by_pool,
        active_vus,
        queued_vus: queued_vus_total,
        adaptive_headroom_vus,
        queued_runs,
        cluster_vu_capacity,
        vu_demand_ratio,
        idle_worker_ids,
    }
}

/// Outcome of a single webhook dispatch evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookDispatchOutcome {
    SkippedNoUrl,
    SkippedNoChange,
    Throttled,
    SentOk,
    Error,
}

impl WebhookDispatchOutcome {
    #[must_use]
    pub const fn metric_label(self) -> Option<&'static str> {
        match self {
            Self::SentOk => Some("ok"),
            Self::Error => Some("error"),
            Self::Throttled => Some("throttled"),
            Self::SkippedNoUrl | Self::SkippedNoChange => None,
        }
    }
}

struct CooldownState {
    last_sent_desired: Option<u32>,
    last_scale_up_at: Option<Instant>,
    last_scale_down_at: Option<Instant>,
}

/// Leader-only signed HTTP webhook client with separate scale-up/scale-down cooldowns.
#[derive(Clone)]
pub struct ScaleWebhookClient {
    pub config: AutoscalerConfig,
    http: reqwest::Client,
    state: Arc<Mutex<CooldownState>>,
    requests_sent: Arc<AtomicU64>,
}

impl ScaleWebhookClient {
    /// Creates a new webhook client using the configured timeout.
    pub fn new(config: AutoscalerConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(config.webhook_timeout)
            .build()?;
        Ok(Self {
            config,
            http,
            state: Arc::new(Mutex::new(CooldownState {
                last_sent_desired: None,
                last_scale_up_at: None,
                last_scale_down_at: None,
            })),
            requests_sent: Arc::new(AtomicU64::new(0)),
        })
    }

    #[must_use]
    pub fn requests_sent(&self) -> u64 {
        self.requests_sent.load(Ordering::Relaxed)
    }

    /// Evaluates cooldowns and sends a signed scale webhook if `desired_workers != current_workers`.
    pub async fn maybe_send(
        &self,
        manager_id: &str,
        report: &ClusterDemandReport,
        now: DateTime<Utc>,
    ) -> WebhookDispatchOutcome {
        let Some(ref url) = self.config.webhook_url else {
            return WebhookDispatchOutcome::SkippedNoUrl;
        };

        let mut guard = self.state.lock().await;
        if report.desired_workers == report.current_workers
            && guard.last_sent_desired == Some(report.desired_workers)
        {
            return WebhookDispatchOutcome::SkippedNoChange;
        }
        if report.desired_workers == report.current_workers && guard.last_sent_desired.is_none() {
            guard.last_sent_desired = Some(report.desired_workers);
            return WebhookDispatchOutcome::SkippedNoChange;
        }

        let monotonic_now = Instant::now();
        let is_scale_up = report.desired_workers > report.current_workers;
        let is_scale_down = report.desired_workers < report.current_workers;
        if is_scale_up {
            if let Some(last) = guard.last_scale_up_at
                && monotonic_now.duration_since(last) < self.config.scale_up_cooldown
            {
                return WebhookDispatchOutcome::Throttled;
            }
        } else if is_scale_down {
            if let Some(last) = guard.last_scale_down_at
                && monotonic_now.duration_since(last) < self.config.scale_down_cooldown
            {
                return WebhookDispatchOutcome::Throttled;
            }
        } else if guard.last_sent_desired == Some(report.desired_workers) {
            return WebhookDispatchOutcome::SkippedNoChange;
        }

        let event_id = Uuid::new_v4().to_string();
        let payload = ScaleWebhookPayload {
            event_id: event_id.clone(),
            timestamp: now,
            manager_id: manager_id.to_string(),
            manager_grpc_url: self.config.manager_grpc_url.clone(),
            pool: self.config.pool.clone(),
            current_workers: report.current_workers,
            desired_workers: report.desired_workers,
            min_workers: self.config.min_workers,
            max_workers: self.config.max_workers,
            worker_max_vus: self.config.unit_worker_vus,
            demand: ScaleDemand {
                active_vus: report.active_vus,
                queued_vus: report.queued_vus,
                adaptive_headroom_vus: report.adaptive_headroom_vus,
                queued_runs: report.queued_runs,
            },
            idle_worker_ids: report.idle_worker_ids.clone(),
        };

        let body = match serde_json::to_vec(&payload) {
            Ok(b) => b,
            Err(e) => {
                warn!(error = %e, "failed to serialize scale webhook payload");
                return WebhookDispatchOutcome::Error;
            }
        };

        let mut req = self
            .http
            .post(url)
            .header("Content-Type", "application/json")
            .header("X-Atlasuri-Event-Id", &event_id)
            .header("X-Atlasuri-Timestamp", now.timestamp().to_string());

        if let Some(ref secret) = self.config.webhook_secret {
            let sig = compute_hmac_sha256_hex(secret.as_bytes(), &body);
            req = req.header("X-Atlasuri-Signature", format!("sha256={sig}"));
        }

        // Update cooldown timestamps before releasing lock so concurrent callers do not double-send.
        if is_scale_up {
            guard.last_scale_up_at = Some(monotonic_now);
        } else if is_scale_down {
            guard.last_scale_down_at = Some(monotonic_now);
        }
        guard.last_sent_desired = Some(report.desired_workers);
        drop(guard);

        self.requests_sent.fetch_add(1, Ordering::Relaxed);
        match req.body(body).send().await {
            Ok(resp) if resp.status().is_success() => {
                info!(
                    event_id = %event_id,
                    current_workers = report.current_workers,
                    desired_workers = report.desired_workers,
                    active_vus = report.active_vus,
                    queued_vus = report.queued_vus,
                    adaptive_headroom_vus = report.adaptive_headroom_vus,
                    "sent scale webhook notification"
                );
                WebhookDispatchOutcome::SentOk
            }
            Ok(resp) => {
                let status = resp.status();
                warn!(
                    event_id = %event_id,
                    status = %status,
                    url = %url,
                    "scale webhook returned non-success status"
                );
                WebhookDispatchOutcome::Error
            }
            Err(e) => {
                warn!(
                    event_id = %event_id,
                    url = %url,
                    error = %e,
                    "scale webhook request failed"
                );
                WebhookDispatchOutcome::Error
            }
        }
    }
}
