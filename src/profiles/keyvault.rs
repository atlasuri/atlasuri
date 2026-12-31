//! Azure Key Vault REST API secret resolver with hybrid TTL + background SWR caching,
//! singleflight coalescing, reactive rotation with cooldown, and indefinite stale-on-outage.

pub use crate::profiles::keyvault_uri::KeyVaultSecretRef;
use crate::profiles::models::ProfileError;
use crate::profiles::oauth::build_azure_keyvault_credential;
use crate::profiles::secret_value::SecretString;
use crate::profiles::secrets::SecretResolver;
use async_trait::async_trait;
use azure_core::credentials::TokenCredential;
use rand::RngExt as _;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use tracing::{debug, info, warn};

/// Default Azure Key Vault REST API version.
pub const DEFAULT_API_VERSION: &str = "7.4";
/// Default fresh TTL for unversioned (`latest`) secrets (15 minutes).
pub const DEFAULT_CACHE_TTL_SECS: u64 = 900;
/// Default fresh TTL for immutable version-pinned (`/<version>`) secrets (1 hour).
pub const DEFAULT_IMMUTABLE_TTL_SECS: u64 = 3600;
/// Default maximum cached entries before LRU eviction.
pub const DEFAULT_CACHE_MAX_ENTRIES: usize = 1024;
/// Default minimum cooldown between forced reactive refreshes of the same secret.
pub const DEFAULT_REFRESH_COOLDOWN_SECS: u64 = 15;
/// Default per-request HTTP timeout to Azure Key Vault.
pub const DEFAULT_TIMEOUT_SECS: u64 = 10;
/// Default maximum retry attempts for transient `429`/`5xx`/network errors.
pub const DEFAULT_MAX_RETRIES: u32 = 3;
/// Deterministic sentinel returned by `resolve_str_sync` when a valid `azure-kv://` URI is cold.
pub const COLD_SYNC_SENTINEL: &str = "__ATLASURI_AZURE_KV_DEFERRED__";

/// Runtime configuration for [`AzureKeyVaultSecretResolver`].
#[derive(Debug, Clone)]
pub struct AzureKeyVaultConfig {
    pub auth_mode: String,
    /// `Some(Duration::ZERO)` disables caching; `None` means infinite process-lifetime TTL.
    pub cache_ttl: Option<Duration>,
    pub immutable_ttl: Duration,
    pub max_entries: usize,
    pub refresh_cooldown: Duration,
    pub api_version: String,
    pub timeout: Duration,
    pub max_retries: u32,
    pub allow_unsafe_endpoint: bool,
}

impl Default for AzureKeyVaultConfig {
    fn default() -> Self {
        Self {
            auth_mode: "default".to_string(),
            cache_ttl: Some(Duration::from_secs(DEFAULT_CACHE_TTL_SECS)),
            immutable_ttl: Duration::from_secs(DEFAULT_IMMUTABLE_TTL_SECS),
            max_entries: DEFAULT_CACHE_MAX_ENTRIES,
            refresh_cooldown: Duration::from_secs(DEFAULT_REFRESH_COOLDOWN_SECS),
            api_version: DEFAULT_API_VERSION.to_string(),
            timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECS),
            max_retries: DEFAULT_MAX_RETRIES,
            allow_unsafe_endpoint: false,
        }
    }
}

impl AzureKeyVaultConfig {
    /// Loads configuration from `ATLASURI_AZURE_KV_*` environment variables.
    #[must_use]
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_AUTH_MODE") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                cfg.auth_mode = trimmed.to_ascii_lowercase();
            }
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_CACHE_TTL_SECS") {
            let trimmed = v.trim().to_ascii_lowercase();
            if matches!(
                trimmed.as_str(),
                "infinite" | "infinity" | "none" | "lifetime"
            ) {
                cfg.cache_ttl = None;
            } else if let Ok(secs) = trimmed.parse::<u64>() {
                cfg.cache_ttl = Some(Duration::from_secs(secs));
            }
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_IMMUTABLE_TTL_SECS")
            && let Ok(secs) = v.trim().parse::<u64>()
        {
            cfg.immutable_ttl = Duration::from_secs(secs);
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_CACHE_MAX_ENTRIES")
            && let Ok(n) = v.trim().parse::<usize>()
        {
            cfg.max_entries = n.max(1);
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_REFRESH_COOLDOWN_SECS")
            && let Ok(secs) = v.trim().parse::<u64>()
        {
            cfg.refresh_cooldown = Duration::from_secs(secs);
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_API_VERSION") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                cfg.api_version = trimmed.to_string();
            }
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_TIMEOUT_SECS")
            && let Ok(secs) = v.trim().parse::<u64>()
        {
            cfg.timeout = Duration::from_secs(secs.max(1));
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_MAX_RETRIES")
            && let Ok(n) = v.trim().parse::<u32>()
        {
            cfg.max_retries = n;
        }
        if let Ok(v) = std::env::var("ATLASURI_AZURE_KV_ALLOW_UNSAFE_ENDPOINT") {
            let allow = matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes");
            if allow {
                warn!("ATLASURI_AZURE_KV_ALLOW_UNSAFE_ENDPOINT=true; loopback endpoints permitted");
                cfg.allow_unsafe_endpoint = true;
            }
        }
        cfg
    }
}

#[derive(Debug, Clone)]
struct CachedSecret {
    value: SecretString,
    _secret_version: Option<String>,
    _fetched_at: Instant,
    fresh_until: Option<Instant>,
    last_accessed: Instant,
    last_forced_refresh: Option<Instant>,
}

#[derive(Debug, Default)]
struct KeyVaultMetrics {
    cache_hits_fresh: AtomicU64,
    cache_hits_stale_swr: AtomicU64,
    cache_misses: AtomicU64,
    revalidations_swr: AtomicU64,
    revalidations_reactive: AtomicU64,
    revalidations_manual: AtomicU64,
    errors_auth: AtomicU64,
    errors_rbac: AtomicU64,
    errors_not_found: AtomicU64,
    errors_throttled: AtomicU64,
    errors_network: AtomicU64,
    errors_invalid_uri: AtomicU64,
    fetch_duration_sum_us: AtomicU64,
    fetch_duration_count: AtomicU64,
}

/// Non-sensitive operational snapshot returned by `/api/v1/secrets/cache/stats`.
#[derive(Debug, Clone, Serialize)]
pub struct SecretCacheStats {
    pub entries: usize,
    pub max_entries: usize,
    pub auth_mode: String,
    pub cache_ttl_secs: Option<u64>,
    pub immutable_ttl_secs: u64,
    pub refresh_cooldown_secs: u64,
    pub cache_hits_fresh: u64,
    pub cache_hits_stale_swr: u64,
    pub cache_misses: u64,
    pub revalidations_swr: u64,
    pub revalidations_reactive: u64,
    pub revalidations_manual: u64,
    pub errors_auth: u64,
    pub errors_rbac: u64,
    pub errors_not_found: u64,
    pub errors_throttled: u64,
    pub errors_network: u64,
    pub errors_invalid_uri: u64,
    pub fetch_duration_count: u64,
    pub fetch_duration_avg_ms: f64,
    pub cached_keys: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct KeyVaultSecretResponse {
    value: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    attributes: Option<KeyVaultSecretAttributes>,
}

#[derive(Debug, Deserialize)]
struct KeyVaultSecretAttributes {
    #[serde(default)]
    enabled: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct KeyVaultErrorEnvelope {
    #[serde(default)]
    error: Option<KeyVaultErrorBody>,
}

#[derive(Debug, Deserialize)]
struct KeyVaultErrorBody {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    innererror: Option<KeyVaultInnerError>,
}

#[derive(Debug, Deserialize)]
struct KeyVaultInnerError {
    #[serde(default)]
    code: Option<String>,
}

#[derive(Debug)]
enum FetchFailure {
    ExplicitRevocation(ProfileError),
    Transient(ProfileError),
}

impl FetchFailure {
    fn into_error(self) -> ProfileError {
        match self {
            Self::ExplicitRevocation(error) | Self::Transient(error) => error,
        }
    }

    fn is_explicit_revocation(&self) -> bool {
        matches!(self, Self::ExplicitRevocation(_))
    }
}

/// Azure Key Vault REST API secret resolver with hybrid TTL/SWR caching and stale-on-outage.
pub struct AzureKeyVaultSecretResolver {
    config: AzureKeyVaultConfig,
    http: reqwest::Client,
    credential: OnceLock<Arc<dyn TokenCredential>>,
    credential_init_lock: Mutex<()>,
    cache: RwLock<HashMap<String, CachedSecret>>,
    in_flight: Mutex<HashMap<String, Arc<Notify>>>,
    metrics: KeyVaultMetrics,
}

impl std::fmt::Debug for AzureKeyVaultSecretResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureKeyVaultSecretResolver")
            .field("auth_mode", &self.config.auth_mode)
            .field("cache_ttl", &self.config.cache_ttl)
            .field("max_entries", &self.config.max_entries)
            .finish()
    }
}

impl AzureKeyVaultSecretResolver {
    /// Returns the process-wide shared resolver initialized from `ATLASURI_AZURE_KV_*` env vars.
    #[must_use]
    pub fn global() -> Arc<Self> {
        static GLOBAL: OnceLock<Arc<AzureKeyVaultSecretResolver>> = OnceLock::new();
        Arc::clone(GLOBAL.get_or_init(|| Arc::new(Self::new(AzureKeyVaultConfig::from_env()))))
    }

    /// Creates a new resolver with the given configuration (credential initialized lazily on first fetch).
    #[must_use]
    pub fn new(config: AzureKeyVaultConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .user_agent(concat!("atlasuri/", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            config,
            http,
            credential: OnceLock::new(),
            credential_init_lock: Mutex::new(()),
            cache: RwLock::new(HashMap::new()),
            in_flight: Mutex::new(HashMap::new()),
            metrics: KeyVaultMetrics::default(),
        }
    }

    /// Creates a resolver with an injected `TokenCredential` (for unit/wire-level tests).
    #[must_use]
    pub fn with_credential(
        config: AzureKeyVaultConfig,
        credential: Arc<dyn TokenCredential>,
    ) -> Self {
        let resolver = Self::new(config);
        let _ = resolver.credential.set(credential);
        resolver
    }

    /// Validates an `azure-kv://` reference and returns a warm cached value without blocking.
    ///
    /// # Errors
    /// Returns [`ProfileError::SecretResolution`] when the URI is malformed or targets a disallowed host.
    pub fn resolve_sync_or_sentinel(&self, reference: &str) -> Result<String, ProfileError> {
        let parsed = match KeyVaultSecretRef::parse(reference, self.config.allow_unsafe_endpoint) {
            Ok(p) => p,
            Err(e) => {
                self.metrics
                    .errors_invalid_uri
                    .fetch_add(1, Ordering::Relaxed);
                return Err(e);
            }
        };
        if let Ok(guard) = self.cache.read()
            && let Some(entry) = guard.get(&parsed.cache_key())
        {
            return Ok(entry.value.expose_secret().to_string());
        }
        Ok(COLD_SYNC_SENTINEL.to_string())
    }

    /// Invalidates a single `azure-kv://` reference (or all entries when `reference` is `None`).
    pub fn invalidate(&self, reference: Option<&str>) -> Result<usize, ProfileError> {
        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        let evicted = match reference {
            Some(raw) => {
                let parsed = KeyVaultSecretRef::parse(raw, self.config.allow_unsafe_endpoint)?;
                usize::from(guard.remove(&parsed.cache_key()).is_some())
            }
            None => {
                let count = guard.len();
                guard.clear();
                count
            }
        };
        if evicted > 0 {
            self.metrics
                .revalidations_manual
                .fetch_add(evicted as u64, Ordering::Relaxed);
        }
        Ok(evicted)
    }

    /// Forces a reactive refresh (respecting `refresh_cooldown`) and returns the resolved secret.
    pub async fn force_refresh(self: &Arc<Self>, reference: &str) -> Result<String, ProfileError> {
        let parsed = KeyVaultSecretRef::parse(reference, self.config.allow_unsafe_endpoint)
            .inspect_err(|_| {
                self.metrics
                    .errors_invalid_uri
                    .fetch_add(1, Ordering::Relaxed);
            })?;
        let key = parsed.cache_key();
        let now = Instant::now();

        if let Ok(guard) = self.cache.read()
            && let Some(entry) = guard.get(&key)
            && let Some(last_forced) = entry.last_forced_refresh
            && now.duration_since(last_forced) < self.config.refresh_cooldown
        {
            debug!(
                vault = %parsed.vault_host,
                secret_name = %parsed.secret_name,
                "skipping reactive refresh inside cooldown window"
            );
            return Ok(entry.value.expose_secret().to_string());
        }

        self.metrics
            .revalidations_reactive
            .fetch_add(1, Ordering::Relaxed);
        match self.fetch_singleflight(&parsed, true).await {
            Ok(val) => Ok(val),
            Err(fail) => {
                if fail.is_explicit_revocation() {
                    self.evict_key(&key);
                    return Err(fail.into_error());
                }
                if let Ok(guard) = self.cache.read()
                    && let Some(entry) = guard.get(&key)
                {
                    warn!(
                        vault = %parsed.vault_host,
                        secret_name = %parsed.secret_name,
                        "Key Vault transient error during reactive refresh; serving cached value"
                    );
                    return Ok(entry.value.expose_secret().to_string());
                }
                Err(fail.into_error())
            }
        }
    }

    /// Returns non-sensitive cache statistics and cached key identifiers (never secret values).
    #[must_use]
    pub fn stats(&self) -> SecretCacheStats {
        let guard = self.cache.read().unwrap_or_else(|e| e.into_inner());
        let mut cached_keys: Vec<String> = guard.keys().cloned().collect();
        cached_keys.sort();
        let count = self.metrics.fetch_duration_count.load(Ordering::Relaxed);
        let sum_us = self.metrics.fetch_duration_sum_us.load(Ordering::Relaxed);
        let avg_ms = if count > 0 {
            (sum_us as f64 / count as f64) / 1000.0
        } else {
            0.0
        };
        SecretCacheStats {
            entries: guard.len(),
            max_entries: self.config.max_entries,
            auth_mode: self.config.auth_mode.clone(),
            cache_ttl_secs: self.config.cache_ttl.map(|d| d.as_secs()),
            immutable_ttl_secs: self.config.immutable_ttl.as_secs(),
            refresh_cooldown_secs: self.config.refresh_cooldown.as_secs(),
            cache_hits_fresh: self.metrics.cache_hits_fresh.load(Ordering::Relaxed),
            cache_hits_stale_swr: self.metrics.cache_hits_stale_swr.load(Ordering::Relaxed),
            cache_misses: self.metrics.cache_misses.load(Ordering::Relaxed),
            revalidations_swr: self.metrics.revalidations_swr.load(Ordering::Relaxed),
            revalidations_reactive: self.metrics.revalidations_reactive.load(Ordering::Relaxed),
            revalidations_manual: self.metrics.revalidations_manual.load(Ordering::Relaxed),
            errors_auth: self.metrics.errors_auth.load(Ordering::Relaxed),
            errors_rbac: self.metrics.errors_rbac.load(Ordering::Relaxed),
            errors_not_found: self.metrics.errors_not_found.load(Ordering::Relaxed),
            errors_throttled: self.metrics.errors_throttled.load(Ordering::Relaxed),
            errors_network: self.metrics.errors_network.load(Ordering::Relaxed),
            errors_invalid_uri: self.metrics.errors_invalid_uri.load(Ordering::Relaxed),
            fetch_duration_count: count,
            fetch_duration_avg_ms: avg_ms,
            cached_keys,
        }
    }

    /// Appends Prometheus text-format secret cache metrics into `out`.
    pub fn render_prometheus_metrics(&self, out: &mut String) {
        let s = self.stats();
        let _ = writeln!(
            out,
            "# HELP atlasuri_secret_cache_hits_total Secret cache hits by tier"
        );
        let _ = writeln!(out, "# TYPE atlasuri_secret_cache_hits_total counter");
        let _ = writeln!(
            out,
            "atlasuri_secret_cache_hits_total{{scheme=\"azure-kv\",tier=\"fresh\"}} {}",
            s.cache_hits_fresh
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_cache_hits_total{{scheme=\"azure-kv\",tier=\"stale_swr\"}} {}",
            s.cache_hits_stale_swr
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_secret_cache_misses_total Secret cache cold misses"
        );
        let _ = writeln!(out, "# TYPE atlasuri_secret_cache_misses_total counter");
        let _ = writeln!(
            out,
            "atlasuri_secret_cache_misses_total{{scheme=\"azure-kv\"}} {}",
            s.cache_misses
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_secret_revalidations_total Secret cache revalidations by reason"
        );
        let _ = writeln!(out, "# TYPE atlasuri_secret_revalidations_total counter");
        let _ = writeln!(
            out,
            "atlasuri_secret_revalidations_total{{scheme=\"azure-kv\",reason=\"swr_background\"}} {}",
            s.revalidations_swr
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_revalidations_total{{scheme=\"azure-kv\",reason=\"reactive_rotation\"}} {}",
            s.revalidations_reactive
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_revalidations_total{{scheme=\"azure-kv\",reason=\"manual\"}} {}",
            s.revalidations_manual
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_secret_fetch_errors_total Secret fetch errors by kind"
        );
        let _ = writeln!(out, "# TYPE atlasuri_secret_fetch_errors_total counter");
        let _ = writeln!(
            out,
            "atlasuri_secret_fetch_errors_total{{scheme=\"azure-kv\",kind=\"auth\"}} {}",
            s.errors_auth
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_fetch_errors_total{{scheme=\"azure-kv\",kind=\"rbac\"}} {}",
            s.errors_rbac
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_fetch_errors_total{{scheme=\"azure-kv\",kind=\"not_found\"}} {}",
            s.errors_not_found
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_fetch_errors_total{{scheme=\"azure-kv\",kind=\"throttled\"}} {}",
            s.errors_throttled
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_fetch_errors_total{{scheme=\"azure-kv\",kind=\"network\"}} {}",
            s.errors_network
        );
        let _ = writeln!(
            out,
            "atlasuri_secret_fetch_errors_total{{scheme=\"azure-kv\",kind=\"invalid_uri\"}} {}",
            s.errors_invalid_uri
        );
        let _ = writeln!(
            out,
            "# HELP atlasuri_secret_cache_entries Current number of cached secrets"
        );
        let _ = writeln!(out, "# TYPE atlasuri_secret_cache_entries gauge");
        let _ = writeln!(
            out,
            "atlasuri_secret_cache_entries{{scheme=\"azure-kv\"}} {}",
            s.entries
        );
    }

    async fn resolve_internal(self: &Arc<Self>, reference: &str) -> Result<String, ProfileError> {
        let parsed = KeyVaultSecretRef::parse(reference, self.config.allow_unsafe_endpoint)
            .inspect_err(|_| {
                self.metrics
                    .errors_invalid_uri
                    .fetch_add(1, Ordering::Relaxed);
            })?;
        let key = parsed.cache_key();
        let caching_disabled = self.config.cache_ttl == Some(Duration::ZERO);

        if !caching_disabled {
            let hit = {
                let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
                guard.get_mut(&key).map(|entry| {
                    let now = Instant::now();
                    entry.last_accessed = now;
                    let is_fresh = entry.fresh_until.is_none_or(|fu| now < fu);
                    (entry.value.expose_secret().to_string(), is_fresh)
                })
            };

            if let Some((val, is_fresh)) = hit {
                if is_fresh {
                    self.metrics
                        .cache_hits_fresh
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(val);
                }
                self.metrics
                    .cache_hits_stale_swr
                    .fetch_add(1, Ordering::Relaxed);
                self.spawn_background_refresh(parsed);
                return Ok(val);
            }
        }

        self.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
        self.fetch_singleflight(&parsed, false)
            .await
            .map_err(FetchFailure::into_error)
    }

    fn spawn_background_refresh(self: &Arc<Self>, parsed: KeyVaultSecretRef) {
        let resolver = Arc::clone(self);
        tokio::spawn(async move {
            let key = parsed.cache_key();
            let acquired = {
                let mut inflight = resolver.in_flight.lock().await;
                if inflight.contains_key(&key) {
                    None
                } else {
                    let notify = Arc::new(Notify::new());
                    inflight.insert(key.clone(), Arc::clone(&notify));
                    Some(notify)
                }
            };
            let Some(notify) = acquired else {
                return;
            };

            resolver
                .metrics
                .revalidations_swr
                .fetch_add(1, Ordering::Relaxed);
            match resolver.fetch_with_retries(&parsed).await {
                Ok((val, version)) => resolver.store_cached(&parsed, val, version, false),
                Err(fail) if fail.is_explicit_revocation() => {
                    warn!(
                        vault = %parsed.vault_host,
                        secret_name = %parsed.secret_name,
                        "Key Vault secret revoked/deleted during background refresh; evicting cache entry"
                    );
                    resolver.evict_key(&key);
                }
                Err(fail) => {
                    warn!(
                        vault = %parsed.vault_host,
                        secret_name = %parsed.secret_name,
                        error = %fail.into_error(),
                        "Key Vault outage during background refresh; keeping cached value"
                    );
                }
            }

            let mut inflight = resolver.in_flight.lock().await;
            inflight.remove(&key);
            notify.notify_waiters();
        });
    }

    async fn fetch_singleflight(
        &self,
        parsed: &KeyVaultSecretRef,
        is_forced: bool,
    ) -> Result<String, FetchFailure> {
        let key = parsed.cache_key();
        let (is_leader, notify) = {
            let mut inflight = self.in_flight.lock().await;
            if let Some(existing) = inflight.get(&key) {
                (false, Arc::clone(existing))
            } else {
                let n = Arc::new(Notify::new());
                inflight.insert(key.clone(), Arc::clone(&n));
                (true, n)
            }
        };

        if !is_leader {
            notify.notified().await;
            if let Ok(guard) = self.cache.read()
                && let Some(entry) = guard.get(&key)
            {
                return Ok(entry.value.expose_secret().to_string());
            }
            // Leader failed; retry once directly without recursion.
            let (val, ver) = self.fetch_with_retries(parsed).await?;
            self.store_cached(parsed, val.clone(), ver, is_forced);
            return Ok(val);
        }

        let res = self.fetch_with_retries(parsed).await;
        if let Ok((ref val, ref ver)) = res {
            self.store_cached(parsed, val.clone(), ver.clone(), is_forced);
        }

        {
            let mut inflight = self.in_flight.lock().await;
            inflight.remove(&key);
        }
        notify.notify_waiters();

        res.map(|(v, _)| v)
    }

    fn store_cached(
        &self,
        parsed: &KeyVaultSecretRef,
        value: String,
        version: Option<String>,
        is_forced: bool,
    ) {
        if self.config.cache_ttl == Some(Duration::ZERO) {
            return;
        }
        let now = Instant::now();
        let fresh_until = if parsed.version.is_some() {
            Some(now + self.config.immutable_ttl)
        } else {
            self.config.cache_ttl.map(|ttl| now + ttl)
        };
        let key = parsed.cache_key();
        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        if !guard.contains_key(&key)
            && guard.len() >= self.config.max_entries
            && let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, v)| v.last_accessed)
                .map(|(k, _)| k.clone())
        {
            guard.remove(&oldest_key);
        }
        guard.insert(
            key,
            CachedSecret {
                value: SecretString::new(value),
                _secret_version: version,
                _fetched_at: now,
                fresh_until,
                last_accessed: now,
                last_forced_refresh: if is_forced { Some(now) } else { None },
            },
        );
    }

    fn evict_key(&self, key: &str) {
        let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
        guard.remove(key);
    }

    async fn get_credential(&self) -> Result<Arc<dyn TokenCredential>, FetchFailure> {
        if let Some(c) = self.credential.get() {
            return Ok(Arc::clone(c));
        }
        let _guard = self.credential_init_lock.lock().await;
        if let Some(c) = self.credential.get() {
            return Ok(Arc::clone(c));
        }
        let cred = build_azure_keyvault_credential(&self.config.auth_mode).map_err(|e| {
            self.metrics.errors_auth.fetch_add(1, Ordering::Relaxed);
            FetchFailure::ExplicitRevocation(ProfileError::SecretResolution(format!(
                "failed to initialize Azure Entra credential (mode '{}'): {e}",
                self.config.auth_mode
            )))
        })?;
        let _ = self.credential.set(Arc::clone(&cred));
        Ok(cred)
    }

    async fn fetch_with_retries(
        &self,
        parsed: &KeyVaultSecretRef,
    ) -> Result<(String, Option<String>), FetchFailure> {
        let credential = self.get_credential().await?;
        let token_res = credential
            .get_token(&[parsed.scope.as_str()], None)
            .await
            .map_err(|_| {
                self.metrics.errors_auth.fetch_add(1, Ordering::Relaxed);
                FetchFailure::ExplicitRevocation(ProfileError::SecretResolution(format!(
                    "Azure Entra token acquisition failed for vault '{}' (mode '{}'); check identity configuration and RBAC",
                    parsed.vault_host, self.config.auth_mode
                )))
            })?;
        let bearer = token_res.token.secret().to_string();
        let url = parsed.api_url(&self.config.api_version);
        let max_attempts = self.config.max_retries.saturating_add(1);

        for attempt in 0..max_attempts {
            let started = Instant::now();
            let send_res = self
                .http
                .get(&url)
                .bearer_auth(&bearer)
                .header(reqwest::header::ACCEPT, "application/json")
                .send()
                .await;
            let elapsed_us = started.elapsed().as_micros() as u64;
            self.metrics
                .fetch_duration_sum_us
                .fetch_add(elapsed_us, Ordering::Relaxed);
            self.metrics
                .fetch_duration_count
                .fetch_add(1, Ordering::Relaxed);

            match send_res {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        let body = resp.json::<KeyVaultSecretResponse>().await.map_err(|e| {
                            self.metrics.errors_network.fetch_add(1, Ordering::Relaxed);
                            FetchFailure::Transient(ProfileError::SecretResolution(format!(
                                "invalid Key Vault JSON response for '{}/{}': {e}",
                                parsed.vault_host, parsed.secret_name
                            )))
                        })?;
                        if body.attributes.and_then(|a| a.enabled) == Some(false) {
                            self.metrics.errors_rbac.fetch_add(1, Ordering::Relaxed);
                            return Err(FetchFailure::ExplicitRevocation(
                                ProfileError::SecretResolution(format!(
                                    "Azure Key Vault secret '{}' in '{}' is disabled",
                                    parsed.secret_name, parsed.vault_host
                                )),
                            ));
                        }
                        let ver = body
                            .id
                            .as_deref()
                            .and_then(|id| id.rsplit('/').next())
                            .map(ToString::to_string);
                        info!(
                            vault = %parsed.vault_host,
                            secret_name = %parsed.secret_name,
                            version_pinned = parsed.version.is_some(),
                            http_status = status.as_u16(),
                            elapsed_ms = elapsed_us as f64 / 1000.0,
                            "resolved secret from Azure Key Vault"
                        );
                        return Ok((body.value, ver));
                    }

                    let code = status.as_u16();
                    if code == 429 || (500..=599).contains(&code) {
                        if code == 429 {
                            self.metrics
                                .errors_throttled
                                .fetch_add(1, Ordering::Relaxed);
                        } else {
                            self.metrics.errors_network.fetch_add(1, Ordering::Relaxed);
                        }
                        let retry_after = resp
                            .headers()
                            .get(reqwest::header::RETRY_AFTER)
                            .and_then(|h| h.to_str().ok())
                            .and_then(|s| s.trim().parse::<u64>().ok())
                            .map(|s| Duration::from_secs(s.min(30)));
                        if attempt + 1 < max_attempts {
                            let delay = retry_after.unwrap_or_else(|| backoff_delay(attempt));
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                        return Err(FetchFailure::Transient(ProfileError::SecretResolution(
                            format!(
                                "Azure Key Vault '{}/{}' returned HTTP {code} after {max_attempts} attempt(s)",
                                parsed.vault_host, parsed.secret_name
                            ),
                        )));
                    }

                    let err_body = resp.text().await.unwrap_or_default();
                    return Err(self.map_non_retryable_status(parsed, code, &err_body));
                }
                Err(e) => {
                    self.metrics.errors_network.fetch_add(1, Ordering::Relaxed);
                    if attempt + 1 < max_attempts {
                        tokio::time::sleep(backoff_delay(attempt)).await;
                        continue;
                    }
                    return Err(FetchFailure::Transient(ProfileError::SecretResolution(
                        format!(
                            "Azure Key Vault request failed for '{}/{}': {e}",
                            parsed.vault_host, parsed.secret_name
                        ),
                    )));
                }
            }
        }

        unreachable!("retry loop always returns on final attempt")
    }

    fn map_non_retryable_status(
        &self,
        parsed: &KeyVaultSecretRef,
        code: u16,
        err_body: &str,
    ) -> FetchFailure {
        let azure_code = serde_json::from_str::<KeyVaultErrorEnvelope>(err_body)
            .ok()
            .and_then(|env| env.error)
            .and_then(|b| b.innererror.and_then(|i| i.code).or(b.code));

        match code {
            401 => {
                self.metrics.errors_auth.fetch_add(1, Ordering::Relaxed);
                FetchFailure::ExplicitRevocation(ProfileError::SecretResolution(format!(
                    "Azure Key Vault '{}/{}' returned 401 Unauthorized (check Entra ID token/mode '{}')",
                    parsed.vault_host, parsed.secret_name, self.config.auth_mode
                )))
            }
            403 => {
                self.metrics.errors_rbac.fetch_add(1, Ordering::Relaxed);
                let hint = match azure_code.as_deref() {
                    Some("ForbiddenByFirewall") => {
                        "blocked by Key Vault firewall or private endpoint rules"
                    }
                    Some("SecretDisabled") => "secret is disabled in Key Vault",
                    _ => "missing 'Key Vault Secrets User' RBAC role or access policy",
                };
                FetchFailure::ExplicitRevocation(ProfileError::SecretResolution(format!(
                    "Azure Key Vault '{}/{}' returned 403 Forbidden: {hint}",
                    parsed.vault_host, parsed.secret_name
                )))
            }
            404 => {
                self.metrics
                    .errors_not_found
                    .fetch_add(1, Ordering::Relaxed);
                FetchFailure::ExplicitRevocation(ProfileError::SecretResolution(format!(
                    "Azure Key Vault secret '{}' not found in '{}' (or soft-deleted)",
                    parsed.secret_name, parsed.vault_host
                )))
            }
            _ => {
                self.metrics
                    .errors_invalid_uri
                    .fetch_add(1, Ordering::Relaxed);
                FetchFailure::ExplicitRevocation(ProfileError::SecretResolution(format!(
                    "Azure Key Vault '{}/{}' returned HTTP {code}",
                    parsed.vault_host, parsed.secret_name
                )))
            }
        }
    }
}

fn backoff_delay(attempt: u32) -> Duration {
    let base_ms = 200u64.saturating_mul(1u64 << attempt.min(5));
    let jitter_ms = rand::rng().random_range(0..=base_ms / 2);
    Duration::from_millis(base_ms + jitter_ms)
}

#[async_trait]
impl SecretResolver for AzureKeyVaultSecretResolver {
    fn scheme(&self) -> &str {
        "azure-kv"
    }

    async fn resolve(&self, reference: &str) -> Result<String, ProfileError> {
        let parsed = KeyVaultSecretRef::parse(reference, self.config.allow_unsafe_endpoint)
            .inspect_err(|_| {
                self.metrics
                    .errors_invalid_uri
                    .fetch_add(1, Ordering::Relaxed);
            })?;
        let key = parsed.cache_key();
        let caching_disabled = self.config.cache_ttl == Some(Duration::ZERO);
        if !caching_disabled {
            let hit = {
                let mut guard = self.cache.write().unwrap_or_else(|e| e.into_inner());
                guard.get_mut(&key).map(|entry| {
                    let now = Instant::now();
                    entry.last_accessed = now;
                    let is_fresh = entry.fresh_until.is_none_or(|fu| now < fu);
                    (entry.value.expose_secret().to_string(), is_fresh)
                })
            };
            if let Some((val, is_fresh)) = hit {
                if is_fresh {
                    self.metrics
                        .cache_hits_fresh
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(val);
                }
                self.metrics
                    .cache_hits_stale_swr
                    .fetch_add(1, Ordering::Relaxed);
                // When invoked via Arc<dyn SecretResolver>, perform a stale-on-outage refresh inline
                // if this is not called through `force_refresh`/`resolve_internal`.
                match self.fetch_singleflight(&parsed, false).await {
                    Ok(fresh) => {
                        self.metrics
                            .revalidations_swr
                            .fetch_add(1, Ordering::Relaxed);
                        return Ok(fresh);
                    }
                    Err(fail) if fail.is_explicit_revocation() => {
                        self.evict_key(&key);
                        return Err(fail.into_error());
                    }
                    Err(fail) => {
                        warn!(
                            vault = %parsed.vault_host,
                            secret_name = %parsed.secret_name,
                            error = %fail.into_error(),
                            "Key Vault outage during refresh; serving stale cached value"
                        );
                        return Ok(val);
                    }
                }
            }
        }
        self.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
        self.fetch_singleflight(&parsed, false)
            .await
            .map_err(FetchFailure::into_error)
    }

    fn resolve_sync(&self, reference: &str) -> Result<Option<String>, ProfileError> {
        let val = self.resolve_sync_or_sentinel(reference)?;
        Ok(Some(val))
    }

    fn invalidate(&self, reference: Option<&str>) -> Result<usize, ProfileError> {
        AzureKeyVaultSecretResolver::invalidate(self, reference)
    }
}

/// Convenience helper for background SWR refresh when callers hold `Arc<AzureKeyVaultSecretResolver>`.
pub async fn resolve_arc(
    resolver: &Arc<AzureKeyVaultSecretResolver>,
    reference: &str,
) -> Result<String, ProfileError> {
    resolver.resolve_internal(reference).await
}

#[cfg(test)]
#[path = "keyvault_tests.rs"]
mod tests;
