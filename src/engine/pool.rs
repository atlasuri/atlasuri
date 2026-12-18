use crate::dsl::dsl_parser::Step;
use crate::engine::config::parse_duration;
use crate::engine::context::{ResettableCookieJar, TaskLocalCookieStore, proxy_env_fingerprint};
use crate::profiles::{
    AuthProfile, CompositeSecretResolver, ConnectionProfile, HttpCookieMode, OAuthTokenCache,
    PoolConfig, ProfileError, ProfileRegistry, ResolvedVariables, StoredProfile, TlsProfile,
    TokenCacheKey, build_reqwest_client_with_cookie_store, build_reqwest_client_with_tls,
};
use anyhow::{Result, anyhow};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use simple_ldap::LdapConfig;
use simple_ldap::ldap3::LdapConnSettings;
use simple_ldap::pool::{Pool as LdapPool, build_connection_pool};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

/// Lifetime scope of protocol pools managed by [`PoolManager`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolScope {
    /// Shared across all VUs within a single run; torn down when the run finishes.
    PerRun,
    /// Shared across runs on a long-lived server, invalidated automatically via `profile_version`.
    PerServer,
}

/// Plan-level profile defaults captured during compilation.
#[derive(Debug, Clone, Default)]
pub struct PlanProfileDefaults {
    pub env: String,
    pub connection: Option<String>,
    pub auth_profile: Option<String>,
    pub tls_profile: Option<String>,
    pub isolated_client: bool,
}

/// Resolved auth source (named profile or inline on a connection).
#[derive(Debug, Clone)]
pub enum ResolvedAuthSource {
    Profile(StoredProfile<AuthProfile>),
    Inline {
        env: String,
        key: String,
        version: u64,
        auth: AuthProfile,
    },
}

impl ResolvedAuthSource {
    /// Returns the underlying [`AuthProfile`] specification.
    #[must_use]
    pub fn spec(&self) -> &AuthProfile {
        match self {
            Self::Profile(stored) => &stored.spec,
            Self::Inline { auth, .. } => auth,
        }
    }

    /// Returns the cache key used for OAuth2 / token_endpoint single-flight caching.
    #[must_use]
    pub fn token_cache_key(&self) -> TokenCacheKey {
        match self {
            Self::Profile(stored) => TokenCacheKey {
                env: stored.env.clone(),
                profile_key: format!("profile:{}", stored.name),
                version: stored.version,
            },
            Self::Inline {
                env, key, version, ..
            } => TokenCacheKey {
                env: env.clone(),
                profile_key: key.clone(),
                version: *version,
            },
        }
    }
}

/// Effective profile resolution for a single step following override precedence:
/// `Step inline > Step profile ref > Connection inline/ref > Plan config default`.
#[derive(Debug, Clone)]
pub struct ResolvedEffectiveProfiles {
    pub env: String,
    pub connection: Option<StoredProfile<ConnectionProfile>>,
    pub auth: Option<ResolvedAuthSource>,
    pub tls: Option<StoredProfile<TlsProfile>>,
}

/// Resolved HTTP authentication directive ready to apply onto an outgoing `reqwest::RequestBuilder`.
#[derive(Clone)]
pub enum ResolvedHttpAuth {
    Header {
        name: String,
        value: String,
        raw_token: Option<String>,
        is_dynamic: bool,
        retry_on_401: bool,
    },
    QueryParam {
        name: String,
        value: String,
    },
}

impl std::fmt::Debug for ResolvedHttpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Header {
                name,
                is_dynamic,
                retry_on_401,
                ..
            } => f
                .debug_struct("Header")
                .field("name", name)
                .field("value", &"[REDACTED]")
                .field("is_dynamic", is_dynamic)
                .field("retry_on_401", retry_on_401)
                .finish(),
            Self::QueryParam { name, .. } => f
                .debug_struct("QueryParam")
                .field("name", name)
                .field("value", &"[REDACTED]")
                .finish(),
        }
    }
}

type SlotMap<V> = RwLock<HashMap<String, Arc<Mutex<Option<V>>>>>;

/// Returns true if `raw` looks like a profile identifier rather than an inline URI/host:port/template.
#[must_use]
pub fn looks_like_profile_name(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty()
        && !trimmed.contains("://")
        && !trimmed.contains(':')
        && !trimmed.contains("${")
        && !trimmed.contains('/')
}

/// Worker-shared protocol pool manager and single-flight OAuth2 token orchestrator.
pub struct PoolManager {
    pub scope: PoolScope,
    pub env: String,
    pub registry: Arc<ProfileRegistry>,
    pub resolved_variables: Arc<ResolvedVariables>,
    pub strict_variables: bool,
    pub resolver: Arc<CompositeSecretResolver>,
    pub oauth_cache: Arc<OAuthTokenCache>,
    http_semaphores: RwLock<HashMap<String, Arc<Semaphore>>>,
    http_clients: SlotMap<reqwest::Client>,
    postgres_pools: SlotMap<sqlx::PgPool>,
    grpc_channels: SlotMap<GrpcChannelRing>,
    ldap_pools: SlotMap<LdapPool>,
    kafka_clients: SlotMap<Arc<super::kafka_client::KafkaClient>>,
    cassandra_sessions: SlotMap<Arc<scylla::Session>>,
}

impl std::fmt::Debug for PoolManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolManager")
            .field("scope", &self.scope)
            .field("env", &self.env)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct GrpcChannelRing {
    channels: Vec<tonic::transport::Channel>,
    next: AtomicUsize,
}

impl GrpcChannelRing {
    fn pick(&self) -> tonic::transport::Channel {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.channels.len();
        self.channels[idx].clone()
    }
}

fn slot_for<V>(map: &SlotMap<V>, key: &str) -> Arc<Mutex<Option<V>>> {
    if let Ok(guard) = map.read()
        && let Some(slot) = guard.get(key)
    {
        return Arc::clone(slot);
    }
    let mut guard = map.write().unwrap_or_else(|e| e.into_inner());
    Arc::clone(
        guard
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(None))),
    )
}

impl PoolManager {
    /// Creates a new `PoolManager` scoped to `scope` and environment `env`.
    #[must_use]
    pub fn new(scope: PoolScope, env: String, registry: Arc<ProfileRegistry>) -> Self {
        Self {
            scope,
            env,
            registry,
            resolved_variables: Arc::new(ResolvedVariables::default()),
            strict_variables: false,
            resolver: Arc::new(CompositeSecretResolver::with_defaults()),
            oauth_cache: Arc::new(OAuthTokenCache::new()),
            http_semaphores: RwLock::new(HashMap::new()),
            http_clients: RwLock::new(HashMap::new()),
            postgres_pools: RwLock::new(HashMap::new()),
            grpc_channels: RwLock::new(HashMap::new()),
            ldap_pools: RwLock::new(HashMap::new()),
            kafka_clients: RwLock::new(HashMap::new()),
            cassandra_sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Attaches resolved global variables used for cross-profile `{{var}}` interpolation.
    #[must_use]
    pub fn with_resolved_variables(
        mut self,
        resolved_variables: Arc<ResolvedVariables>,
        strict_variables: bool,
    ) -> Self {
        self.resolved_variables = resolved_variables;
        self.strict_variables = strict_variables;
        self
    }

    /// Resolves effective connection, auth, and TLS profiles for a step.
    pub fn resolve_step_profiles(
        &self,
        step: &Step,
        defaults: &PlanProfileDefaults,
    ) -> Result<ResolvedEffectiveProfiles, ProfileError> {
        self.resolve_profiles(
            step.connection.as_deref(),
            step.auth_profile.as_deref(),
            step.tls_profile.as_deref(),
            defaults,
        )
    }

    pub(crate) fn resolve_profiles(
        &self,
        connection_name: Option<&str>,
        auth_name: Option<&str>,
        tls_name: Option<&str>,
        defaults: &PlanProfileDefaults,
    ) -> Result<ResolvedEffectiveProfiles, ProfileError> {
        let env = if defaults.env.trim().is_empty() {
            self.env.as_str()
        } else {
            defaults.env.as_str()
        };
        let vars_ref = Some(self.resolved_variables.as_ref());

        let connection = if let Some(conn_raw) = connection_name {
            if let Some(found) = self.registry.resolve_connection_with_vars(
                env,
                conn_raw,
                vars_ref,
                self.strict_variables,
            )? {
                Some(found)
            } else if looks_like_profile_name(conn_raw) {
                return Err(ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "connections".to_string(),
                    name: conn_raw.to_string(),
                });
            } else {
                None
            }
        } else if let Some(default_conn) = defaults.connection.as_deref() {
            let found = self
                .registry
                .resolve_connection_with_vars(env, default_conn, vars_ref, self.strict_variables)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "connections".to_string(),
                    name: default_conn.to_string(),
                })?;
            Some(found)
        } else {
            None
        };

        let auth = if let Some(auth_name) = auth_name {
            let found = self
                .registry
                .resolve_auth_with_vars(env, auth_name, vars_ref, self.strict_variables)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "auth".to_string(),
                    name: auth_name.to_string(),
                })?;
            Some(ResolvedAuthSource::Profile(found))
        } else if let Some(conn) = &connection
            && let Some(inline_auth) = &conn.spec.auth
        {
            Some(ResolvedAuthSource::Inline {
                env: conn.env.clone(),
                key: format!("conn:{}", conn.name),
                version: conn.version,
                auth: inline_auth.clone(),
            })
        } else if let Some(conn) = &connection
            && let Some(conn_auth_name) = conn.spec.auth_profile.as_deref()
        {
            let found = self
                .registry
                .resolve_auth_with_vars(env, conn_auth_name, vars_ref, self.strict_variables)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "auth".to_string(),
                    name: conn_auth_name.to_string(),
                })?;
            Some(ResolvedAuthSource::Profile(found))
        } else if let Some(default_auth) = defaults.auth_profile.as_deref() {
            let found = self
                .registry
                .resolve_auth_with_vars(env, default_auth, vars_ref, self.strict_variables)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "auth".to_string(),
                    name: default_auth.to_string(),
                })?;
            Some(ResolvedAuthSource::Profile(found))
        } else {
            None
        };

        let tls = if let Some(tls_name) = tls_name {
            let found = self.registry.resolve_tls(env, tls_name)?.ok_or_else(|| {
                ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "tls".to_string(),
                    name: tls_name.to_string(),
                }
            })?;
            Some(found)
        } else if let Some(conn) = &connection
            && let Some(inline_tls) = &conn.spec.tls
        {
            Some(StoredProfile {
                name: format!("conn:{}", conn.name),
                env: conn.env.clone(),
                version: conn.version,
                updated_at: conn.updated_at,
                spec: inline_tls.clone(),
            })
        } else if let Some(conn) = &connection
            && let Some(conn_tls_name) = conn.spec.tls_profile.as_deref()
        {
            let found = self
                .registry
                .resolve_tls(env, conn_tls_name)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "tls".to_string(),
                    name: conn_tls_name.to_string(),
                })?;
            Some(found)
        } else if let Some(default_tls) = defaults.tls_profile.as_deref() {
            let found = self
                .registry
                .resolve_tls(env, default_tls)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "tls".to_string(),
                    name: default_tls.to_string(),
                })?;
            Some(found)
        } else {
            None
        };

        Ok(ResolvedEffectiveProfiles {
            env: env.to_string(),
            connection,
            auth,
            tls,
        })
    }

    /// Acquires an optional HTTP concurrency permit honoring `connection.pool.max_connections` and `acquire_timeout`.
    pub async fn acquire_http_permit(
        &self,
        conn: Option<&StoredProfile<ConnectionProfile>>,
    ) -> Result<Option<OwnedSemaphorePermit>> {
        let Some(conn_prof) = conn else {
            return Ok(None);
        };
        let Some(pool) = &conn_prof.spec.pool else {
            return Ok(None);
        };
        let Some(max_conns) = pool.max_connections else {
            return Ok(None);
        };
        let key = format!("{}:{}:{}", conn_prof.env, conn_prof.name, conn_prof.version);
        let sem = {
            let read_guard = self
                .http_semaphores
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(s) = read_guard.get(&key) {
                Arc::clone(s)
            } else {
                drop(read_guard);
                let mut write_guard = self
                    .http_semaphores
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                Arc::clone(
                    write_guard
                        .entry(key)
                        .or_insert_with(|| Arc::new(Semaphore::new(max_conns.max(1) as usize))),
                )
            }
        };

        let acquire_timeout = pool
            .acquire_timeout
            .as_deref()
            .and_then(parse_duration)
            .unwrap_or_else(|| Duration::from_secs(30));

        let permit = tokio::time::timeout(acquire_timeout, sem.acquire_owned())
            .await
            .map_err(|_| {
                anyhow!(
                    "timed out waiting for HTTP pool slot on connection '{}' (max_connections={})",
                    conn_prof.name,
                    max_conns
                )
            })?
            .map_err(|_| anyhow!("HTTP connection semaphore closed"))?;
        Ok(Some(permit))
    }

    /// Returns the number of cached worker-shared `reqwest::Client` instances currently held.
    #[must_use]
    pub fn shared_http_client_count(&self) -> usize {
        self.http_clients.read().map(|g| g.len()).unwrap_or(0)
    }

    /// Returns a worker-shared `reqwest::Client` keyed by TLS, pool, timeout, cookie mode, and proxy env.
    ///
    /// When `cookie_mode == HttpCookieMode::PerVu`, the shared client delegates cookies to
    /// [`TaskLocalCookieStore`] so connection pools are shared across VUs while cookies remain isolated.
    pub async fn get_shared_http_client(
        &self,
        tls: Option<&StoredProfile<TlsProfile>>,
        pool: Option<&PoolConfig>,
        timeout: Option<Duration>,
        cookie_mode: HttpCookieMode,
    ) -> Result<reqwest::Client> {
        let key = http_client_cache_key(tls, pool, timeout, cookie_mode);
        let slot = slot_for(&self.http_clients, &key);
        let mut guard = slot.lock().await;
        if let Some(client) = guard.as_ref() {
            return Ok(client.clone());
        }
        let tls_mat = match tls {
            Some(t) => Some(t.spec.load_resolved_material(&self.resolver).await?),
            None => None,
        };
        let max_idle = pool.and_then(|p| p.max_idle_per_host);
        let client = match cookie_mode {
            HttpCookieMode::PerVu => build_reqwest_client_with_cookie_store(
                Some(Arc::new(TaskLocalCookieStore)),
                tls_mat.as_ref(),
                max_idle,
                timeout,
            )?,
            HttpCookieMode::None => build_reqwest_client_with_cookie_store::<TaskLocalCookieStore>(
                None,
                tls_mat.as_ref(),
                max_idle,
                timeout,
            )?,
        };
        *guard = Some(client.clone());
        Ok(client)
    }

    /// Builds an isolated per-VU `reqwest::Client` with optional `ResettableCookieJar` and TLS profile.
    pub async fn build_per_vu_http_client(
        &self,
        jar: Arc<ResettableCookieJar>,
        tls: Option<&StoredProfile<TlsProfile>>,
        pool: Option<&PoolConfig>,
        timeout: Option<Duration>,
    ) -> Result<reqwest::Client> {
        self.build_isolated_http_client(Some(jar), tls, pool, timeout)
            .await
    }

    /// Builds an isolated per-VU `reqwest::Client` with an optional cookie jar (`None` disables cookies).
    pub async fn build_isolated_http_client(
        &self,
        jar: Option<Arc<ResettableCookieJar>>,
        tls: Option<&StoredProfile<TlsProfile>>,
        pool: Option<&PoolConfig>,
        timeout: Option<Duration>,
    ) -> Result<reqwest::Client> {
        let tls_mat = match tls {
            Some(t) => Some(t.spec.load_resolved_material(&self.resolver).await?),
            None => None,
        };
        let max_idle = pool.and_then(|p| p.max_idle_per_host);
        Ok(build_reqwest_client_with_tls(
            jar,
            tls_mat.as_ref(),
            max_idle,
            timeout,
        )?)
    }

    /// Resolves HTTP auth (static or single-flight cached dynamic token) into a header or query param.
    pub async fn resolve_http_auth(
        &self,
        auth: &ResolvedAuthSource,
        env: &str,
    ) -> Result<ResolvedHttpAuth> {
        match auth.spec() {
            AuthProfile::Bearer { token } => {
                let resolved = self.resolver.resolve_str(token).await?;
                Ok(ResolvedHttpAuth::Header {
                    name: "Authorization".to_string(),
                    value: format!("Bearer {resolved}"),
                    raw_token: None,
                    is_dynamic: false,
                    retry_on_401: false,
                })
            }
            AuthProfile::Basic { username, password }
            | AuthProfile::Credentials { username, password } => {
                let user = self.resolver.resolve_str(username).await?;
                let pass = self.resolver.resolve_str(password).await?;
                let encoded = BASE64_STD.encode(format!("{user}:{pass}"));
                Ok(ResolvedHttpAuth::Header {
                    name: "Authorization".to_string(),
                    value: format!("Basic {encoded}"),
                    raw_token: None,
                    is_dynamic: false,
                    retry_on_401: false,
                })
            }
            AuthProfile::ApiKey {
                key,
                header,
                query_param,
                prefix,
            } => {
                let resolved = self.resolver.resolve_str(key).await?;
                if let Some(hdr) = header.as_deref().filter(|s| !s.trim().is_empty()) {
                    let val = match prefix.as_deref().filter(|s| !s.trim().is_empty()) {
                        Some(p) => format!("{p} {resolved}"),
                        None => resolved,
                    };
                    Ok(ResolvedHttpAuth::Header {
                        name: hdr.trim().to_string(),
                        value: val,
                        raw_token: None,
                        is_dynamic: false,
                        retry_on_401: false,
                    })
                } else if let Some(qp) = query_param.as_deref().filter(|s| !s.trim().is_empty()) {
                    Ok(ResolvedHttpAuth::QueryParam {
                        name: qp.trim().to_string(),
                        value: resolved,
                    })
                } else {
                    Err(anyhow!(
                        "api_key auth profile requires either 'header' or 'query_param'"
                    ))
                }
            }
            AuthProfile::Oauth2ClientCredentials { retry_on_401, .. }
            | AuthProfile::TokenEndpoint { retry_on_401, .. } => {
                let key = auth.token_cache_key();
                let (prefix, token) = self
                    .oauth_cache
                    .get_token(&key, auth.spec(), env, &self.registry, &self.resolver)
                    .await?;
                Ok(ResolvedHttpAuth::Header {
                    name: "Authorization".to_string(),
                    value: format!("{prefix} {token}"),
                    raw_token: Some(token),
                    is_dynamic: true,
                    retry_on_401: retry_on_401.unwrap_or(true),
                })
            }
        }
    }

    /// Forces a single-flight token refresh after an HTTP 401 response.
    pub async fn refresh_http_auth(
        &self,
        auth: &ResolvedAuthSource,
        failed_token: &str,
        env: &str,
    ) -> Result<ResolvedHttpAuth> {
        let key = auth.token_cache_key();
        let (prefix, token) = self
            .oauth_cache
            .force_refresh(
                &key,
                failed_token,
                auth.spec(),
                env,
                &self.registry,
                &self.resolver,
            )
            .await?;
        Ok(ResolvedHttpAuth::Header {
            name: "Authorization".to_string(),
            value: format!("{prefix} {token}"),
            raw_token: Some(token),
            is_dynamic: true,
            retry_on_401: false,
        })
    }

    /// Resolves gRPC metadata auth header if an auth profile is attached.
    pub async fn resolve_grpc_auth_header(
        &self,
        auth: &ResolvedAuthSource,
        env: &str,
    ) -> Result<(String, String)> {
        match self.resolve_http_auth(auth, env).await? {
            ResolvedHttpAuth::Header { name, value, .. } => Ok((name.to_ascii_lowercase(), value)),
            ResolvedHttpAuth::QueryParam { name, value } => Ok((name.to_ascii_lowercase(), value)),
        }
    }

    /// Acquires a worker-shared multiplexed HTTP/2 gRPC channel (round-robin over `pool.channels`).
    pub async fn get_grpc_channel(
        &self,
        endpoint: &str,
        tls_profile: Option<&StoredProfile<TlsProfile>>,
        inline_tls: Option<&crate::dsl::dsl_parser::GrpcTlsConfig>,
        pool: Option<&PoolConfig>,
    ) -> Result<tonic::transport::Channel> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let has_tls = tls_profile.is_some() || inline_tls.is_some();
        let normalized = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
            endpoint.to_string()
        } else if has_tls {
            format!("https://{endpoint}")
        } else {
            format!("http://{endpoint}")
        };

        let channel_count = pool.and_then(|p| p.channels).unwrap_or(1).max(1);
        let cache_key = match (tls_profile, inline_tls) {
            (Some(tp), _) => format!(
                "{}|tls={}:{}:{}|ch={}",
                normalized, tp.env, tp.name, tp.version, channel_count
            ),
            (None, Some(it)) => format!(
                "{}|ca={}|cert={}|key={}|domain={}|ch={}",
                normalized,
                it.ca_cert.as_deref().unwrap_or(""),
                it.client_cert.as_deref().unwrap_or(""),
                it.client_key.as_deref().unwrap_or(""),
                it.domain_name.as_deref().unwrap_or(""),
                channel_count
            ),
            (None, None) => format!("{normalized}|ch={channel_count}"),
        };

        let slot = slot_for(&self.grpc_channels, &cache_key);
        let mut guard = slot.lock().await;
        if let Some(ring) = guard.as_ref() {
            return Ok(ring.pick());
        }

        let resolved_tls = if let Some(tp) = tls_profile {
            Some(tp.spec.load_resolved_material(&self.resolver).await?)
        } else if let Some(it) = inline_tls {
            if it.client_cert.is_some() != it.client_key.is_some() {
                anyhow::bail!("gRPC mTLS requires both tls.client_cert and tls.client_key");
            }
            let ca_pem = match &it.ca_cert {
                Some(p) => Some(tokio::fs::read(p).await.map_err(|e| {
                    anyhow::anyhow!("Failed to read gRPC tls.ca_cert '{}': {}", p, e)
                })?),
                None => None,
            };
            let (client_cert_pem, client_key_pem) = match (&it.client_cert, &it.client_key) {
                (Some(cert_p), Some(key_p)) => {
                    let cert = tokio::fs::read(cert_p).await.map_err(|e| {
                        anyhow::anyhow!("Failed to read gRPC tls.client_cert '{}': {}", cert_p, e)
                    })?;
                    let key = tokio::fs::read(key_p).await.map_err(|e| {
                        anyhow::anyhow!("Failed to read gRPC tls.client_key '{}': {}", key_p, e)
                    })?;
                    (Some(cert), Some(key))
                }
                _ => (None, None),
            };
            Some(crate::profiles::ResolvedTlsMaterial {
                ca_pem,
                client_cert_pem,
                client_key_pem,
                domain_name: it.domain_name.clone(),
                insecure_skip_verify: false,
                starttls: false,
            })
        } else {
            None
        };

        let mut channels = Vec::with_capacity(channel_count);
        for _ in 0..channel_count {
            let mut ep = tonic::transport::Endpoint::from_shared(normalized.clone())?
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(30));

            if let Some(mat) = &resolved_tls {
                let mut tls_cfg = tonic::transport::ClientTlsConfig::new();
                if let Some(ca_pem) = &mat.ca_pem {
                    tls_cfg = tls_cfg
                        .ca_certificate(tonic::transport::Certificate::from_pem(ca_pem.clone()));
                } else {
                    tls_cfg = tls_cfg.with_enabled_roots();
                }
                if let (Some(cert_pem), Some(key_pem)) = (&mat.client_cert_pem, &mat.client_key_pem)
                {
                    tls_cfg = tls_cfg.identity(tonic::transport::Identity::from_pem(
                        cert_pem.clone(),
                        key_pem.clone(),
                    ));
                }
                if let Some(dom) = &mat.domain_name {
                    tls_cfg = tls_cfg.domain_name(dom.clone());
                }
                ep = ep.tls_config(tls_cfg)?;
            } else if normalized.starts_with("https://") {
                let tls_cfg = tonic::transport::ClientTlsConfig::new().with_enabled_roots();
                ep = ep.tls_config(tls_cfg)?;
            }

            let channel = ep.connect().await?;
            channels.push(channel);
        }

        let ring = GrpcChannelRing {
            channels,
            next: AtomicUsize::new(0),
        };
        let picked = ring.pick();
        *guard = Some(ring);
        Ok(picked)
    }

    /// Acquires a worker-shared `sqlx::PgPool` capped at `pool.max_connections` with optional credentials & TLS.
    pub async fn get_postgres_pool(
        &self,
        conn_profile: Option<&StoredProfile<ConnectionProfile>>,
        raw_url: Option<&str>,
        auth: Option<&ResolvedAuthSource>,
        tls: Option<&StoredProfile<TlsProfile>>,
    ) -> Result<sqlx::PgPool> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let cache_key = match conn_profile {
            Some(cp) => format!(
                "conn:{}:{}:{}|url={}|host={}:{}|db={}|tls={}",
                cp.env,
                cp.name,
                cp.version,
                cp.spec.url.as_deref().unwrap_or(""),
                cp.spec.host.as_deref().unwrap_or(""),
                cp.spec.port.unwrap_or(0),
                cp.spec.database.as_deref().unwrap_or(""),
                tls.map(|t| format!("{}:{}:{}", t.env, t.name, t.version))
                    .unwrap_or_default()
            ),
            None => format!(
                "url:{}|tls={}",
                raw_url.unwrap_or(""),
                tls.map(|t| format!("{}:{}:{}", t.env, t.name, t.version))
                    .unwrap_or_default()
            ),
        };

        let slot = slot_for(&self.postgres_pools, &cache_key);
        let mut guard = slot.lock().await;
        if let Some(pool) = guard.as_ref() {
            return Ok(pool.clone());
        }

        let mut opts = if let Some(cp) = conn_profile {
            if let Some(url_raw) = cp.spec.url.as_deref().filter(|s| !s.trim().is_empty()) {
                let resolved_url = self.resolver.resolve_str(url_raw).await?;
                PgConnectOptions::from_str(&resolved_url)?
            } else {
                let mut o = PgConnectOptions::new();
                if let Some(host) = cp.spec.host.as_deref() {
                    o = o.host(&self.resolver.resolve_str(host).await?);
                }
                if let Some(port) = cp.spec.port {
                    o = o.port(port);
                }
                if let Some(db) = cp.spec.database.as_deref() {
                    o = o.database(&self.resolver.resolve_str(db).await?);
                }
                o
            }
        } else if let Some(url_raw) = raw_url {
            let resolved_url = self.resolver.resolve_str(url_raw).await?;
            PgConnectOptions::from_str(&resolved_url)?
        } else {
            return Err(anyhow!("Postgres step requires a connection or URL"));
        };

        if let Some(auth_src) = auth {
            let resolved_auth = self.resolver.resolve_auth(auth_src.spec()).await?;
            match resolved_auth {
                AuthProfile::Credentials { username, password }
                | AuthProfile::Basic { username, password } => {
                    opts = opts.username(&username).password(&password);
                }
                other => {
                    return Err(anyhow!(
                        "Postgres connection requires 'credentials' or 'basic' auth profile, found {:?}",
                        other
                    ));
                }
            }
        }

        if let Some(tls_prof) = tls {
            let mat = tls_prof.spec.load_resolved_material(&self.resolver).await?;
            if mat.insecure_skip_verify {
                opts = opts.ssl_mode(PgSslMode::Require);
            } else if let Some(ca_pem) = mat.ca_pem {
                opts = opts
                    .ssl_mode(PgSslMode::VerifyCa)
                    .ssl_root_cert_from_pem(ca_pem);
            }
            if let (Some(cert_pem), Some(key_pem)) = (mat.client_cert_pem, mat.client_key_pem) {
                opts = opts
                    .ssl_client_cert_from_pem(&cert_pem)
                    .ssl_client_key_from_pem(&key_pem);
            }
        }

        let pool_cfg = conn_profile.and_then(|c| c.spec.pool.as_ref());
        let max_conns = pool_cfg.and_then(|p| p.max_connections).unwrap_or(5).max(1);
        let acquire_timeout = pool_cfg
            .and_then(|p| p.acquire_timeout.as_deref())
            .and_then(parse_duration)
            .unwrap_or_else(|| Duration::from_secs(5));
        let mut builder = PgPoolOptions::new()
            .max_connections(max_conns)
            .acquire_timeout(acquire_timeout);
        if let Some(idle) = pool_cfg
            .and_then(|p| p.idle_timeout.as_deref())
            .and_then(parse_duration)
        {
            builder = builder.idle_timeout(Some(idle));
        }

        let pool = builder.connect_with(opts).await?;
        *guard = Some(pool.clone());
        Ok(pool)
    }

    /// Acquires a worker-shared `simple-ldap` `deadpool` pool.
    #[allow(clippy::too_many_arguments)]
    pub async fn get_ldap_pool(
        &self,
        cache_key: &str,
        url: &url::Url,
        conn_settings: LdapConnSettings,
        bind_dn: &str,
        bind_password: &str,
        pool_size: usize,
    ) -> Result<LdapPool> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let slot = slot_for(&self.ldap_pools, cache_key);
        let mut guard = slot.lock().await;
        if let Some(pool) = guard.as_ref() {
            return Ok(pool.clone());
        }

        let size = NonZeroUsize::new(pool_size.max(1))
            .ok_or_else(|| anyhow!("LDAP pool_size must be at least 1"))?;
        let pool_cfg = LdapConfig {
            ldap_url: url.clone(),
            bind_dn: bind_dn.to_string(),
            bind_password: bind_password.to_string(),
            connection_settings: Some(conn_settings),
        };
        let pool = build_connection_pool(pool_cfg, size)
            .await
            .map_err(|e| anyhow!("Failed to create LDAP connection pool: {}", e))?;
        *guard = Some(pool.clone());
        Ok(pool)
    }

    pub(crate) async fn kafka_client(
        &self,
        client: super::kafka_client::KafkaClient,
    ) -> Arc<super::kafka_client::KafkaClient> {
        let slot = slot_for(&self.kafka_clients, &client.cache_key);
        let mut guard = slot.lock().await;
        Arc::clone(guard.get_or_insert_with(|| Arc::new(client)))
    }

    /// Acquires a worker-shared `scylla::Session` for Cassandra nodes/keyspace/credentials.
    pub async fn get_cassandra_session(
        &self,
        nodes: &[String],
        keyspace: Option<&str>,
        credentials: Option<(String, String)>,
    ) -> Result<Arc<scylla::Session>> {
        let mut sorted = nodes.to_vec();
        sorted.sort();
        let cache_key = format!(
            "{}|ks={}|user={}",
            sorted.join(","),
            keyspace.unwrap_or(""),
            credentials.as_ref().map(|(u, _)| u.as_str()).unwrap_or("")
        );
        let slot = slot_for(&self.cassandra_sessions, &cache_key);
        let mut guard = slot.lock().await;
        if let Some(session) = guard.as_ref() {
            return Ok(Arc::clone(session));
        }

        let mut builder = scylla::SessionBuilder::new().known_nodes(nodes);
        if let Some(ks) = keyspace.filter(|s| !s.trim().is_empty()) {
            builder = builder.use_keyspace(ks, false);
        }
        if let Some((user, pass)) = credentials {
            builder = builder.user(user, pass);
        }
        let session = builder.build().await?;
        let arc = Arc::new(session);
        *guard = Some(Arc::clone(&arc));
        Ok(arc)
    }

    /// Closes pooled connections and clears caches on run teardown.
    pub async fn shutdown(&self) {
        let pg_slots: Vec<Arc<Mutex<Option<sqlx::PgPool>>>> = {
            let mut guard = self
                .postgres_pools
                .write()
                .unwrap_or_else(|e| e.into_inner());
            guard.drain().map(|(_, v)| v).collect()
        };
        for slot in pg_slots {
            if let Some(pool) = slot.lock().await.take() {
                pool.close().await;
            }
        }

        if let Ok(mut g) = self.http_clients.write() {
            g.clear();
        }
        if let Ok(mut g) = self.http_semaphores.write() {
            g.clear();
        }
        if let Ok(mut g) = self.grpc_channels.write() {
            g.clear();
        }
        if let Ok(mut g) = self.ldap_pools.write() {
            g.clear();
        }
        if let Ok(mut g) = self.kafka_clients.write() {
            g.clear();
        }
        if let Ok(mut g) = self.cassandra_sessions.write() {
            g.clear();
        }
    }
}

static DEFAULT_SHARED_HTTP_CLIENTS: std::sync::OnceLock<RwLock<HashMap<String, reqwest::Client>>> =
    std::sync::OnceLock::new();

/// Returns a process-shared default `reqwest::Client` keyed by `(cookie_mode, proxy_env)`
/// for HTTP steps executed without a [`PoolManager`].
pub fn default_shared_http_client(cookie_mode: HttpCookieMode) -> Result<reqwest::Client> {
    let mode_label = match cookie_mode {
        HttpCookieMode::PerVu => "per_vu",
        HttpCookieMode::None => "none",
    };
    let key = format!("mode={mode_label}|proxy={}", proxy_env_fingerprint());
    let map = DEFAULT_SHARED_HTTP_CLIENTS.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = map.read()
        && let Some(client) = guard.get(&key)
    {
        return Ok(client.clone());
    }
    let client = match cookie_mode {
        HttpCookieMode::PerVu => build_reqwest_client_with_cookie_store(
            Some(Arc::new(TaskLocalCookieStore)),
            None,
            None,
            None,
        )?,
        HttpCookieMode::None => {
            build_reqwest_client_with_cookie_store::<TaskLocalCookieStore>(None, None, None, None)?
        }
    };
    if let Ok(mut guard) = map.write() {
        let entry = guard.entry(key).or_insert_with(|| client.clone());
        return Ok(entry.clone());
    }
    Ok(client)
}

#[must_use]
pub fn http_client_cache_key(
    tls: Option<&StoredProfile<TlsProfile>>,
    pool: Option<&PoolConfig>,
    timeout: Option<Duration>,
    cookie_mode: HttpCookieMode,
) -> String {
    let tls_key = tls
        .map(|t| format!("{}:{}:{}", t.env, t.name, t.version))
        .unwrap_or_default();
    let max_idle = pool.and_then(|p| p.max_idle_per_host).unwrap_or(0);
    let to_ms = timeout.map(|d| d.as_millis()).unwrap_or(30_000);
    let mode_label = match cookie_mode {
        HttpCookieMode::PerVu => "per_vu",
        HttpCookieMode::None => "none",
    };
    format!(
        "tls={tls_key}|idle={max_idle}|to={to_ms}|mode={mode_label}|proxy={}",
        proxy_env_fingerprint()
    )
}
