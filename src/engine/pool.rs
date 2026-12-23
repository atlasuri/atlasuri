use super::connector_common::{
    PoolKey, TlsFingerprint, build_rustls_client_config, connect_grpc, fingerprint,
};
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

use simple_ldap::pool::{Pool as LdapPool, build_connection_pool};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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

type SlotMap<V> = RwLock<HashMap<PoolKey, Arc<Mutex<Option<V>>>>>;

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
    pub cosmos_defaults: Option<crate::dsl::dsl_parser::CosmosDefaults>,
    pub solr_defaults: Option<crate::dsl::dsl_parser::SolrDefaults>,
    pub ldap_defaults: Option<crate::dsl::dsl_parser::LdapDefaults>,
    pub resolver: Arc<CompositeSecretResolver>,
    pub oauth_cache: Arc<OAuthTokenCache>,
    closed: AtomicBool,
    http_semaphores: RwLock<HashMap<PoolKey, Arc<Semaphore>>>,
    http_clients: SlotMap<reqwest::Client>,
    postgres_pools: SlotMap<sqlx::PgPool>,
    grpc_channels: SlotMap<GrpcChannelRing>,
    ldap_pools: SlotMap<LdapPool>,
    kafka_clients: SlotMap<Arc<super::kafka_client::KafkaClient>>,
    cassandra_sessions: SlotMap<Arc<scylla::Session>>,
    cosmos_clients: SlotMap<Arc<azure_data_cosmos::CosmosClient>>,
    solr_rings: RwLock<HashMap<super::connector_common::Fingerprint, Arc<SolrNodeRing>>>,
    flight_tokens: RwLock<
        HashMap<
            super::connector_common::Fingerprint,
            Arc<Mutex<Option<crate::profiles::SecretString>>>,
        >,
    >,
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

/// Lock-free round-robin ring with per-node cooldown deadlines for multi-node Solr routing.
#[derive(Debug)]
pub struct SolrNodeRing {
    node_count: usize,
    next: AtomicUsize,
    unhealthy_until_ms: Vec<AtomicU64>,
}

impl SolrNodeRing {
    /// Creates a new ring tracking `node_count` endpoints (clamped to at least 1).
    #[must_use]
    pub fn new(node_count: usize) -> Self {
        let count = node_count.max(1);
        let unhealthy_until_ms = (0..count).map(|_| AtomicU64::new(0)).collect();
        Self {
            node_count: count,
            next: AtomicUsize::new(0),
            unhealthy_until_ms,
        }
    }

    /// Returns candidate node indices in round-robin order, skipping nodes still in cooldown.
    ///
    /// If every node is currently in cooldown, returns all nodes in round-robin order so recovery
    /// attempts are never blocked.
    #[must_use]
    pub fn pick_candidates(&self, now_ms: u64) -> Vec<usize> {
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.node_count;
        let mut healthy = Vec::with_capacity(self.node_count);
        for offset in 0..self.node_count {
            let idx = (start + offset) % self.node_count;
            let until = self.unhealthy_until_ms[idx].load(Ordering::Acquire);
            if until <= now_ms {
                healthy.push(idx);
            }
        }
        if healthy.is_empty() {
            (0..self.node_count)
                .map(|offset| (start + offset) % self.node_count)
                .collect()
        } else {
            healthy
        }
    }

    /// Marks `idx` unhealthy until `now_ms + cooldown_ms`.
    pub fn mark_unhealthy(&self, idx: usize, now_ms: u64, cooldown_ms: u64) {
        if let Some(slot) = self.unhealthy_until_ms.get(idx) {
            slot.store(now_ms.saturating_add(cooldown_ms), Ordering::Release);
        }
    }

    /// Clears any unhealthy cooldown on `idx`.
    pub fn mark_healthy(&self, idx: usize) {
        if let Some(slot) = self.unhealthy_until_ms.get(idx)
            && slot.load(Ordering::Acquire) != 0
        {
            slot.store(0, Ordering::Release);
        }
    }
}

fn drain<V>(map: &SlotMap<V>) -> Vec<Arc<Mutex<Option<V>>>> {
    map.write()
        .unwrap_or_else(|e| e.into_inner())
        .drain()
        .map(|(_, v)| v)
        .collect()
}

impl PoolManager {
    fn slot_for<V>(&self, map: &SlotMap<V>, key: PoolKey) -> Result<Arc<Mutex<Option<V>>>> {
        if let Some(slot) = map.read().unwrap_or_else(|e| e.into_inner()).get(&key) {
            anyhow::ensure!(
                !self.closed.load(Ordering::Acquire),
                "pool manager is shut down"
            );
            return Ok(slot.clone());
        }
        let mut slots = map.write().unwrap_or_else(|e| e.into_inner());
        anyhow::ensure!(
            !self.closed.load(Ordering::Acquire),
            "pool manager is shut down"
        );
        Ok(slots.entry(key).or_default().clone())
    }

    /// Creates a new `PoolManager` scoped to `scope` and environment `env`.
    #[must_use]
    pub fn new(scope: PoolScope, env: String, registry: Arc<ProfileRegistry>) -> Self {
        Self {
            scope,
            env,
            registry,
            resolved_variables: Arc::new(ResolvedVariables::default()),
            strict_variables: false,
            cosmos_defaults: None,
            solr_defaults: None,
            ldap_defaults: None,
            resolver: Arc::new(CompositeSecretResolver::with_defaults()),
            oauth_cache: Arc::new(OAuthTokenCache::new()),
            closed: AtomicBool::new(false),
            http_semaphores: RwLock::new(HashMap::new()),
            http_clients: RwLock::new(HashMap::new()),
            postgres_pools: RwLock::new(HashMap::new()),
            grpc_channels: RwLock::new(HashMap::new()),
            ldap_pools: RwLock::new(HashMap::new()),
            kafka_clients: RwLock::new(HashMap::new()),
            cassandra_sessions: RwLock::new(HashMap::new()),
            cosmos_clients: RwLock::new(HashMap::new()),
            solr_rings: RwLock::new(HashMap::new()),
            flight_tokens: RwLock::new(HashMap::new()),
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

    /// Attaches plan-level Cosmos DB defaults (`config.cosmos`) for `source: cosmos` data sources.
    #[must_use]
    pub fn with_cosmos_defaults(
        mut self,
        defaults: Option<crate::dsl::dsl_parser::CosmosDefaults>,
    ) -> Self {
        self.cosmos_defaults = defaults;
        self
    }

    /// Attaches plan-level Apache Solr defaults (`config.solr`) for `source: solr` data sources.
    #[must_use]
    pub fn with_solr_defaults(
        mut self,
        defaults: Option<crate::dsl::dsl_parser::SolrDefaults>,
    ) -> Self {
        self.solr_defaults = defaults;
        self
    }

    /// Attaches plan-level LDAP defaults (`config.ldap`) for `source: ldap` data sources.
    #[must_use]
    pub fn with_ldap_defaults(
        mut self,
        defaults: Option<crate::dsl::dsl_parser::LdapDefaults>,
    ) -> Self {
        self.ldap_defaults = defaults;
        self
    }

    /// Returns a shared round-robin/cooldown ring for the given Solr endpoint list.
    pub fn get_solr_ring(&self, endpoints: &[String]) -> Result<Arc<SolrNodeRing>> {
        let key = fingerprint(endpoints);
        if let Some(existing) = self
            .solr_rings
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            return Ok(Arc::clone(existing));
        }
        let mut guard = self.solr_rings.write().unwrap_or_else(|e| e.into_inner());
        anyhow::ensure!(
            !self.closed.load(Ordering::Acquire),
            "pool manager is shut down"
        );
        Ok(Arc::clone(guard.entry(key).or_insert_with(|| {
            Arc::new(SolrNodeRing::new(endpoints.len()))
        })))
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
        let key = PoolKey::HttpLimit(fingerprint((
            &conn_prof.env,
            &conn_prof.name,
            conn_prof.version,
            pool,
        )));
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
                anyhow::ensure!(
                    !self.closed.load(Ordering::Acquire),
                    "pool manager is shut down"
                );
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
    #[hotpath::measure]
    pub async fn get_shared_http_client(
        &self,
        tls: Option<&StoredProfile<TlsProfile>>,
        pool: Option<&PoolConfig>,
        timeout: Option<Duration>,
        cookie_mode: HttpCookieMode,
    ) -> Result<reqwest::Client> {
        let key = http_client_cache_key(tls, pool, timeout, cookie_mode);
        let slot = self.slot_for(&self.http_clients, key)?;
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
            AuthProfile::AzureEntra { scope, .. } => {
                let resolved_auth = self.resolver.resolve_auth(auth.spec()).await?;
                let credential =
                    crate::profiles::oauth::build_azure_entra_credential(&resolved_auth).await?;
                let default_scope = "https://cosmos.azure.com/.default";
                let target_scope = scope
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(default_scope);
                let token = credential
                    .get_token(&[target_scope], None)
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "Azure Entra token request failed; check credential configuration and role assignments"
                        )
                    })?;
                let raw = token.token.secret().to_string();
                Ok(ResolvedHttpAuth::Header {
                    name: "Authorization".to_string(),
                    value: format!("Bearer {raw}"),
                    raw_token: Some(raw),
                    is_dynamic: true,
                    retry_on_401: true,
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
    #[hotpath::measure]
    pub async fn get_grpc_channel(
        &self,
        endpoint: &str,
        tls_profile: Option<&StoredProfile<TlsProfile>>,
        inline_tls: Option<&crate::dsl::dsl_parser::GrpcTlsConfig>,
        pool: Option<&PoolConfig>,
    ) -> Result<tonic::transport::Channel> {
        self.grpc_channel(endpoint, tls_profile, inline_tls, pool, None)
            .await
    }

    pub(crate) async fn grpc_channel(
        &self,
        endpoint: &str,
        tls_profile: Option<&StoredProfile<TlsProfile>>,
        inline_tls: Option<&crate::dsl::dsl_parser::GrpcTlsConfig>,
        pool: Option<&PoolConfig>,
        timeout: Option<Duration>,
    ) -> Result<tonic::transport::Channel> {
        let material = if let Some(tp) = tls_profile {
            Some(tp.spec.load_resolved_material(&self.resolver).await?)
        } else if let Some(it) = inline_tls {
            anyhow::ensure!(
                it.client_cert.is_some() == it.client_key.is_some(),
                "gRPC mTLS requires both tls.client_cert and tls.client_key"
            );
            async fn read(field: &str, path: &Option<String>) -> Result<Option<Vec<u8>>> {
                let Some(path) = path else { return Ok(None) };
                Ok(Some(tokio::fs::read(path).await.map_err(|e| {
                    anyhow!("Failed to read gRPC tls.{field} '{path}': {e}")
                })?))
            }
            Some(crate::profiles::ResolvedTlsMaterial {
                ca_pem: read("ca_cert", &it.ca_cert).await?,
                client_cert_pem: read("client_cert", &it.client_cert).await?,
                client_key_pem: read("client_key", &it.client_key).await?,
                domain_name: it.domain_name.clone(),
                ..Default::default()
            })
        } else if endpoint.starts_with("https://") {
            Some(Default::default())
        } else {
            None
        };
        let uri: tonic::codegen::http::Uri = if endpoint.contains("://") {
            endpoint.parse()?
        } else {
            format!(
                "{}://{endpoint}",
                if material.is_some() { "https" } else { "http" }
            )
            .parse()?
        };
        let channel_count = pool.and_then(|p| p.channels).unwrap_or(1).max(1);
        let connect = pool
            .and_then(|p| p.acquire_timeout.as_deref())
            .and_then(parse_duration)
            .or(timeout)
            .unwrap_or(Duration::from_secs(10));
        let timeout = timeout.unwrap_or(Duration::from_secs(30));
        let key = PoolKey::Grpc {
            endpoint: fingerprint(&uri),
            tls: material.as_ref().map(Into::into),
            channels: channel_count,
            connect,
            timeout,
        };
        let slot = self.slot_for(&self.grpc_channels, key)?;
        let mut guard = slot.lock().await;
        if let Some(ring) = guard.as_ref() {
            return Ok(ring.pick());
        }
        let config = if let Some(mat) = &material {
            anyhow::ensure!(!mat.starttls, "gRPC does not support STARTTLS");
            let mut config = build_rustls_client_config(mat)?;
            config.alpn_protocols = vec![b"h2".to_vec()];
            Some(Arc::new(config))
        } else {
            None
        };
        let domain = material.as_ref().and_then(|m| m.domain_name.as_deref());
        let mut channels = Vec::new();
        for _ in 0..channel_count {
            channels
                .push(connect_grpc(uri.clone(), config.clone(), domain, connect, timeout).await?);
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
    #[hotpath::measure]
    pub async fn get_postgres_pool(
        &self,
        conn_profile: Option<&StoredProfile<ConnectionProfile>>,
        raw_url: Option<&str>,
        auth: Option<&ResolvedAuthSource>,
        tls: Option<&StoredProfile<TlsProfile>>,
    ) -> Result<sqlx::PgPool> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let mut url_identity = None;
        let mut opts = if let Some(cp) = conn_profile {
            if let Some(url_raw) = cp.spec.url.as_deref().filter(|s| !s.trim().is_empty()) {
                let resolved_url = self.resolver.resolve_str(url_raw).await?;
                url_identity = Some(fingerprint(&resolved_url));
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
            url_identity = Some(fingerprint(&resolved_url));
            PgConnectOptions::from_str(&resolved_url)?
        } else {
            return Err(anyhow!("Postgres step requires a connection or URL"));
        };

        let mut auth_key = None;
        if let Some(auth_src) = auth {
            match self.resolver.resolve_auth(auth_src.spec()).await? {
                AuthProfile::Credentials { username, password }
                | AuthProfile::Basic { username, password } => {
                    auth_key = Some(fingerprint((
                        auth_src.token_cache_key(),
                        &username,
                        &password,
                    )));
                    opts = opts.username(&username).password(&password);
                }
                _ => anyhow::bail!(
                    "Postgres connection requires 'credentials' or 'basic' auth profile"
                ),
            }
        }
        let material = match tls {
            Some(t) => Some(t.spec.load_resolved_material(&self.resolver).await?),
            None => None,
        };
        let pool_cfg = conn_profile.and_then(|c| c.spec.pool.as_ref());
        let key = PoolKey::Postgres {
            endpoint: fingerprint((
                conn_profile.map(|c| (&c.env, &c.name, c.version)),
                url_identity,
                opts.get_host(),
                opts.get_port(),
                opts.get_database(),
                opts.get_username(),
            )),
            auth: auth_key,
            tls: material.as_ref().map(Into::into),
            pool: pool_cfg.cloned(),
        };
        let slot = self.slot_for(&self.postgres_pools, key)?;
        let mut guard = slot.lock().await;
        if let Some(pool) = guard.as_ref() {
            return Ok(pool.clone());
        }
        if let Some(mat) = material {
            opts = opts.ssl_mode(if mat.insecure_skip_verify {
                PgSslMode::Require
            } else {
                PgSslMode::VerifyFull
            });
            if let Some(ca_pem) = mat.ca_pem {
                opts = opts.ssl_root_cert_from_pem(ca_pem);
            }
            if let (Some(cert_pem), Some(key_pem)) = (mat.client_cert_pem, mat.client_key_pem) {
                opts = opts
                    .ssl_client_cert_from_pem(&cert_pem)
                    .ssl_client_key_from_pem(&key_pem);
            }
        }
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
    #[hotpath::measure]
    pub(crate) async fn get_ldap_pool(
        &self,
        url: &url::Url,
        settings: &super::ldap::LdapSettings,
    ) -> Result<LdapPool> {
        let key = PoolKey::Ldap {
            endpoint: fingerprint(url.as_str()),
            bind: fingerprint((&settings.bind_dn, &settings.bind_password)),
            tls: TlsFingerprint::from(&settings.tls),
            size: settings.pool_size,
            timeout: settings.timeout,
        };
        let slot = self.slot_for(&self.ldap_pools, key)?;
        let mut guard = slot.lock().await;
        if let Some(pool) = guard.as_ref() {
            return Ok(pool.clone());
        }

        let size = NonZeroUsize::new(settings.pool_size.max(1))
            .ok_or_else(|| anyhow!("LDAP pool_size must be at least 1"))?;
        let pool_cfg = LdapConfig {
            ldap_url: url.clone(),
            bind_dn: settings.bind_dn.clone(),
            bind_password: settings.bind_password.clone(),
            connection_settings: Some(super::ldap::build_conn_settings(settings)?),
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
    ) -> Result<Arc<super::kafka_client::KafkaClient>> {
        let slot = self.slot_for(&self.kafka_clients, client.cache_key.clone())?;
        let mut guard = slot.lock().await;
        Ok(Arc::clone(guard.get_or_insert_with(|| Arc::new(client))))
    }

    /// Acquires a worker-shared `scylla::Session` for Cassandra nodes/keyspace/credentials.
    #[hotpath::measure]
    pub async fn get_cassandra_session(
        &self,
        nodes: &[String],
        keyspace: Option<&str>,
        credentials: Option<(String, String)>,
        tls: Option<&crate::profiles::TlsProfile>,
    ) -> Result<Arc<scylla::Session>> {
        let mut sorted = nodes.to_vec();
        sorted.sort();

        let material = match tls {
            Some(profile) => Some(profile.load_resolved_material(&self.resolver).await?),
            None => None,
        };
        let key = PoolKey::Cassandra {
            endpoint: fingerprint((sorted, keyspace)),
            auth: fingerprint(&credentials),
            tls: material.as_ref().map(Into::into),
        };
        let slot = self.slot_for(&self.cassandra_sessions, key)?;
        let mut guard = slot.lock().await;
        if let Some(session) = guard.as_ref() {
            return Ok(Arc::clone(session));
        }

        let mut builder = scylla::SessionBuilder::new().known_nodes(nodes);
        if let Some(material) = material {
            use openssl::{
                pkey::PKey,
                ssl::{SslContextBuilder, SslMethod, SslVerifyMode},
                x509::X509,
            };
            anyhow::ensure!(!material.starttls, "Cassandra does not support STARTTLS");
            let mut ssl = SslContextBuilder::new(SslMethod::tls_client())?;
            ssl.set_default_verify_paths()?;
            if let Some(ca) = &material.ca_pem {
                let certs = X509::stack_from_pem(ca)?;
                anyhow::ensure!(!certs.is_empty(), "empty Cassandra CA certificate");
                for cert in certs {
                    ssl.cert_store_mut().add_cert(cert)?;
                }
            }
            anyhow::ensure!(
                material.client_cert_pem.is_some() == material.client_key_pem.is_some(),
                "Cassandra TLS requires both client certificate and key"
            );
            if let (Some(cert), Some(key)) = (&material.client_cert_pem, &material.client_key_pem) {
                let mut chain = X509::stack_from_pem(cert)?.into_iter();
                let cert = chain
                    .next()
                    .ok_or_else(|| anyhow!("empty client certificate"))?;
                ssl.set_certificate(&cert)?;
                for cert in chain {
                    ssl.add_extra_chain_cert(cert)?;
                }
                let key = PKey::private_key_from_pem(key)?;
                ssl.set_private_key(&key)?;
                ssl.check_private_key()?;
            }
            let server_name = material.domain_name.clone().unwrap_or_else(|| {
                let node = nodes.first().map(String::as_str).unwrap_or("");
                node.parse::<std::net::SocketAddr>()
                    .map(|a| a.ip().to_string())
                    .unwrap_or_else(|_| {
                        node.rsplit_once(':')
                            .map_or(node, |(host, _)| host)
                            .trim_matches(['[', ']'])
                            .to_string()
                    })
            });
            anyhow::ensure!(
                !server_name.is_empty(),
                "Cassandra TLS requires a certificate name"
            );
            if material.domain_name.is_none() {
                anyhow::ensure!(
                    nodes.len() == 1,
                    "Cassandra TLS with multiple nodes requires tls_profile.domain_name"
                );
            }
            if material.insecure_skip_verify {
                tracing::warn!("Cassandra TLS certificate verification disabled");
                ssl.set_verify(SslVerifyMode::NONE);
            } else {
                ssl.set_verify(SslVerifyMode::PEER);
                let param = ssl.verify_param_mut();
                if let Ok(ip) = server_name.parse() {
                    param.set_ip(ip)?;
                } else {
                    param.set_host(&server_name)?;
                }
            }
            builder = builder
                .ssl_context(Some(ssl.build()))
                .ssl_server_name(Some(server_name));
        }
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

    /// Returns the number of pooled gRPC / Arrow Flight channel slots currently held.
    #[must_use]
    pub fn grpc_channel_slot_count(&self) -> usize {
        self.grpc_channels
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Returns the number of cached Arrow Flight handshake token slots currently held.
    #[must_use]
    pub fn flight_token_cache_len(&self) -> usize {
        self.flight_tokens
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Returns the number of cached Cosmos DB clients currently held.
    #[must_use]
    pub fn cosmos_pool_len(&self) -> usize {
        self.cosmos_clients
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Returns a pooled Cosmos DB `CosmosClient`, initializing once per key under single-flight locking.
    pub async fn get_or_init_cosmos_client<F, Fut>(
        &self,
        key: PoolKey,
        init: F,
    ) -> Result<Arc<azure_data_cosmos::CosmosClient>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<azure_data_cosmos::CosmosClient>>,
    {
        let slot = self.slot_for(&self.cosmos_clients, key)?;
        let mut guard = slot.lock().await;
        if let Some(client) = guard.as_ref() {
            return Ok(Arc::clone(client));
        }
        let client = Arc::new(init().await?);
        *guard = Some(Arc::clone(&client));
        Ok(client)
    }

    /// Returns the single-flight lock slot for an Arrow Flight handshake Bearer token.
    pub(crate) fn flight_token_slot(
        &self,
        key: super::connector_common::Fingerprint,
    ) -> Result<Arc<Mutex<Option<crate::profiles::SecretString>>>> {
        if let Some(slot) = self
            .flight_tokens
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            anyhow::ensure!(
                !self.closed.load(Ordering::Acquire),
                "pool manager is shut down"
            );
            return Ok(slot.clone());
        }
        let mut slots = self
            .flight_tokens
            .write()
            .unwrap_or_else(|e| e.into_inner());
        anyhow::ensure!(
            !self.closed.load(Ordering::Acquire),
            "pool manager is shut down"
        );
        if slots.len() >= 1024 && !slots.contains_key(&key) {
            slots.clear();
        }
        Ok(slots.entry(key).or_default().clone())
    }

    /// Invalidates a cached Arrow Flight handshake token when the server returns `UNAUTHENTICATED`.
    pub(crate) async fn invalidate_flight_token(
        &self,
        key: super::connector_common::Fingerprint,
        rejected: &str,
    ) {
        let slot = self
            .flight_tokens
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned();
        if let Some(slot) = slot {
            let mut guard = slot.lock().await;
            if guard
                .as_ref()
                .is_some_and(|tok| tok.expose_secret() == rejected)
            {
                *guard = None;
            }
        }
    }

    /// Closes pooled connections and clears caches on run teardown.
    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.oauth_cache.clear();
        self.flight_tokens
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.solr_rings
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        for (_, sem) in self
            .http_semaphores
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            sem.close();
        }
        // Drivers without an explicit close operation release sockets on last drop.
        drop(drain(&self.http_clients));
        drop(drain(&self.grpc_channels));
        drop(drain(&self.cassandra_sessions));
        drop(drain(&self.cosmos_clients));
        let ldap = drain(&self.ldap_pools);
        let pg = drain(&self.postgres_pools);
        let kafka = drain(&self.kafka_clients);
        let cleanup = async {
            let ldap = futures_util::future::join_all(ldap.into_iter().map(|slot| async move {
                if let Some(pool) = slot.lock().await.take() {
                    pool.close();
                }
            }));
            let pg = futures_util::future::join_all(pg.into_iter().map(|slot| async move {
                if let Some(pool) = slot.lock().await.take() {
                    pool.close().await;
                }
            }));
            let kafka = futures_util::future::join_all(kafka.into_iter().map(|slot| async move {
                if let Some(client) = slot.lock().await.take() {
                    let _ = tokio::task::spawn_blocking(move || client.shutdown()).await;
                }
            }));
            tokio::join!(ldap, pg, kafka);
        };
        if tokio::time::timeout(Duration::from_secs(5), cleanup)
            .await
            .is_err()
        {
            tracing::warn!("Pool shutdown exceeded five seconds");
        }
    }
}

static DEFAULT_SHARED_HTTP_CLIENTS: std::sync::OnceLock<RwLock<HashMap<PoolKey, reqwest::Client>>> =
    std::sync::OnceLock::new();

/// Returns a process-shared default `reqwest::Client` keyed by `(cookie_mode, proxy_env)`
/// for HTTP steps executed without a [`PoolManager`].
#[hotpath::measure]
pub fn default_shared_http_client(cookie_mode: HttpCookieMode) -> Result<reqwest::Client> {
    let key = http_client_cache_key(None, None, None, cookie_mode);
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
) -> PoolKey {
    PoolKey::Http {
        tls: tls.map(|t| TlsFingerprint(fingerprint((&t.env, &t.name, t.version, &t.spec)))),
        pool: pool.cloned(),
        timeout,
        cookies: cookie_mode,
        proxy: fingerprint(proxy_env_fingerprint()),
    }
}
