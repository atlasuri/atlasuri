use crate::dsl::dsl_parser::{LdapStepConfig, Step};
use crate::engine::config::parse_duration;
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult, classify_anyhow_error};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};
use simple_ldap::filter::Filter;
use simple_ldap::ldap3::{LdapConnSettings, LdapError, Scope};
use simple_ldap::pool::{Pool, build_connection_pool};
use simple_ldap::{Error as SimpleLdapError, LdapClient, LdapConfig};
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::{OnceLock, RwLock};
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;
use url::Url;

static LDAP_POOLS: OnceLock<RwLock<HashMap<String, Pool>>> = OnceLock::new();

fn ldap_pools() -> &'static RwLock<HashMap<String, Pool>> {
    LDAP_POOLS.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Returns the number of cached `simple-ldap` connection pools across runs/VUs.
#[must_use]
pub fn ldap_pool_count() -> usize {
    ldap_pools().read().map(|p| p.len()).unwrap_or(0)
}

/// Resolved LDAP connection and pool settings with password redaction in `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct LdapSettings {
    pub endpoint: String,
    pub bind_dn: String,
    pub bind_password: String,
    pub base_dn: Option<String>,
    pub pool_size: usize,
    pub timeout: Duration,
    pub no_tls_verify: bool,
    pub starttls: bool,
}

impl fmt::Debug for LdapSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LdapSettings")
            .field("endpoint", &self.endpoint)
            .field("bind_dn", &self.bind_dn)
            .field("bind_password", &"[REDACTED]")
            .field("base_dn", &self.base_dn)
            .field("pool_size", &self.pool_size)
            .field("timeout", &self.timeout)
            .field("no_tls_verify", &self.no_tls_verify)
            .field("starttls", &self.starttls)
            .finish()
    }
}

impl LdapSettings {
    /// Reads fallback defaults from standard `LDAP_*` environment variables.
    #[must_use]
    pub fn from_env() -> Self {
        let endpoint = env_non_empty("LDAP_URL").unwrap_or_default();
        let bind_dn = env_non_empty("LDAP_BIND_DN").unwrap_or_default();
        let bind_password = std::env::var("LDAP_BIND_PASSWORD").unwrap_or_default();
        let base_dn = env_non_empty("LDAP_BASE_DN");
        let pool_size = env_non_empty("LDAP_POOL_SIZE")
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(8);
        let timeout_secs = env_non_empty("LDAP_TIMEOUT_SECS")
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(10);
        let no_tls_verify = env_non_empty("LDAP_TLS_NO_VERIFY")
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
        let starttls = env_non_empty("LDAP_STARTTLS")
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));

        Self {
            endpoint,
            bind_dn,
            bind_password,
            base_dn,
            pool_size,
            timeout: Duration::from_secs(timeout_secs),
            no_tls_verify,
            starttls,
        }
    }
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Returns true when the configured endpoint selects the local non-failing no-op mode.
#[must_use]
pub fn is_noop_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    matches!(
        trimmed.as_str(),
        "noop" | "ldap://noop" | "ldaps://noop" | "noop://ldap"
    )
}

/// Escapes special characters per RFC 4515 before interpolating user input into LDAP filters.
#[must_use]
pub fn escape_ldap_filter_value(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\5c"),
            '*' => out.push_str("\\2a"),
            '(' => out.push_str("\\28"),
            ')' => out.push_str("\\29"),
            '\0' => out.push_str("\\00"),
            c => out.push(c),
        }
    }
    out
}

struct RawFilter(String);

impl Filter for RawFilter {
    fn filter(&self) -> String {
        self.0.clone()
    }
}

/// Generic async LDAP/LDAPS protocol executor backed by `simple-ldap` and `deadpool`.
///
/// Supports connection-pooled `search` / `ping`, isolated bind `authenticate` / `bind`,
/// TLS / `no_tls_verify` / StartTLS, and local non-failing `ldap://noop` execution.
pub struct LdapExecutor;

#[async_trait]
impl ProtocolExecutor for LdapExecutor {
    #[tracing::instrument(level = "debug", name = "evento.protocol.ldap", skip_all, fields(step_name = %step.name))]
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let settings = resolve_ldap_settings_with_profiles(step, ctx)
            .await
            .map_err(|e| classify_anyhow_error("ldap", e))?;
        let ldap_cfg = step.ldap.as_ref();

        let raw_op = ldap_cfg
            .and_then(|l| l.operation.as_deref())
            .or(step.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "search".to_string());
        let operation = raw_op.trim().to_ascii_lowercase();

        if matches!(
            operation.as_str(),
            "add" | "create" | "modify" | "update" | "delete"
        ) {
            return Err(ConnectorError::config(format!(
                "LDAP write operation '{}' is not yet implemented",
                operation
            )));
        }

        if is_noop_endpoint(&settings.endpoint) || operation == "noop" {
            return execute_noop(step, ctx, &settings, &operation)
                .map_err(|e| classify_anyhow_error("ldap", e));
        }

        let parsed_url = build_ldap_url(&settings.endpoint, settings.base_dn.as_deref())
            .map_err(|e| ConnectorError::config(e.to_string()))?;
        let conn_settings = build_conn_settings(&settings);

        match operation.as_str() {
            "search" => {
                let base_dn = resolve_base_dn(ldap_cfg, &settings, &parsed_url, ctx)
                    .map_err(|e| ConnectorError::config(e.to_string()))?;
                let scope = parse_scope(ldap_cfg.and_then(|l| l.scope.as_deref()), ctx)
                    .map_err(|e| ConnectorError::config(e.to_string()))?;
                let filter = resolve_filter(step, ldap_cfg, ctx, "(objectClass=*)");
                let attrs: Vec<String> = ldap_cfg
                    .and_then(|l| l.attributes.as_ref())
                    .map(|list| list.iter().map(|a| ctx.interpolate(a)).collect())
                    .unwrap_or_default();
                let page_size = ldap_cfg.and_then(|l| l.page_size).and_then(NonZeroU16::new);

                let pool = resolve_ldap_pool(ctx, &parsed_url, &settings, &conn_settings)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
                let start = Instant::now();
                let outcome = collect_search_entries_pooled(
                    &pool,
                    &base_dn,
                    scope,
                    &filter,
                    &attrs,
                    page_size,
                    settings.timeout,
                )
                .await
                .map_err(|e| classify_anyhow_error("ldap", e))?;
                run_search_outcome(outcome, start).map_err(|e| classify_anyhow_error("ldap", e))
            }
            "authenticate" | "bind" => {
                let password = ldap_cfg
                    .and_then(|l| l.password.as_deref())
                    .map(|p| ctx.interpolate(p))
                    .filter(|p| !p.is_empty())
                    .ok_or_else(|| {
                        ConnectorError::config(format!(
                            "LDAP step '{}' with operation '{}' requires 'ldap.password'",
                            step.name, operation
                        ))
                    })?;

                let direct_dn = ldap_cfg
                    .and_then(|l| l.user_dn.as_deref())
                    .map(|s| ctx.interpolate(s))
                    .filter(|s| !s.is_empty());

                let start = Instant::now();
                let target_dn = if let Some(dn) = direct_dn {
                    dn
                } else {
                    let base_dn = resolve_base_dn(ldap_cfg, &settings, &parsed_url, ctx)
                        .map_err(|e| ConnectorError::config(e.to_string()))?;
                    let scope = parse_scope(ldap_cfg.and_then(|l| l.scope.as_deref()), ctx)
                        .map_err(|e| ConnectorError::config(e.to_string()))?;
                    let filter = ldap_cfg
                        .and_then(|l| l.filter.as_deref())
                        .map(|f| ctx.interpolate(f))
                        .filter(|f| !f.is_empty())
                        .ok_or_else(|| {
                            ConnectorError::config(format!(
                                "LDAP authenticate step '{}' requires 'ldap.user_dn' or 'ldap.filter'",
                                step.name
                            ))
                        })?;

                    let dn_attr = ldap_cfg
                        .and_then(|l| l.dn_attribute.as_deref())
                        .map(|a| ctx.interpolate(a));
                    let lookup_attrs: Vec<String> = dn_attr.iter().cloned().collect();

                    let pool = get_or_build_pool(&parsed_url, &settings, &conn_settings)
                        .await
                        .map_err(|e| classify_anyhow_error("ldap", e))?;
                    let matches = collect_search_entries_pooled(
                        &pool,
                        &base_dn,
                        scope,
                        &filter,
                        &lookup_attrs,
                        None,
                        settings.timeout,
                    )
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;

                    match matches {
                        Ok(entries) if entries.is_empty() => {
                            return Ok(auth_failure_response(
                                32,
                                start.elapsed().as_millis() as u64,
                                "",
                                "user_not_found",
                            ));
                        }
                        Ok(entries) if entries.len() > 1 => {
                            return Ok(auth_failure_response(
                                49,
                                start.elapsed().as_millis() as u64,
                                "",
                                "multiple_users_matched",
                            ));
                        }
                        Ok(entries) => {
                            let entry = &entries[0];
                            if let Some(attr) = dn_attr.as_deref() {
                                entry
                                    .get(attr)
                                    .and_then(|v| v.as_str())
                                    .map(str::to_string)
                                    .ok_or_else(|| {
                                        ConnectorError::config(format!(
                                            "Configured dn_attribute '{}' missing on entry",
                                            attr
                                        ))
                                    })?
                            } else {
                                entry
                                    .get("dn")
                                    .and_then(|v| v.as_str())
                                    .map(str::to_string)
                                    .ok_or_else(|| {
                                        ConnectorError::config(
                                            "LDAP search entry did not contain 'dn'",
                                        )
                                    })?
                            }
                        }
                        Err(SearchOutcome::LdapError {
                            code,
                            message,
                            matched_dn,
                        }) => {
                            return Ok(ldap_error_response(
                                code,
                                start.elapsed().as_millis() as u64,
                                &message,
                                &matched_dn,
                            ));
                        }
                        Err(SearchOutcome::Transport(err)) => {
                            return Err(classify_anyhow_error("ldap", err));
                        }
                    }
                };

                authenticate_isolated(
                    parsed_url,
                    target_dn,
                    password,
                    conn_settings,
                    settings.timeout,
                    start,
                )
                .await
                .map_err(|e| classify_anyhow_error("ldap", e))
            }
            "ping" => {
                let pool = resolve_ldap_pool(ctx, &parsed_url, &settings, &conn_settings)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
                let start = Instant::now();
                let _client = borrow_pooled_client(&pool, settings.timeout)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
                let latency_ms = start.elapsed().as_millis() as u64;
                let body_json = json!({
                    "ok": true,
                    "result_code": 0,
                    "endpoint": settings.endpoint,
                });
                let body_text = serde_json::to_string(&body_json).ok();
                Ok(ProtocolResponse {
                    status_code: 0,
                    latency_ms,
                    headers: HashMap::new(),
                    body_json: Some(body_json),
                    body_text,
                    meta: serde_json::Value::Null,
                    body_bytes: None,
                })
            }
            other => Err(ConnectorError::config(format!(
                "Unsupported LDAP operation '{}'",
                other
            ))),
        }
    }
}

fn execute_noop(
    step: &Step,
    ctx: &VuContext,
    settings: &LdapSettings,
    operation: &str,
) -> Result<ProtocolResponse> {
    let ldap_cfg = step.ldap.as_ref();
    let base_dn = ldap_cfg
        .and_then(|l| l.base_dn.as_deref())
        .map(|s| ctx.interpolate(s))
        .or_else(|| settings.base_dn.clone())
        .unwrap_or_default();
    let filter = resolve_filter(step, ldap_cfg, ctx, "(objectClass=*)");
    let user_dn = ldap_cfg
        .and_then(|l| l.user_dn.as_deref())
        .map(|s| ctx.interpolate(s))
        .unwrap_or_default();

    let body_json = match operation {
        "authenticate" | "bind" => json!({
            "authenticated": true,
            "result_code": 0,
            "noop": true,
            "user_dn": if user_dn.is_empty() { filter } else { user_dn },
        }),
        "ping" | "noop" => json!({
            "ok": true,
            "result_code": 0,
            "noop": true,
        }),
        _ => json!({
            "entries": [],
            "count": 0,
            "result_code": 0,
            "noop": true,
            "base_dn": base_dn,
            "filter": filter,
        }),
    };
    let body_text = serde_json::to_string(&body_json).ok();
    Ok(ProtocolResponse {
        status_code: 0,
        latency_ms: 0,
        headers: HashMap::new(),
        body_json: Some(body_json),
        body_text,
        meta: serde_json::Value::Null,
        body_bytes: None,
    })
}

pub(crate) async fn resolve_ldap_settings_with_profiles(
    step: &Step,
    ctx: &VuContext,
) -> Result<LdapSettings> {
    let mut settings = resolve_ldap_settings_base(step, ctx, true)?;
    let step_ldap = step.ldap.as_ref();
    let cfg = ctx.ldap_defaults.as_ref();

    if let Some(pm) = &ctx.pool_manager {
        let eff = pm.resolve_step_profiles(step, &ctx.profile_defaults)?;
        if let Some(conn) = &eff.connection {
            if step.endpoint.is_none()
                && let Some(ep) = conn.spec.endpoint.as_deref()
            {
                settings.endpoint = pm.resolver.resolve_str(ep).await?;
            }
            if step_ldap.and_then(|l| l.bind_dn.as_ref()).is_none()
                && let Some(bdn) = conn.spec.bind_dn.as_deref()
            {
                settings.bind_dn = pm.resolver.resolve_str(bdn).await?;
            }
            if (settings.base_dn.is_none() || cfg.and_then(|c| c.base_dn.as_ref()).is_none())
                && let Some(base) = conn.spec.base_dn.as_deref()
            {
                settings.base_dn = Some(pm.resolver.resolve_str(base).await?);
            }
            if cfg.and_then(|c| c.pool_size).is_none()
                && let Some(max_c) = conn.spec.pool.as_ref().and_then(|p| p.max_connections)
            {
                settings.pool_size = max_c.max(1) as usize;
            }
            if cfg.and_then(|c| c.timeout.as_ref()).is_none()
                && let Some(to) = conn.spec.timeout.as_deref().and_then(parse_duration)
            {
                settings.timeout = to;
            }
        }
        if let Some(auth_src) = &eff.auth {
            let resolved_auth = pm.resolver.resolve_auth(auth_src.spec()).await?;
            match resolved_auth {
                crate::profiles::AuthProfile::Credentials { username, password }
                | crate::profiles::AuthProfile::Basic { username, password } => {
                    if step_ldap.and_then(|l| l.bind_dn.as_ref()).is_none()
                        && settings.bind_dn.is_empty()
                    {
                        settings.bind_dn = username;
                    }
                    if step_ldap.and_then(|l| l.bind_password.as_ref()).is_none() {
                        settings.bind_password = password;
                    }
                }
                _ => {}
            }
        }
        if let Some(tls_prof) = &eff.tls {
            if step_ldap.and_then(|l| l.no_tls_verify).is_none()
                && let Some(v) = tls_prof.spec.insecure_skip_verify
            {
                settings.no_tls_verify = v;
            }
            if step_ldap.and_then(|l| l.starttls).is_none()
                && let Some(v) = tls_prof.spec.starttls
            {
                settings.starttls = v;
            }
        }
    }

    if settings.endpoint.trim().is_empty() {
        anyhow::bail!(
            "LDAP step '{}' requires an 'endpoint' (or 'connection' profile / 'config.ldap.endpoint' / LDAP_URL)",
            step.name
        );
    }

    Ok(settings)
}

fn resolve_ldap_settings_base(
    step: &Step,
    ctx: &VuContext,
    allow_empty_endpoint: bool,
) -> Result<LdapSettings> {
    let env_defaults = LdapSettings::from_env();
    let cfg = ctx.ldap_defaults.as_ref();
    let step_ldap = step.ldap.as_ref();

    let raw_endpoint = step
        .endpoint
        .as_deref()
        .or(step
            .connection
            .as_deref()
            .filter(|c| !crate::engine::pool::looks_like_profile_name(c)))
        .or_else(|| cfg.and_then(|c| c.endpoint.as_deref()))
        .map(|s| ctx.interpolate(s))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(env_defaults.endpoint);

    if !allow_empty_endpoint && raw_endpoint.trim().is_empty() {
        anyhow::bail!(
            "LDAP step '{}' requires an 'endpoint' (or 'config.ldap.endpoint' / LDAP_URL)",
            step.name
        );
    }

    let bind_dn = step_ldap
        .and_then(|l| l.bind_dn.as_deref())
        .or_else(|| cfg.and_then(|c| c.bind_dn.as_deref()))
        .map(|s| ctx.interpolate(s))
        .unwrap_or(env_defaults.bind_dn);

    let bind_password = step_ldap
        .and_then(|l| l.bind_password.as_deref())
        .or_else(|| cfg.and_then(|c| c.bind_password.as_deref()))
        .map(|s| ctx.interpolate(s))
        .unwrap_or(env_defaults.bind_password);

    let base_dn = cfg
        .and_then(|c| c.base_dn.as_deref())
        .map(|s| ctx.interpolate(s))
        .filter(|s| !s.is_empty())
        .or(env_defaults.base_dn);

    let pool_size = cfg
        .and_then(|c| c.pool_size)
        .filter(|&n| n > 0)
        .unwrap_or(env_defaults.pool_size);

    let timeout = cfg
        .and_then(|c| c.timeout.as_deref())
        .map(|s| ctx.interpolate(s))
        .and_then(|s| parse_duration(&s))
        .unwrap_or(env_defaults.timeout);

    let no_tls_verify = step_ldap
        .and_then(|l| l.no_tls_verify)
        .or_else(|| cfg.and_then(|c| c.no_tls_verify))
        .unwrap_or(env_defaults.no_tls_verify);

    let starttls = step_ldap
        .and_then(|l| l.starttls)
        .or_else(|| cfg.and_then(|c| c.starttls))
        .unwrap_or(env_defaults.starttls);

    Ok(LdapSettings {
        endpoint: raw_endpoint,
        bind_dn,
        bind_password,
        base_dn,
        pool_size,
        timeout,
        no_tls_verify,
        starttls,
    })
}

fn build_ldap_url(raw_endpoint: &str, base_dn: Option<&str>) -> Result<Url> {
    let trimmed = raw_endpoint.trim();
    let normalized = if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("ldap://{}", trimmed)
    };
    let mut url =
        Url::parse(&normalized).with_context(|| format!("Invalid LDAP URL '{}'", trimmed))?;

    let path_dn = url.path().trim_start_matches('/');
    if path_dn.is_empty()
        && let Some(dn) = base_dn
        && !dn.trim().is_empty()
    {
        url.set_path(dn.trim());
    }
    Ok(url)
}

fn build_conn_settings(settings: &LdapSettings) -> LdapConnSettings {
    let mut conn = LdapConnSettings::new().set_conn_timeout(settings.timeout);
    if settings.no_tls_verify {
        tracing::warn!(
            endpoint = %settings.endpoint,
            "LDAP TLS certificate verification disabled (no_tls_verify=true)"
        );
        conn = conn.set_no_tls_verify(true);
    }
    if settings.starttls {
        conn = conn.set_starttls(true);
    }
    conn
}

async fn resolve_ldap_pool(
    ctx: &VuContext,
    parsed_url: &Url,
    settings: &LdapSettings,
    conn_settings: &LdapConnSettings,
) -> Result<Pool> {
    if let Some(pm) = &ctx.pool_manager {
        let key = format!(
            "{}|dn={}|sz={}|noverify={}|starttls={}",
            parsed_url.as_str(),
            settings.bind_dn,
            settings.pool_size,
            settings.no_tls_verify,
            settings.starttls
        );
        pm.get_ldap_pool(
            &key,
            parsed_url,
            conn_settings.clone(),
            &settings.bind_dn,
            &settings.bind_password,
            settings.pool_size,
        )
        .await
    } else {
        get_or_build_pool(parsed_url, settings, conn_settings).await
    }
}

async fn get_or_build_pool(
    url: &Url,
    settings: &LdapSettings,
    conn_settings: &LdapConnSettings,
) -> Result<Pool> {
    let mut pw_hasher = DefaultHasher::new();
    settings.bind_password.hash(&mut pw_hasher);
    let pw_hash = pw_hasher.finish();

    let key = format!(
        "{}|dn={}|pw={}|sz={}|to={}|noverify={}|starttls={}",
        url.as_str(),
        settings.bind_dn,
        pw_hash,
        settings.pool_size,
        settings.timeout.as_millis(),
        settings.no_tls_verify,
        settings.starttls,
    );

    if let Ok(pools) = ldap_pools().read()
        && let Some(existing) = pools.get(&key)
    {
        tracing::debug!(endpoint = %url, "reusing cached LDAP connection pool");
        return Ok(existing.clone());
    }

    let pool_size = NonZeroUsize::new(settings.pool_size.max(1)).expect("pool_size >= 1");
    let ldap_config = LdapConfig {
        ldap_url: url.clone(),
        bind_dn: settings.bind_dn.clone(),
        bind_password: settings.bind_password.clone(),
        connection_settings: Some(conn_settings.clone()),
    };

    tracing::debug!(
        endpoint = %url,
        pool_size = pool_size.get(),
        "building new LDAP connection pool"
    );
    let pool = build_connection_pool(ldap_config, pool_size)
        .await
        .map_err(|e| anyhow!("Failed to build LDAP connection pool for '{}': {}", url, e))?;

    if let Ok(mut pools) = ldap_pools().write() {
        pools.insert(key, pool.clone());
    }
    Ok(pool)
}

async fn borrow_pooled_client(pool: &Pool, timeout: Duration) -> Result<simple_ldap::pool::Object> {
    let res = tokio::time::timeout(timeout, pool.get())
        .await
        .map_err(|_| {
            anyhow!(
                "Timed out waiting for LDAP connection from pool ({:?})",
                timeout
            )
        })?;
    res.map_err(|e| anyhow!("Failed to acquire LDAP connection from pool: {}", e))
}

enum SearchOutcome {
    LdapError {
        code: u16,
        message: String,
        matched_dn: String,
    },
    Transport(anyhow::Error),
}

async fn collect_search_entries(
    client: &mut LdapClient,
    base_dn: &str,
    scope: Scope,
    filter: &str,
    attrs: &[String],
    page_size: Option<NonZeroU16>,
    timeout: Duration,
) -> std::result::Result<Vec<Value>, SearchOutcome> {
    let raw_filter = RawFilter(filter.to_string());
    let attrs_owned = attrs.to_vec();

    let stream_res = tokio::time::timeout(
        timeout,
        client.streaming_search(base_dn, scope, &raw_filter, attrs_owned, page_size, vec![]),
    )
    .await
    .map_err(|_| SearchOutcome::Transport(anyhow!("LDAP search timed out after {:?}", timeout)))?;

    let stream = match stream_res {
        Ok(s) => s,
        Err(err) => return Err(classify_search_error(err)),
    };
    tokio::pin!(stream);

    let mut entries = Vec::new();
    loop {
        let next_item = tokio::time::timeout(timeout, stream.next())
            .await
            .map_err(|_| {
                SearchOutcome::Transport(anyhow!(
                    "LDAP search stream timed out after {:?}",
                    timeout
                ))
            })?;
        match next_item {
            Some(Ok(record)) => {
                let entry_json = record.to_record::<Value>().map_err(|e| {
                    SearchOutcome::Transport(anyhow!("Failed to decode LDAP entry: {}", e))
                })?;
                entries.push(entry_json);
            }
            Some(Err(err)) => return Err(classify_search_error(err)),
            None => break,
        }
    }

    Ok(entries)
}

/// Runs a pooled LDAP `streaming_search`, dispatching onto `multi_thread_runtime_handle()`
/// whenever the caller is executing on a `current_thread` Tokio runtime (e.g., Actix workers).
/// This prevents `simple_ldap::stream::StreamDropWrapper::drop`'s `block_in_place` panic if
/// the search stream is dropped mid-flight on timeout, cancellation, or error.
async fn collect_search_entries_pooled(
    pool: &Pool,
    base_dn: &str,
    scope: Scope,
    filter: &str,
    attrs: &[String],
    page_size: Option<NonZeroU16>,
    timeout: Duration,
) -> Result<std::result::Result<Vec<Value>, SearchOutcome>> {
    let on_multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_multi_thread {
        let mut client = borrow_pooled_client(pool, timeout).await?;
        return Ok(collect_search_entries(
            &mut client,
            base_dn,
            scope,
            filter,
            attrs,
            page_size,
            timeout,
        )
        .await);
    }

    let pool = pool.clone();
    let base_dn = base_dn.to_string();
    let filter = filter.to_string();
    let attrs = attrs.to_vec();
    crate::engine::manager::multi_thread_runtime_handle()
        .spawn(async move {
            let mut client = borrow_pooled_client(&pool, timeout).await?;
            Ok(collect_search_entries(
                &mut client,
                &base_dn,
                scope,
                &filter,
                &attrs,
                page_size,
                timeout,
            )
            .await)
        })
        .await
        .map_err(|e| anyhow!("LDAP search worker task panicked: {e}"))?
}

fn run_search_outcome(
    outcome: std::result::Result<Vec<Value>, SearchOutcome>,
    start: Instant,
) -> Result<ProtocolResponse> {
    match outcome {
        Ok(entries) => {
            let latency_ms = start.elapsed().as_millis() as u64;
            let count = entries.len();
            let body_json = json!({
                "entries": entries,
                "count": count,
                "result_code": 0,
            });
            let body_text = serde_json::to_string(&body_json).ok();
            Ok(ProtocolResponse {
                status_code: 0,
                latency_ms,
                headers: HashMap::new(),
                body_json: Some(body_json),
                body_text,
                meta: serde_json::Value::Null,
                body_bytes: None,
            })
        }
        Err(SearchOutcome::LdapError {
            code,
            message,
            matched_dn,
        }) => {
            let latency_ms = start.elapsed().as_millis() as u64;
            Ok(ldap_error_response(code, latency_ms, &message, &matched_dn))
        }
        Err(SearchOutcome::Transport(err)) => Err(err),
    }
}

fn classify_search_error(err: SimpleLdapError) -> SearchOutcome {
    match err {
        SimpleLdapError::Query(_, LdapError::LdapResult { result }) => SearchOutcome::LdapError {
            code: result.rc as u16,
            message: result.text,
            matched_dn: result.matched,
        },
        other => SearchOutcome::Transport(anyhow!("LDAP search error: {}", other)),
    }
}

async fn authenticate_isolated(
    url: Url,
    user_dn: String,
    password: String,
    conn_settings: LdapConnSettings,
    timeout: Duration,
    start: Instant,
) -> Result<ProtocolResponse> {
    let config = LdapConfig {
        ldap_url: url,
        bind_dn: user_dn.clone(),
        bind_password: password,
        connection_settings: Some(conn_settings),
    };

    let res = tokio::time::timeout(timeout, LdapClient::new(config))
        .await
        .map_err(|_| anyhow!("LDAP authenticate timed out after {:?}", timeout))?;
    let latency_ms = start.elapsed().as_millis() as u64;

    match res {
        Ok(client) => {
            let _ = client.unbind().await;
            let body_json = json!({
                "authenticated": true,
                "user_dn": user_dn,
                "result_code": 0,
            });
            let body_text = serde_json::to_string(&body_json).ok();
            Ok(ProtocolResponse {
                status_code: 0,
                latency_ms,
                headers: HashMap::new(),
                body_json: Some(body_json),
                body_text,
                meta: serde_json::Value::Null,
                body_bytes: None,
            })
        }
        Err(SimpleLdapError::AuthenticationFailed(msg)) => {
            let rc = extract_ldap_rc(&msg);
            Ok(auth_failure_response(rc, latency_ms, &user_dn, &msg))
        }
        Err(SimpleLdapError::Connection(msg, err)) => {
            Err(anyhow!("LDAP connection failed: {}: {}", msg, err))
        }
        Err(other) => Err(anyhow!("LDAP authenticate error: {}", other)),
    }
}

fn auth_failure_response(
    code: u16,
    latency_ms: u64,
    user_dn: &str,
    message: &str,
) -> ProtocolResponse {
    let body_json = json!({
        "authenticated": false,
        "user_dn": user_dn,
        "result_code": code,
        "message": message,
    });
    ProtocolResponse {
        status_code: code,
        latency_ms,
        headers: HashMap::new(),
        body_json: Some(body_json),
        body_text: Some(message.to_string()),
        meta: serde_json::Value::Null,
        body_bytes: None,
    }
}

fn ldap_error_response(
    code: u16,
    latency_ms: u64,
    message: &str,
    matched_dn: &str,
) -> ProtocolResponse {
    let body_json = json!({
        "result_code": code,
        "message": message,
        "matched_dn": matched_dn,
    });
    ProtocolResponse {
        status_code: code,
        latency_ms,
        headers: HashMap::new(),
        body_json: Some(body_json),
        body_text: Some(message.to_string()),
        meta: serde_json::Value::Null,
        body_bytes: None,
    }
}

/// Extracts an LDAP numeric result code from an error string, defaulting to `49` (`InvalidCredentials`).
#[must_use]
pub fn extract_ldap_rc(msg: &str) -> u16 {
    if let Some(pos) = msg.find("rc=") {
        let digits: String = msg[pos + 3..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        if let Ok(code) = digits.parse::<u16>() {
            return code;
        }
    }
    let lower = msg.to_ascii_lowercase();
    if lower.contains("nosuchobject") || lower.contains("no such object") {
        32
    } else if lower.contains("insufficientaccess") || lower.contains("insufficient access") {
        50
    } else if lower.contains("unwillingtoperform") || lower.contains("unwilling to perform") {
        53
    } else if lower.contains("timelimit") {
        3
    } else if lower.contains("sizelimit") {
        4
    } else {
        49
    }
}

fn resolve_base_dn(
    ldap_cfg: Option<&LdapStepConfig>,
    settings: &LdapSettings,
    url: &Url,
    ctx: &VuContext,
) -> Result<String> {
    if let Some(raw) = ldap_cfg.and_then(|l| l.base_dn.as_deref()) {
        let interp = ctx.interpolate(raw);
        if !interp.trim().is_empty() {
            return Ok(interp);
        }
    }
    if let Some(base) = &settings.base_dn
        && !base.trim().is_empty()
    {
        return Ok(base.clone());
    }
    let path_dn = url.path().trim_start_matches('/');
    if !path_dn.is_empty() {
        return Ok(path_dn.to_string());
    }
    anyhow::bail!(
        "LDAP search requires 'ldap.base_dn', 'config.ldap.base_dn', or base DN in endpoint URL"
    )
}

fn parse_scope(raw: Option<&str>, ctx: &VuContext) -> Result<Scope> {
    match raw.map(|s| ctx.interpolate(s)) {
        None => Ok(Scope::Subtree),
        Some(s) => match s.trim().to_ascii_lowercase().as_str() {
            "" | "sub" | "subtree" => Ok(Scope::Subtree),
            "base" => Ok(Scope::Base),
            "one" | "onelevel" | "one_level" => Ok(Scope::OneLevel),
            other => Err(anyhow!(
                "Invalid LDAP scope '{}': expected 'base', 'onelevel', or 'subtree'",
                other
            )),
        },
    }
}

fn resolve_filter(
    step: &Step,
    ldap_cfg: Option<&LdapStepConfig>,
    ctx: &VuContext,
    default_filter: &str,
) -> String {
    ldap_cfg
        .and_then(|l| l.filter.as_deref())
        .or(step.query.as_deref())
        .map(|s| ctx.interpolate(s))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default_filter.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ldap_settings_debug_redacts_password() {
        let settings = LdapSettings {
            endpoint: "ldap://localhost:389".to_string(),
            bind_dn: "cn=admin,dc=example,dc=com".to_string(),
            bind_password: "super-secret-password".to_string(),
            base_dn: Some("dc=example,dc=com".to_string()),
            pool_size: 4,
            timeout: Duration::from_secs(5),
            no_tls_verify: false,
            starttls: false,
        };
        let rendered = format!("{:?}", settings);
        assert!(!rendered.contains("super-secret-password"));
        assert!(rendered.contains("[REDACTED]"));
    }

    #[test]
    fn test_is_noop_endpoint_variants() {
        assert!(is_noop_endpoint("noop"));
        assert!(is_noop_endpoint("ldap://noop"));
        assert!(is_noop_endpoint("ldaps://noop/"));
        assert!(is_noop_endpoint("NOOP://LDAP"));
        assert!(!is_noop_endpoint("ldap://localhost:389"));
    }

    #[test]
    fn test_escape_ldap_filter_value_rfc4515() {
        assert_eq!(
            escape_ldap_filter_value("a*b(c)d\\e\0"),
            "a\\2ab\\28c\\29d\\5ce\\00"
        );
    }

    #[test]
    fn test_extract_ldap_rc_codes() {
        assert_eq!(extract_ldap_rc("Bind failed: rc=49 invalid"), 49);
        assert_eq!(extract_ldap_rc("Bind failed: NoSuchObject"), 32);
        assert_eq!(extract_ldap_rc("Bind failed: InsufficientAccessRights"), 50);
        assert_eq!(extract_ldap_rc("Bind failed: unknown error"), 49);
    }

    #[tokio::test]
    async fn test_ldap_noop_and_invalid_inputs_fail_loudly() {
        let mut ctx = VuContext::new("run-ldap".to_string(), 0);
        let noop_search_step: Step = serde_yaml::from_str(
            r#"
name: noop_search
protocol: ldap
endpoint: ldap://noop
ldap:
  operation: search
  base_dn: "dc=example,dc=com"
  filter: "(uid=alice)"
"#,
        )
        .unwrap();

        let resp = LdapExecutor
            .execute(&noop_search_step, &mut ctx)
            .await
            .unwrap();
        assert_eq!(resp.status_code, 0);
        assert_eq!(resp.extract("json.count").as_deref(), Some("0"));
        assert_eq!(resp.extract("json.noop").as_deref(), Some("true"));

        let noop_auth_step: Step = serde_yaml::from_str(
            r#"
name: noop_auth
protocol: ldap
endpoint: ldap://noop
ldap:
  operation: authenticate
  user_dn: "uid=alice,dc=example,dc=com"
  password: "secret"
"#,
        )
        .unwrap();
        let auth_resp = LdapExecutor
            .execute(&noop_auth_step, &mut ctx)
            .await
            .unwrap();
        assert_eq!(auth_resp.status_code, 0);
        assert_eq!(
            auth_resp.extract("json.authenticated").as_deref(),
            Some("true")
        );

        let write_step: Step = serde_yaml::from_str(
            r#"
name: ldap_add
protocol: ldap
endpoint: ldap://noop
ldap:
  operation: add
"#,
        )
        .unwrap();
        let err = LdapExecutor
            .execute(&write_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("LDAP write operation 'add' is not yet implemented")
        );

        let bad_scope_step: Step = serde_yaml::from_str(
            r#"
name: bad_scope
protocol: ldap
endpoint: ldap://localhost:389
ldap:
  operation: search
  base_dn: "dc=example,dc=com"
  scope: cosmic
"#,
        )
        .unwrap();
        let scope_err = LdapExecutor
            .execute(&bad_scope_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(scope_err.to_string().contains("Invalid LDAP scope"));
    }
}
