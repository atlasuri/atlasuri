use crate::dsl::dsl_parser::{
    LdapAttributes, LdapDefaults, LdapModification, LdapStepConfig, Step,
};
use crate::engine::config::parse_duration;
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult, classify_anyhow_error};
use crate::engine::pool::PoolManager;
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use crate::profiles::ResolvedTlsMaterial;
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};
use simple_ldap::filter::Filter;
use simple_ldap::ldap3::{LdapConnSettings, LdapError, Mod, Scope};
use simple_ldap::pool::Pool;
use simple_ldap::{Error as SimpleLdapError, LdapClient, LdapConfig};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::Write;
use std::num::NonZeroU16;
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;
use url::Url;

pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB
pub const MAX_ALLOWED_BYTES: u64 = 1024 * 1024 * 1024; // 1 GiB

/// Resolved LDAP connection and pool settings with password redaction in `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct LdapSettings {
    pub endpoint: String,
    pub bind_dn: String,
    pub bind_password: String,
    pub base_dn: Option<String>,
    pub pool_size: usize,
    pub timeout: Duration,
    pub tls: ResolvedTlsMaterial,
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
            .field("tls", &self.tls)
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
            tls: ResolvedTlsMaterial {
                insecure_skip_verify: no_tls_verify,
                starttls,
                ..Default::default()
            },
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
    #[tracing::instrument(level = "debug", name = "atlasuri.protocol.ldap", skip_all, fields(step_name = %step.name))]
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

        if is_noop_endpoint(&settings.endpoint) || operation == "noop" {
            return execute_noop(step, ctx, &settings, &operation)
                .map_err(|e| classify_anyhow_error("ldap", e));
        }

        let parsed_url = build_ldap_url(&settings.endpoint, settings.base_dn.as_deref())
            .map_err(|e| ConnectorError::config(e.to_string()))?;
        let (max_entries, max_bytes) = resolve_guardrails(ldap_cfg, ctx.ldap_defaults.as_ref())?;

        match operation.as_str() {
            "search" => {
                let base_dn = resolve_base_dn(ldap_cfg, &settings, &parsed_url, ctx)
                    .map_err(|e| ConnectorError::config(e.to_string()))?;
                let scope = parse_scope(ldap_cfg.and_then(|l| l.scope.as_deref()), ctx)
                    .map_err(|e| ConnectorError::config(e.to_string()))?;
                let filter = resolve_filter(step, ldap_cfg, ctx, "(objectClass=*)");
                let attrs = resolve_search_attributes(ldap_cfg, ctx)?;
                let page_size = ldap_cfg.and_then(|l| l.page_size).and_then(NonZeroU16::new);

                let pool = ctx
                    .pools()
                    .get_ldap_pool(&parsed_url, &settings)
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
                    max_entries,
                    max_bytes,
                )
                .await
                .map_err(|e| classify_anyhow_error("ldap", e))?;
                run_search_outcome(outcome, start).map_err(|e| classify_anyhow_error("ldap", e))
            }
            "add" | "create" => {
                let dn = resolve_target_dn(ldap_cfg, ctx, &operation)?;
                let attrs = resolve_add_attributes(step, ldap_cfg, ctx)?;
                let pool = ctx
                    .pools()
                    .get_ldap_pool(&parsed_url, &settings)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
                let start = Instant::now();
                execute_ldap_add(&pool, &dn, attrs, settings.timeout, start, &operation)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))
            }
            "modify" | "update" => {
                let dn = resolve_target_dn(ldap_cfg, ctx, &operation)?;
                let mods = resolve_modify_operations(step, ldap_cfg, ctx)?;
                let pool = ctx
                    .pools()
                    .get_ldap_pool(&parsed_url, &settings)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
                let start = Instant::now();
                execute_ldap_modify(&pool, &dn, mods, settings.timeout, start, &operation)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))
            }
            "delete" => {
                let dn = resolve_target_dn(ldap_cfg, ctx, &operation)?;
                let pool = ctx
                    .pools()
                    .get_ldap_pool(&parsed_url, &settings)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
                let start = Instant::now();
                execute_ldap_delete(&pool, &dn, settings.timeout, start)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))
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

                    let pool = ctx
                        .pools()
                        .get_ldap_pool(&parsed_url, &settings)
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
                        Some(2),
                        DEFAULT_MAX_BYTES,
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
                        Err(SearchOutcome::Config(err)) => return Err(err),
                        Err(SearchOutcome::Transport(err)) => {
                            return Err(classify_anyhow_error("ldap", err));
                        }
                    }
                };

                authenticate_isolated(
                    parsed_url,
                    target_dn,
                    password,
                    build_conn_settings(&settings).map_err(|e| classify_anyhow_error("ldap", e))?,
                    settings.timeout,
                    start,
                )
                .await
                .map_err(|e| classify_anyhow_error("ldap", e))
            }
            "ping" => {
                let pool = ctx
                    .pools()
                    .get_ldap_pool(&parsed_url, &settings)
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
                    "rows_affected": 0,
                    "row_count": 0,
                    "rows": [],
                    "entries": [],
                    "count": 0,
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

    let target_dn = ldap_cfg
        .and_then(|l| l.dn.as_deref().or(l.user_dn.as_deref()))
        .map(|s| ctx.interpolate(s))
        .unwrap_or_default();

    let body_json = match operation {
        "authenticate" | "bind" => json!({
            "authenticated": true,
            "result_code": 0,
            "noop": true,
            "user_dn": if user_dn.is_empty() { filter } else { user_dn },
            "row_count": 0,
            "rows": [],
        }),
        "add" | "create" | "modify" | "update" | "delete" => json!({
            "ok": true,
            "operation": operation,
            "dn": target_dn,
            "result_code": 0,
            "rows_affected": 1,
            "row_count": 0,
            "rows": [],
            "entries": [],
            "count": 0,
            "noop": true,
        }),
        "ping" | "noop" => json!({
            "ok": true,
            "result_code": 0,
            "rows_affected": 0,
            "row_count": 0,
            "rows": [],
            "entries": [],
            "count": 0,
            "noop": true,
        }),
        _ => json!({
            "entries": [],
            "count": 0,
            "rows": [],
            "row_count": 0,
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
                _ => anyhow::bail!("LDAP requires credentials or basic auth"),
            }
        }
        if let Some(tls_prof) = &eff.tls {
            let mut tls = tls_prof.spec.load_resolved_material(&pm.resolver).await?;
            if step_ldap.and_then(|l| l.no_tls_verify).is_some()
                || tls_prof.spec.insecure_skip_verify.is_none()
            {
                tls.insecure_skip_verify = settings.tls.insecure_skip_verify;
            }
            if step_ldap.and_then(|l| l.starttls).is_some() || tls_prof.spec.starttls.is_none() {
                tls.starttls = settings.tls.starttls;
            }
            anyhow::ensure!(
                tls.starttls
                    || settings.endpoint.starts_with("ldaps://")
                    || is_noop_endpoint(&settings.endpoint),
                "LDAP TLS profile requires ldaps:// or STARTTLS"
            );
            settings.tls = tls;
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
        .unwrap_or(env_defaults.tls.insecure_skip_verify);

    let starttls = step_ldap
        .and_then(|l| l.starttls)
        .or_else(|| cfg.and_then(|c| c.starttls))
        .unwrap_or(env_defaults.tls.starttls);

    Ok(LdapSettings {
        endpoint: raw_endpoint,
        bind_dn,
        bind_password,
        base_dn,
        pool_size,
        timeout,
        tls: ResolvedTlsMaterial {
            insecure_skip_verify: no_tls_verify,
            starttls,
            ..Default::default()
        },
    })
}

pub(crate) fn build_ldap_url(raw_endpoint: &str, base_dn: Option<&str>) -> Result<Url> {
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

pub(crate) fn build_conn_settings(settings: &LdapSettings) -> Result<LdapConnSettings> {
    let mut conn = LdapConnSettings::new().set_conn_timeout(settings.timeout);
    let ldaps = settings.endpoint.starts_with("ldaps://");
    anyhow::ensure!(
        !(ldaps && settings.tls.starttls),
        "LDAPS and STARTTLS are mutually exclusive"
    );
    if settings.tls.starttls || ldaps {
        let config = super::connector_common::build_rustls_client_config(&settings.tls)?;
        conn = conn
            .set_starttls(settings.tls.starttls)
            .set_config(std::sync::Arc::new(config));
    }
    Ok(conn)
}

pub(crate) async fn borrow_pooled_client(
    pool: &Pool,
    timeout: Duration,
) -> Result<simple_ldap::pool::Object> {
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
    Config(ConnectorError),
    Transport(anyhow::Error),
}

#[allow(clippy::too_many_arguments)]
#[hotpath::measure]
async fn collect_search_entries(
    client: &mut LdapClient,
    base_dn: &str,
    scope: Scope,
    filter: &str,
    attrs: &[String],
    page_size: Option<NonZeroU16>,
    timeout: Duration,
    max_entries: Option<usize>,
    max_bytes: u64,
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
    let mut total_bytes: u64 = 0;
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
                if let Some(cap) = max_entries
                    && entries.len() >= cap
                {
                    return Err(SearchOutcome::Config(ConnectorError::config(format!(
                        "LDAP search exceeded max_entries ({cap})"
                    ))));
                }
                let entry_json = record.to_record::<Value>().map_err(|e| {
                    SearchOutcome::Transport(anyhow!("Failed to decode LDAP entry: {}", e))
                })?;
                let encoded_len = serde_json::to_vec(&entry_json)
                    .map_err(|e| {
                        SearchOutcome::Config(ConnectorError::config(format!(
                            "Failed to measure LDAP entry size: {e}"
                        )))
                    })?
                    .len() as u64;
                total_bytes = total_bytes.saturating_add(encoded_len);
                if total_bytes > max_bytes {
                    return Err(SearchOutcome::Config(ConnectorError::config(format!(
                        "LDAP search exceeded max_bytes ({max_bytes})"
                    ))));
                }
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
#[allow(clippy::too_many_arguments)]
async fn collect_search_entries_pooled(
    pool: &Pool,
    base_dn: &str,
    scope: Scope,
    filter: &str,
    attrs: &[String],
    page_size: Option<NonZeroU16>,
    timeout: Duration,
    max_entries: Option<usize>,
    max_bytes: u64,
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
            max_entries,
            max_bytes,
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
                max_entries,
                max_bytes,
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
                "rows": entries,
                "row_count": count,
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
        Err(SearchOutcome::Config(err)) => Err(anyhow::Error::new(err)),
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

async fn run_on_multi_thread<F, Fut, T>(label: &'static str, op: F) -> Result<T>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let on_multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_multi_thread {
        op().await
    } else {
        crate::engine::manager::multi_thread_runtime_handle()
            .spawn(op())
            .await
            .map_err(|e| anyhow!("LDAP {label} worker task panicked: {e}"))?
    }
}

#[hotpath::measure]
async fn execute_ldap_add(
    pool: &Pool,
    dn: &str,
    attrs: Vec<(String, HashSet<String>)>,
    timeout: Duration,
    start: Instant,
    operation: &str,
) -> Result<ProtocolResponse> {
    let pool_cloned = pool.clone();
    let dn_owned = dn.to_string();
    let res = run_on_multi_thread("add", move || async move {
        let client = borrow_pooled_client(&pool_cloned, timeout).await?;
        #[allow(deprecated)]
        let mut ldap = client.get_inner();
        let pairs: Vec<(String, HashSet<String>)> = attrs;
        let out = tokio::time::timeout(timeout, ldap.add(&dn_owned, pairs))
            .await
            .map_err(|_| anyhow!("LDAP add timed out after {:?}", timeout))?;
        Ok(out)
    })
    .await?;

    handle_write_result(res, start, operation, dn)
}

#[hotpath::measure]
async fn execute_ldap_modify(
    pool: &Pool,
    dn: &str,
    mods: Vec<Mod<String>>,
    timeout: Duration,
    start: Instant,
    operation: &str,
) -> Result<ProtocolResponse> {
    let pool_cloned = pool.clone();
    let dn_owned = dn.to_string();
    let res = run_on_multi_thread("modify", move || async move {
        let client = borrow_pooled_client(&pool_cloned, timeout).await?;
        #[allow(deprecated)]
        let mut ldap = client.get_inner();
        let out = tokio::time::timeout(timeout, ldap.modify(&dn_owned, mods))
            .await
            .map_err(|_| anyhow!("LDAP modify timed out after {:?}", timeout))?;
        Ok(out)
    })
    .await?;

    handle_write_result(res, start, operation, dn)
}

#[hotpath::measure]
async fn execute_ldap_delete(
    pool: &Pool,
    dn: &str,
    timeout: Duration,
    start: Instant,
) -> Result<ProtocolResponse> {
    let pool_cloned = pool.clone();
    let dn_owned = dn.to_string();
    let res = run_on_multi_thread("delete", move || async move {
        let client = borrow_pooled_client(&pool_cloned, timeout).await?;
        #[allow(deprecated)]
        let mut ldap = client.get_inner();
        let out = tokio::time::timeout(timeout, ldap.delete(&dn_owned))
            .await
            .map_err(|_| anyhow!("LDAP delete timed out after {:?}", timeout))?;
        Ok(out)
    })
    .await?;

    handle_write_result(res, start, "delete", dn)
}

fn handle_write_result(
    res: std::result::Result<simple_ldap::ldap3::LdapResult, LdapError>,
    start: Instant,
    operation: &str,
    dn: &str,
) -> Result<ProtocolResponse> {
    let latency_ms = start.elapsed().as_millis() as u64;
    match res {
        Ok(ldap_res) if ldap_res.rc == 0 => {
            let body_json = json!({
                "ok": true,
                "operation": operation,
                "dn": dn,
                "result_code": 0,
                "rows_affected": 1,
                "row_count": 0,
                "rows": [],
                "entries": [],
                "count": 0,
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
        Ok(ldap_res) => Ok(ldap_error_response(
            ldap_res.rc as u16,
            latency_ms,
            &ldap_res.text,
            &ldap_res.matched,
        )),
        Err(LdapError::LdapResult { result }) => Ok(ldap_error_response(
            result.rc as u16,
            latency_ms,
            &result.text,
            &result.matched,
        )),
        Err(err) => Err(anyhow!("LDAP {operation} error: {err}")),
    }
}

#[hotpath::measure]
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
        "rows_affected": 0,
        "row_count": 0,
        "rows": [],
        "entries": [],
        "count": 0,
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
        "ok": false,
        "result_code": code,
        "message": message,
        "matched_dn": matched_dn,
        "rows_affected": 0,
        "row_count": 0,
        "rows": [],
        "entries": [],
        "count": 0,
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

fn validate_max_bytes(value: u64) -> ConnectorResult<u64> {
    if value == 0 || value > MAX_ALLOWED_BYTES {
        return Err(ConnectorError::config(format!(
            "LDAP max_bytes must be between 1 and {MAX_ALLOWED_BYTES}, got {value}"
        )));
    }
    Ok(value)
}

fn resolve_guardrails(
    ldap_cfg: Option<&LdapStepConfig>,
    defaults: Option<&LdapDefaults>,
) -> ConnectorResult<(Option<usize>, u64)> {
    let max_entries = ldap_cfg
        .and_then(|l| l.max_entries)
        .or_else(|| defaults.and_then(|d| d.max_entries));
    if max_entries == Some(0) {
        return Err(ConnectorError::config(
            "LDAP max_entries must be at least 1",
        ));
    }
    let max_bytes = validate_max_bytes(
        ldap_cfg
            .and_then(|l| l.max_bytes)
            .or_else(|| defaults.and_then(|d| d.max_bytes))
            .unwrap_or(DEFAULT_MAX_BYTES),
    )?;
    Ok((max_entries, max_bytes))
}

fn resolve_target_dn(
    ldap_cfg: Option<&LdapStepConfig>,
    ctx: &VuContext,
    operation: &str,
) -> ConnectorResult<String> {
    let raw = ldap_cfg
        .and_then(|l| l.dn.as_deref().or(l.user_dn.as_deref()))
        .map(|s| ctx.interpolate(s))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ConnectorError::config(format!("LDAP '{operation}' operation requires 'ldap.dn'"))
        })?;
    Ok(raw)
}

fn resolve_search_attributes(
    ldap_cfg: Option<&LdapStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<String>> {
    match ldap_cfg.and_then(|l| l.attributes.as_ref()) {
        None => Ok(Vec::new()),
        Some(LdapAttributes::List(list)) => Ok(list.iter().map(|a| ctx.interpolate(a)).collect()),
        Some(LdapAttributes::Map(_)) => Err(ConnectorError::config(
            "LDAP 'search' expects 'ldap.attributes' as a list of attribute names, not a map",
        )),
    }
}

fn yaml_scalar_to_ldap_string(val: &serde_yaml::Value, ctx: &VuContext) -> ConnectorResult<String> {
    match val {
        serde_yaml::Value::String(s) => Ok(ctx.interpolate(s)),
        serde_yaml::Value::Number(n) => Ok(n.to_string()),
        serde_yaml::Value::Bool(b) => Ok(b.to_string()),
        serde_yaml::Value::Null => Err(ConnectorError::config(
            "LDAP attribute values cannot be null",
        )),
        other => Err(ConnectorError::config(format!(
            "Unsupported LDAP attribute value type: {other:?}"
        ))),
    }
}

fn yaml_value_to_hashset(
    val: &serde_yaml::Value,
    ctx: &VuContext,
) -> ConnectorResult<HashSet<String>> {
    match val {
        serde_yaml::Value::Sequence(items) => {
            let mut set = HashSet::with_capacity(items.len());
            for item in items {
                set.insert(yaml_scalar_to_ldap_string(item, ctx)?);
            }
            Ok(set)
        }
        scalar => {
            let mut set = HashSet::with_capacity(1);
            set.insert(yaml_scalar_to_ldap_string(scalar, ctx)?);
            Ok(set)
        }
    }
}

fn resolve_add_attributes(
    step: &Step,
    ldap_cfg: Option<&LdapStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<(String, HashSet<String>)>> {
    let map: HashMap<String, serde_yaml::Value> = if let Some(entry) =
        ldap_cfg.and_then(|l| l.entry.as_ref())
    {
        entry.clone()
    } else if let Some(LdapAttributes::Map(attrs)) = ldap_cfg.and_then(|l| l.attributes.as_ref()) {
        attrs.clone()
    } else if let Some(serde_yaml::Value::Mapping(m)) = &step.body {
        let mut out = HashMap::with_capacity(m.len());
        for (k, v) in m {
            let key = k
                .as_str()
                .ok_or_else(|| ConnectorError::config("LDAP body keys must be strings"))?
                .to_string();
            out.insert(key, v.clone());
        }
        out
    } else {
        return Err(ConnectorError::config(
            "LDAP 'add'/'create' requires 'ldap.entry', 'ldap.attributes' map, or 'body' map",
        ));
    };

    if map.is_empty() {
        return Err(ConnectorError::config(
            "LDAP 'add'/'create' requires at least one attribute",
        ));
    }

    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut pairs = Vec::with_capacity(keys.len());
    for raw_key in keys {
        let attr_name = ctx.interpolate(raw_key).trim().to_string();
        if attr_name.is_empty() {
            return Err(ConnectorError::config(
                "LDAP attribute name must not be empty",
            ));
        }
        let values = yaml_value_to_hashset(&map[raw_key], ctx)?;
        if values.is_empty() {
            return Err(ConnectorError::config(format!(
                "LDAP 'add' attribute '{attr_name}' must have at least one value"
            )));
        }
        pairs.push((attr_name, values));
    }
    Ok(pairs)
}

fn resolve_modify_operations(
    step: &Step,
    ldap_cfg: Option<&LdapStepConfig>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<Mod<String>>> {
    if let Some(mods) = ldap_cfg.and_then(|l| l.modifications.as_ref()) {
        if mods.is_empty() {
            return Err(ConnectorError::config(
                "LDAP 'modify'/'update' requires non-empty 'ldap.modifications'",
            ));
        }
        return mods
            .iter()
            .map(|m| build_ldap_mod(m, ctx))
            .collect::<ConnectorResult<Vec<_>>>();
    }

    if let Some(entry) = ldap_cfg.and_then(|l| l.entry.as_ref()) {
        return map_to_replace_mods(entry, ctx);
    }
    if let Some(LdapAttributes::Map(attrs)) = ldap_cfg.and_then(|l| l.attributes.as_ref()) {
        return map_to_replace_mods(attrs, ctx);
    }
    if let Some(serde_yaml::Value::Mapping(m)) = &step.body {
        let mut map = HashMap::with_capacity(m.len());
        for (k, v) in m {
            let key = k
                .as_str()
                .ok_or_else(|| ConnectorError::config("LDAP body keys must be strings"))?
                .to_string();
            map.insert(key, v.clone());
        }
        return map_to_replace_mods(&map, ctx);
    }

    Err(ConnectorError::config(
        "LDAP 'modify'/'update' requires 'ldap.modifications', 'ldap.entry', 'ldap.attributes' map, or 'body' map",
    ))
}

fn map_to_replace_mods(
    map: &HashMap<String, serde_yaml::Value>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<Mod<String>>> {
    if map.is_empty() {
        return Err(ConnectorError::config(
            "LDAP 'modify'/'update' requires at least one attribute",
        ));
    }
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut mods = Vec::with_capacity(keys.len());
    for raw_key in keys {
        let attr_name = ctx.interpolate(raw_key).trim().to_string();
        if attr_name.is_empty() {
            return Err(ConnectorError::config(
                "LDAP modification attribute name must not be empty",
            ));
        }
        let values = yaml_value_to_hashset(&map[raw_key], ctx)?;
        mods.push(Mod::Replace(attr_name, values));
    }
    Ok(mods)
}

fn build_ldap_mod(m: &LdapModification, ctx: &VuContext) -> ConnectorResult<Mod<String>> {
    let attr = ctx.interpolate(&m.attribute).trim().to_string();
    if attr.is_empty() {
        return Err(ConnectorError::config(
            "LDAP modification 'attribute' must not be empty",
        ));
    }
    let op = ctx.interpolate(&m.op).trim().to_ascii_lowercase();
    let mut set = HashSet::new();
    if let Some(v) = &m.value {
        for s in yaml_value_to_hashset(v, ctx)? {
            set.insert(s);
        }
    }
    if let Some(vals) = &m.values {
        for v in vals {
            set.insert(yaml_scalar_to_ldap_string(v, ctx)?);
        }
    }

    match op.as_str() {
        "add" => {
            if set.is_empty() {
                return Err(ConnectorError::config(format!(
                    "LDAP modify 'add' for attribute '{attr}' requires 'value' or 'values'"
                )));
            }
            Ok(Mod::Add(attr, set))
        }
        "replace" => Ok(Mod::Replace(attr, set)),
        "delete" => Ok(Mod::Delete(attr, set)),
        "increment" => {
            if set.len() != 1 {
                return Err(ConnectorError::config(format!(
                    "LDAP modify 'increment' for attribute '{attr}' requires exactly one integer 'value'"
                )));
            }
            let val = set.into_iter().next().unwrap_or_default();
            if val.trim().parse::<i64>().is_err() {
                return Err(ConnectorError::config(format!(
                    "LDAP modify 'increment' for attribute '{attr}' requires an integer value, got '{val}'"
                )));
            }
            Ok(Mod::Increment(attr, val))
        }
        other => Err(ConnectorError::config(format!(
            "Unsupported LDAP modification op '{other}': expected add, replace, delete, or increment"
        ))),
    }
}

/// Streams an LDAP search query into NDJSON lines for `source: ldap` `data_sources`.
#[allow(clippy::too_many_arguments)]
#[hotpath::measure]
pub async fn stream_ldap_search_to_ndjson<W: Write>(
    pm: &PoolManager,
    env: &str,
    connection: &str,
    base_dn_override: Option<&str>,
    scope_override: Option<&str>,
    filter_override: Option<&str>,
    attributes_override: Option<&[String]>,
    page_size: Option<u16>,
    max_bytes: Option<u64>,
    max_rows: Option<usize>,
    auth_profile_override: Option<&str>,
    tls_profile_override: Option<&str>,
    defaults: Option<&LdapDefaults>,
    writer: &mut W,
) -> ConnectorResult<(u64, u64)> {
    let mut synthetic = Step {
        name: "data_source.ldap".to_string(),
        protocol: Some("ldap".to_string()),
        connection: Some(connection.to_string()),
        auth_profile: auth_profile_override.map(str::to_string),
        tls_profile: tls_profile_override.map(str::to_string),
        ldap: Some(LdapStepConfig {
            operation: Some("search".to_string()),
            base_dn: base_dn_override.map(str::to_string),
            scope: scope_override.map(str::to_string),
            filter: filter_override.map(str::to_string),
            attributes: attributes_override.map(|a| LdapAttributes::List(a.to_vec())),
            page_size,
            max_entries: max_rows,
            max_bytes,
            ..Default::default()
        }),
        ..Default::default()
    };
    if !crate::engine::pool::looks_like_profile_name(connection) {
        synthetic.connection = None;
        synthetic.endpoint = Some(connection.to_string());
    }

    let mut ctx = VuContext::new("data_source".to_string(), 0);
    ctx.env = env.to_string();
    ctx.ldap_defaults = defaults.cloned();
    ctx.pool_manager = Some(std::sync::Arc::new(PoolManager::new(
        pm.scope,
        pm.env.clone(),
        std::sync::Arc::clone(&pm.registry),
    )));
    // Use the caller's PoolManager for profile/pool resolution.
    let settings = {
        let mut temp_ctx = VuContext::new("data_source".to_string(), 0);
        temp_ctx.env = env.to_string();
        temp_ctx.ldap_defaults = defaults.cloned();
        // Resolve profiles via caller PoolManager
        let eff = pm
            .resolve_step_profiles(&synthetic, &temp_ctx.profile_defaults)
            .map_err(|e| classify_anyhow_error("ldap", e))?;
        let mut s = resolve_ldap_settings_base(&synthetic, &temp_ctx, true)
            .map_err(|e| classify_anyhow_error("ldap", e))?;
        if let Some(conn) = &eff.connection {
            if synthetic.endpoint.is_none()
                && let Some(ep) = conn.spec.endpoint.as_deref()
            {
                s.endpoint = pm
                    .resolver
                    .resolve_str(ep)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
            }
            if let Some(bdn) = conn.spec.bind_dn.as_deref()
                && s.bind_dn.is_empty()
            {
                s.bind_dn = pm
                    .resolver
                    .resolve_str(bdn)
                    .await
                    .map_err(|e| classify_anyhow_error("ldap", e))?;
            }
            if s.base_dn.is_none()
                && let Some(base) = conn.spec.base_dn.as_deref()
            {
                s.base_dn = Some(
                    pm.resolver
                        .resolve_str(base)
                        .await
                        .map_err(|e| classify_anyhow_error("ldap", e))?,
                );
            }
            if let Some(max_c) = conn.spec.pool.as_ref().and_then(|p| p.max_connections) {
                s.pool_size = max_c.max(1) as usize;
            }
            if let Some(to) = conn.spec.timeout.as_deref().and_then(parse_duration) {
                s.timeout = to;
            }
        }
        if let Some(auth_src) = &eff.auth {
            match pm
                .resolver
                .resolve_auth(auth_src.spec())
                .await
                .map_err(|e| classify_anyhow_error("ldap", e))?
            {
                crate::profiles::AuthProfile::Credentials { username, password }
                | crate::profiles::AuthProfile::Basic { username, password } => {
                    if s.bind_dn.is_empty() {
                        s.bind_dn = username;
                    }
                    if s.bind_password.is_empty() {
                        s.bind_password = password;
                    }
                }
                _ => {
                    return Err(ConnectorError::config(
                        "LDAP data_source requires 'credentials' or 'basic' auth profile",
                    ));
                }
            }
        }
        if let Some(tls_prof) = &eff.tls {
            let mut tls = tls_prof
                .spec
                .load_resolved_material(&pm.resolver)
                .await
                .map_err(|e| classify_anyhow_error("ldap", e))?;
            if tls_prof.spec.insecure_skip_verify.is_none() {
                tls.insecure_skip_verify = s.tls.insecure_skip_verify;
            }
            if tls_prof.spec.starttls.is_none() {
                tls.starttls = s.tls.starttls;
            }
            s.tls = tls;
        }
        s
    };

    if settings.endpoint.trim().is_empty() {
        return Err(ConnectorError::config(
            "LDAP data_source requires 'connection' endpoint/profile or 'config.ldap.endpoint'",
        ));
    }

    let parsed_url = build_ldap_url(&settings.endpoint, settings.base_dn.as_deref())
        .map_err(|e| ConnectorError::config(e.to_string()))?;
    let ldap_cfg = synthetic.ldap.as_ref();
    let base_dn = resolve_base_dn(ldap_cfg, &settings, &parsed_url, &ctx)
        .map_err(|e| ConnectorError::config(e.to_string()))?;
    let scope = parse_scope(ldap_cfg.and_then(|l| l.scope.as_deref()), &ctx)
        .map_err(|e| ConnectorError::config(e.to_string()))?;
    let filter = resolve_filter(&synthetic, ldap_cfg, &ctx, "(objectClass=*)");
    let attrs = resolve_search_attributes(ldap_cfg, &ctx)?;
    let (resolved_max_entries, resolved_max_bytes) = resolve_guardrails(ldap_cfg, defaults)?;
    let page_sz = page_size.and_then(NonZeroU16::new);

    let pool = pm
        .get_ldap_pool(&parsed_url, &settings)
        .await
        .map_err(|e| classify_anyhow_error("ldap", e))?;
    let outcome = collect_search_entries_pooled(
        &pool,
        &base_dn,
        scope,
        &filter,
        &attrs,
        page_sz,
        settings.timeout,
        resolved_max_entries,
        resolved_max_bytes,
    )
    .await
    .map_err(|e| classify_anyhow_error("ldap", e))?;

    let entries = match outcome {
        Ok(list) => list,
        Err(SearchOutcome::LdapError { code, message, .. }) => {
            return Err(ConnectorError::protocol(
                "ldap",
                Some(code),
                format!("LDAP data_source search failed (rc={code}): {message}"),
            ));
        }
        Err(SearchOutcome::Config(err)) => return Err(err),
        Err(SearchOutcome::Transport(err)) => return Err(classify_anyhow_error("ldap", err)),
    };

    let mut rows_written: u64 = 0;
    let mut bytes_written: u64 = 0;
    for entry in &entries {
        let line = serde_json::to_vec(entry).map_err(|e| {
            ConnectorError::config(format!("Failed to serialize LDAP data_source entry: {e}"))
        })?;
        writer
            .write_all(&line)
            .and_then(|_| writer.write_all(b"\n"))
            .map_err(|e| {
                ConnectorError::transport(
                    "ldap",
                    format!("Failed to write LDAP NDJSON row: {e}"),
                    Some(anyhow!(e)),
                )
            })?;
        rows_written += 1;
        bytes_written = bytes_written.saturating_add(line.len() as u64 + 1);
    }
    Ok((rows_written, bytes_written))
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
            tls: Default::default(),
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

        let write_noop_step: Step = serde_yaml::from_str(
            r#"
name: ldap_add_noop
protocol: ldap
endpoint: ldap://noop
ldap:
  operation: add
  dn: "uid=alice,dc=example,dc=com"
"#,
        )
        .unwrap();
        let write_noop_resp = LdapExecutor
            .execute(&write_noop_step, &mut ctx)
            .await
            .unwrap();
        assert_eq!(write_noop_resp.status_code, 0);
        assert_eq!(
            write_noop_resp.extract("json.rows_affected").as_deref(),
            Some("1")
        );
        assert_eq!(
            write_noop_resp.extract("json.noop").as_deref(),
            Some("true")
        );

        let missing_dn_step: Step = serde_yaml::from_str(
            r#"
name: ldap_add_missing_dn
protocol: ldap
endpoint: ldap://localhost:389
ldap:
  operation: add
  entry:
    cn: "Alice"
"#,
        )
        .unwrap();
        let err = LdapExecutor
            .execute(&missing_dn_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("requires 'ldap.dn'"), "{err}");

        let missing_attrs_step: Step = serde_yaml::from_str(
            r#"
name: ldap_add_missing_attrs
protocol: ldap
endpoint: ldap://localhost:389
ldap:
  operation: create
  dn: "uid=alice,dc=example,dc=com"
"#,
        )
        .unwrap();
        let err = LdapExecutor
            .execute(&missing_attrs_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("requires 'ldap.entry'"), "{err}");

        let bad_mod_op_step: Step = serde_yaml::from_str(
            r#"
name: ldap_bad_mod_op
protocol: ldap
endpoint: ldap://localhost:389
ldap:
  operation: modify
  dn: "uid=alice,dc=example,dc=com"
  modifications:
    - op: upsert
      attribute: mail
      value: "a@b.com"
"#,
        )
        .unwrap();
        let mod_err = LdapExecutor
            .execute(&bad_mod_op_step, &mut ctx)
            .await
            .unwrap_err();
        assert!(
            mod_err
                .to_string()
                .contains("Unsupported LDAP modification op"),
            "{mod_err}"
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
