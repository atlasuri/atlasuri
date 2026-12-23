//! Pure-Rust Apache Solr / SolrCloud connector over `PoolManager`'s shared `reqwest::Client`.
//!
//! Supports single-node and multi-node round-robin/cooldown routing (with SolrCloud internal
//! ZooKeeper routing), Basic/Bearer/OAuth2 auth with single-retry 401 token refresh, TLS/mTLS,
//! `/select` queries with facets and `cursorMark`, `/update` JSON/XML writes, atomic field
//! updates (`set`, `add`, `add-distinct`, `inc`, `remove`), delete by ID/query, configurable
//! commit modes (default `softCommit=true`), bounded response streaming, `noop` mode, live
//! `--probe` checks, and `cursorMark` streaming into `MappedDataSource` temp files.

use crate::dsl::dsl_parser::{SolrDefaults, SolrStepConfig, Step};
use crate::engine::config::parse_duration;
use crate::engine::context::VuContext;
use crate::engine::error::{ConnectorError, ConnectorResult};
use crate::engine::pool::{
    PoolManager, ResolvedAuthSource, ResolvedEffectiveProfiles, ResolvedHttpAuth, SolrNodeRing,
    default_shared_http_client,
};
use crate::engine::protocol::{ProtocolExecutor, ProtocolResponse};
use crate::profiles::{ConnectionProtocol, HttpCookieMode, redact_text_secrets};
use async_trait::async_trait;
use reqwest::Method;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PROTOCOL_NAME: &str = "solr";
pub const DEFAULT_MAX_BYTES: usize = 10 * 1024 * 1024; // 10 MiB
pub const MIN_MAX_BYTES: usize = 1024;
pub const MAX_ALLOWED_BYTES: usize = 1024 * 1024 * 1024; // 1 GiB
pub const MAX_ALLOWED_ROWS: usize = 10_000_000;
pub const DEFAULT_UNHEALTHY_COOLDOWN_MS: u64 = 10_000;
pub const DEFAULT_COMMIT_WITHIN_MS: u64 = 1_000;
pub const DEFAULT_STREAM_PAGE_SIZE: usize = 500;
pub const DEFAULT_STREAM_SORT: &str = "id asc";

/// Returns `true` when the configured endpoint selects local non-failing no-op mode.
#[must_use]
pub fn is_noop_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim().trim_end_matches('/').to_ascii_lowercase();
    matches!(
        trimmed.as_str(),
        "noop" | "solr://noop" | "solrcloud://noop" | "http://noop" | "https://noop"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitMode {
    Soft,
    Hard,
    CommitWithin(u64),
    None,
}

impl CommitMode {
    fn label(self) -> String {
        match self {
            Self::Soft => "soft".to_string(),
            Self::Hard => "hard".to_string(),
            Self::CommitWithin(ms) => format!("commit_within:{ms}ms"),
            Self::None => "none".to_string(),
        }
    }

    fn push_query_params(self, params: &mut Vec<(String, String)>) {
        match self {
            Self::Soft => params.push(("softCommit".to_string(), "true".to_string())),
            Self::Hard => params.push(("commit".to_string(), "true".to_string())),
            Self::CommitWithin(ms) => params.push(("commitWithin".to_string(), ms.to_string())),
            Self::None => {}
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SolrOperation {
    Select,
    Update,
    AtomicUpdate,
    DeleteById,
    DeleteByQuery,
    Commit,
    Ping,
    Noop,
}

impl SolrOperation {
    fn parse(raw: Option<&str>, step_cfg: Option<&SolrStepConfig>) -> ConnectorResult<Self> {
        let normalized = raw
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        match normalized.as_deref() {
            None => {
                if let Some(cfg) = step_cfg {
                    if cfg.doc.is_some() || cfg.docs.is_some() || cfg.xml.is_some() {
                        return Ok(Self::Update);
                    }
                    if cfg.set.is_some()
                        || cfg.add.is_some()
                        || cfg.add_distinct.is_some()
                        || cfg.inc.is_some()
                        || cfg.remove.is_some()
                    {
                        return Ok(Self::AtomicUpdate);
                    }
                    if cfg.delete_query.is_some() {
                        return Ok(Self::DeleteByQuery);
                    }
                    if cfg.id.is_some() || cfg.ids.is_some() {
                        return Ok(Self::DeleteById);
                    }
                }
                Ok(Self::Select)
            }
            Some("select" | "query" | "search" | "get") => Ok(Self::Select),
            Some("update" | "add" | "upsert" | "index" | "post" | "put") => Ok(Self::Update),
            Some("atomic_update" | "atomic" | "patch") => Ok(Self::AtomicUpdate),
            Some("delete") => {
                if step_cfg.is_some_and(|c| c.delete_query.is_some()) {
                    Ok(Self::DeleteByQuery)
                } else {
                    Ok(Self::DeleteById)
                }
            }
            Some("delete_by_id") => Ok(Self::DeleteById),
            Some("delete_by_query") => Ok(Self::DeleteByQuery),
            Some("commit") => Ok(Self::Commit),
            Some("ping" | "health") => Ok(Self::Ping),
            Some("noop") => Ok(Self::Noop),
            Some(other) => Err(ConnectorError::config(format!(
                "unsupported solr operation '{other}': expected select, update, atomic_update, delete, delete_by_id, delete_by_query, commit, ping, or noop"
            ))),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Select => "select",
            Self::Update => "update",
            Self::AtomicUpdate => "atomic_update",
            Self::DeleteById => "delete_by_id",
            Self::DeleteByQuery => "delete_by_query",
            Self::Commit => "commit",
            Self::Ping => "ping",
            Self::Noop => "noop",
        }
    }
}

struct PreparedSolrClient {
    endpoints: Vec<String>,
    collection: Option<String>,
    default_headers: HashMap<String, String>,
    timeout: Option<Duration>,
    unhealthy_cooldown_ms: u64,
    max_bytes: usize,
    max_rows: Option<usize>,
    http_client: reqwest::Client,
    ring: Arc<SolrNodeRing>,
    auth_source: Option<ResolvedAuthSource>,
    resolved_auth: Option<ResolvedHttpAuth>,
    env: String,
    secrets_to_register: Vec<String>,
    profiles: Option<ResolvedEffectiveProfiles>,
}

struct RawSolrResponse {
    status_code: u16,
    latency_ms: u64,
    headers: HashMap<String, String>,
    bytes: Vec<u8>,
    endpoint: String,
    url: String,
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn validate_max_bytes(raw: Option<usize>) -> ConnectorResult<usize> {
    let val = raw.unwrap_or(DEFAULT_MAX_BYTES);
    if !(MIN_MAX_BYTES..=MAX_ALLOWED_BYTES).contains(&val) {
        return Err(ConnectorError::config(format!(
            "solr max_bytes {val} must be between {MIN_MAX_BYTES} and {MAX_ALLOWED_BYTES}"
        )));
    }
    Ok(val)
}

fn validate_max_rows(raw: Option<usize>) -> ConnectorResult<Option<usize>> {
    if let Some(val) = raw
        && !(1..=MAX_ALLOWED_ROWS).contains(&val)
    {
        return Err(ConnectorError::config(format!(
            "solr max_rows {val} must be between 1 and {MAX_ALLOWED_ROWS}"
        )));
    }
    Ok(raw)
}

fn resolve_commit_mode(
    step_cfg: Option<&SolrStepConfig>,
    defaults: Option<&SolrDefaults>,
) -> ConnectorResult<CommitMode> {
    let commit = step_cfg
        .and_then(|c| c.commit)
        .or_else(|| defaults.and_then(|d| d.commit));
    let commit_within = step_cfg
        .and_then(|c| c.commit_within_ms)
        .or_else(|| defaults.and_then(|d| d.commit_within_ms));
    let soft_commit = step_cfg
        .and_then(|c| c.soft_commit)
        .or_else(|| defaults.and_then(|d| d.soft_commit));
    let mode_str = step_cfg
        .and_then(|c| c.commit_mode.as_deref())
        .or_else(|| defaults.and_then(|d| d.commit_mode.as_deref()));

    if commit == Some(true) {
        return Ok(CommitMode::Hard);
    }
    if let Some(ms) = commit_within {
        if ms == 0 {
            return Err(ConnectorError::config(
                "solr commit_within_ms must be greater than 0",
            ));
        }
        return Ok(CommitMode::CommitWithin(ms));
    }
    if soft_commit == Some(true) {
        return Ok(CommitMode::Soft);
    }
    if let Some(raw) = mode_str.map(str::trim).filter(|s| !s.is_empty()) {
        return match raw.to_ascii_lowercase().as_str() {
            "soft" | "soft_commit" | "softcommit" => Ok(CommitMode::Soft),
            "hard" | "commit" => Ok(CommitMode::Hard),
            "commit_within" | "commitwithin" => {
                Ok(CommitMode::CommitWithin(DEFAULT_COMMIT_WITHIN_MS))
            }
            "none" | "false" | "off" => Ok(CommitMode::None),
            other => Err(ConnectorError::config(format!(
                "invalid solr commit_mode '{other}': expected 'soft', 'hard', 'commit_within', or 'none'"
            ))),
        };
    }
    if soft_commit == Some(false) || commit == Some(false) {
        return Ok(CommitMode::None);
    }
    Ok(CommitMode::Soft)
}

fn normalize_endpoint_url(raw: &str) -> ConnectorResult<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(ConnectorError::config("solr endpoint must not be empty"));
    }
    let parsed = url::Url::parse(trimmed).map_err(|e| {
        ConnectorError::config(format!("invalid solr endpoint URL '{trimmed}': {e}"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ConnectorError::config(format!(
            "unsupported solr URL scheme '{}': expected http or https",
            parsed.scheme()
        )));
    }
    if parsed.host_str().is_none() {
        return Err(ConnectorError::config(format!(
            "solr endpoint URL '{trimmed}' must include a host"
        )));
    }
    let mut url_str = trimmed.to_string();
    if parsed.path().is_empty() || parsed.path() == "/" {
        url_str.push_str("/solr");
    }
    Ok(url_str)
}

/// Builds a normalized Solr request URL for a collection handler or cluster admin path.
pub(crate) fn build_solr_url(
    base_endpoint: &str,
    collection: Option<&str>,
    handler: &str,
) -> ConnectorResult<String> {
    let base = normalize_endpoint_url(base_endpoint)?;
    let handler_clean = handler.trim().trim_start_matches('/');
    if handler_clean.is_empty() {
        return Err(ConnectorError::config("solr handler must not be empty"));
    }
    let mut parsed = url::Url::parse(&base)
        .map_err(|e| ConnectorError::config(format!("invalid solr base URL '{base}': {e}")))?;
    {
        let mut segments = parsed.path_segments_mut().map_err(|()| {
            ConnectorError::config(format!("solr URL '{base}' cannot be a base URL"))
        })?;
        segments.pop_if_empty();
        if let Some(coll) = collection.map(str::trim).filter(|s| !s.is_empty()) {
            segments.push(coll);
        }
        for seg in handler_clean.split('/') {
            if !seg.is_empty() {
                segments.push(seg);
            }
        }
    }
    Ok(parsed.to_string())
}

fn collect_endpoints(
    step: &Step,
    conn_spec: Option<&crate::profiles::ConnectionProfile>,
    defaults: Option<&SolrDefaults>,
    ctx: &VuContext,
) -> ConnectorResult<Vec<String>> {
    let mut raw_list = Vec::new();
    if let Some(ep) = step
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        raw_list.push(ctx.interpolate(ep));
    } else if let Some(conn) = conn_spec {
        if let Some(eps) = &conn.endpoints
            && !eps.is_empty()
        {
            for ep in eps {
                raw_list.push(ctx.interpolate(ep));
            }
        } else if let Some(ep) = conn
            .base_url
            .as_deref()
            .or(conn.endpoint.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            raw_list.push(ctx.interpolate(ep));
        }
    } else if let Some(defs) = defaults {
        if let Some(eps) = &defs.endpoints
            && !eps.is_empty()
        {
            for ep in eps {
                raw_list.push(ctx.interpolate(ep));
            }
        } else if let Some(ep) = defs
            .base_url
            .as_deref()
            .or(defs.endpoint.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            raw_list.push(ctx.interpolate(ep));
        }
    }

    if raw_list.is_empty() {
        return Err(ConnectorError::config(
            "solr requires an endpoint via connection profile ('base_url', 'endpoint', or 'endpoints'), step 'endpoint', or config.solr",
        ));
    }

    let mut normalized = Vec::with_capacity(raw_list.len());
    for raw in raw_list {
        normalized.push(normalize_endpoint_url(&raw)?);
    }
    Ok(normalized)
}

fn push_auth_secrets(auth: &ResolvedHttpAuth, out: &mut Vec<String>) {
    match auth {
        ResolvedHttpAuth::Header {
            value, raw_token, ..
        } => {
            if let Some(tok) = raw_token
                && !tok.is_empty()
            {
                out.push(tok.clone());
            }
            if !value.is_empty() {
                out.push(value.clone());
            }
        }
        ResolvedHttpAuth::QueryParam { value, .. } => {
            if !value.is_empty() {
                out.push(value.clone());
            }
        }
    }
}

fn apply_auth(
    mut req: reqwest::RequestBuilder,
    auth: Option<&ResolvedHttpAuth>,
) -> reqwest::RequestBuilder {
    if let Some(auth) = auth {
        match auth {
            ResolvedHttpAuth::Header { name, value, .. } => {
                req = req.header(name.as_str(), value.as_str());
            }
            ResolvedHttpAuth::QueryParam { name, value } => {
                req = req.query(&[(name.as_str(), value.as_str())]);
            }
        }
    }
    req
}

async fn prepare_client(
    step: &Step,
    ctx: &VuContext,
    defaults: Option<&SolrDefaults>,
    require_collection: bool,
) -> ConnectorResult<PreparedSolrClient> {
    let step_cfg = step.solr.as_ref();
    let max_bytes = validate_max_bytes(
        step_cfg
            .and_then(|c| c.max_bytes)
            .or_else(|| defaults.and_then(|d| d.max_bytes)),
    )?;
    let max_rows = validate_max_rows(
        step_cfg
            .and_then(|c| c.max_rows)
            .or_else(|| defaults.and_then(|d| d.max_rows)),
    )?;
    let unhealthy_cooldown_ms = defaults
        .and_then(|d| d.unhealthy_cooldown_ms)
        .unwrap_or(DEFAULT_UNHEALTHY_COOLDOWN_MS);

    let mut default_headers = HashMap::new();
    let mut secrets_to_register = Vec::new();

    if let Some(pm) = ctx.pool_manager.as_deref() {
        let profiles = pm
            .resolve_step_profiles(step, &ctx.profile_defaults)
            .map_err(|e| ConnectorError::config(e.to_string()))?;
        let conn_spec = profiles.connection.as_ref().map(|c| &c.spec);
        if let Some(conn) = conn_spec
            && conn.protocol != ConnectionProtocol::Solr
        {
            return Err(ConnectorError::config(format!(
                "connection profile '{}' uses protocol '{}', expected 'solr'",
                profiles
                    .connection
                    .as_ref()
                    .map(|c| c.name.as_str())
                    .unwrap_or_default(),
                conn.protocol.as_str()
            )));
        }

        let endpoints = collect_endpoints(step, conn_spec, defaults, ctx)?;
        let collection = step_cfg
            .and_then(|c| c.collection.as_deref())
            .or_else(|| conn_spec.and_then(|c| c.collection.as_deref()))
            .or_else(|| defaults.and_then(|d| d.collection.as_deref()))
            .map(|s| ctx.interpolate(s))
            .filter(|s| !s.trim().is_empty());
        if require_collection && collection.is_none() {
            return Err(ConnectorError::config(
                "solr operation requires 'collection' on the step, connection profile, or config.solr",
            ));
        }

        if let Some(hdrs) = conn_spec.and_then(|c| c.headers.as_ref()) {
            for (k, v) in hdrs {
                default_headers.insert(k.clone(), ctx.interpolate(v));
            }
        }
        if let Some(hdrs) = step.headers.as_ref() {
            for (k, v) in hdrs {
                default_headers.insert(k.clone(), ctx.interpolate(v));
            }
        }

        let timeout_str = step_cfg
            .and_then(|c| c.timeout.as_deref())
            .or(step.timeout.as_deref())
            .or_else(|| conn_spec.and_then(|c| c.timeout.as_deref()))
            .or_else(|| defaults.and_then(|d| d.timeout.as_deref()));
        let timeout = match timeout_str {
            Some(raw) => {
                let parsed = parse_duration(raw.trim()).ok_or_else(|| {
                    ConnectorError::config(format!("invalid solr timeout '{raw}'"))
                })?;
                if parsed.is_zero() {
                    return Err(ConnectorError::config("solr timeout must be positive"));
                }
                Some(parsed)
            }
            None => None,
        };

        let isolated = step
            .isolated_client
            .unwrap_or(ctx.profile_defaults.isolated_client);
        let pool_cfg = conn_spec.and_then(|c| c.pool.as_ref());
        let http_client = if isolated {
            pm.build_isolated_http_client(None, profiles.tls.as_ref(), pool_cfg, timeout)
                .await
                .map_err(|e| {
                    ConnectorError::config(format!(
                        "failed to build isolated solr HTTP client: {e}"
                    ))
                })?
        } else {
            pm.get_shared_http_client(
                profiles.tls.as_ref(),
                pool_cfg,
                timeout,
                HttpCookieMode::None,
            )
            .await
            .map_err(|e| {
                ConnectorError::config(format!("failed to acquire shared solr HTTP client: {e}"))
            })?
        };
        let ring = pm
            .get_solr_ring(&endpoints)
            .map_err(|e| ConnectorError::config(e.to_string()))?;

        let auth_source = profiles.auth.clone();
        let resolved_auth = if let Some(auth_src) = &auth_source {
            let resolved = pm
                .resolve_http_auth(auth_src, &profiles.env)
                .await
                .map_err(|e| {
                    ConnectorError::auth(
                        PROTOCOL_NAME,
                        false,
                        format!("failed to acquire solr auth token: {e}"),
                    )
                })?;
            push_auth_secrets(&resolved, &mut secrets_to_register);
            Some(resolved)
        } else {
            None
        };

        // Register any embedded URL passwords as secrets too.
        for ep in &endpoints {
            if let Ok(parsed) = url::Url::parse(ep)
                && let Some(pw) = parsed.password()
                && !pw.is_empty()
            {
                secrets_to_register.push(pw.to_string());
            }
        }

        return Ok(PreparedSolrClient {
            endpoints,
            collection,
            default_headers,
            timeout,
            unhealthy_cooldown_ms,
            max_bytes,
            max_rows,
            http_client,
            ring,
            auth_source,
            resolved_auth,
            env: profiles.env.clone(),
            secrets_to_register,
            profiles: Some(profiles),
        });
    }

    // Fallback path when no PoolManager is attached (direct unit calls).
    let endpoints = collect_endpoints(step, None, defaults, ctx)?;
    let collection = step_cfg
        .and_then(|c| c.collection.as_deref())
        .or_else(|| defaults.and_then(|d| d.collection.as_deref()))
        .map(|s| ctx.interpolate(s))
        .filter(|s| !s.trim().is_empty());
    if require_collection && collection.is_none() {
        return Err(ConnectorError::config(
            "solr operation requires 'collection' on the step or config.solr",
        ));
    }
    if let Some(hdrs) = step.headers.as_ref() {
        for (k, v) in hdrs {
            default_headers.insert(k.clone(), ctx.interpolate(v));
        }
    }
    let timeout = step_cfg
        .and_then(|c| c.timeout.as_deref())
        .or(step.timeout.as_deref())
        .or_else(|| defaults.and_then(|d| d.timeout.as_deref()))
        .and_then(parse_duration);
    let http_client = default_shared_http_client(HttpCookieMode::None)
        .map_err(|e| ConnectorError::config(format!("failed to acquire solr HTTP client: {e}")))?;
    let ring = Arc::new(SolrNodeRing::new(endpoints.len()));
    Ok(PreparedSolrClient {
        endpoints,
        collection,
        default_headers,
        timeout,
        unhealthy_cooldown_ms,
        max_bytes,
        max_rows,
        http_client,
        ring,
        auth_source: None,
        resolved_auth: None,
        env: ctx.env.clone(),
        secrets_to_register,
        profiles: None,
    })
}

fn classify_solr_reqwest_error(err: reqwest::Error) -> ConnectorError {
    let message = err.to_string();
    if err.is_timeout() {
        return ConnectorError::timeout(PROTOCOL_NAME, None, message);
    }
    if err.is_builder() {
        return ConnectorError::config(message);
    }
    let lower = format!("{err:#}").to_ascii_lowercase();
    if lower.contains("tls")
        || lower.contains("ssl")
        || lower.contains("certificate")
        || lower.contains("unknownissuer")
        || lower.contains("invalid peer")
    {
        return ConnectorError::tls(PROTOCOL_NAME, message);
    }
    ConnectorError::transport(PROTOCOL_NAME, message, Some(anyhow::Error::new(err)))
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> ConnectorResult<Vec<u8>> {
    if let Some(content_len) = response.content_length()
        && content_len > max_bytes as u64
    {
        return Err(ConnectorError::protocol(
            PROTOCOL_NAME,
            Some(response.status().as_u16()),
            format!(
                "solr response Content-Length {content_len} exceeds max_bytes limit ({max_bytes})"
            ),
        ));
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(classify_solr_reqwest_error)?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(ConnectorError::protocol(
                PROTOCOL_NAME,
                Some(response.status().as_u16()),
                format!("solr response exceeded max_bytes limit ({max_bytes})"),
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

#[allow(clippy::too_many_arguments)]
async fn execute_with_failover(
    client: &mut PreparedSolrClient,
    ctx: &VuContext,
    method: Method,
    handler: &str,
    query_params: &[(String, String)],
    body_bytes: Option<&[u8]>,
    content_type: Option<&str>,
    is_read: bool,
    collection_override: Option<&str>,
) -> ConnectorResult<RawSolrResponse> {
    let permit = if let Some(pm) = ctx.pool_manager.as_deref()
        && let Some(profiles) = &client.profiles
    {
        pm.acquire_http_permit(profiles.connection.as_ref())
            .await
            .map_err(|e| ConnectorError::transport(PROTOCOL_NAME, e.to_string(), Some(e)))?
    } else {
        None
    };
    let _permit = permit;

    let candidates = client.ring.pick_candidates(now_epoch_ms());
    let mut last_err: Option<ConnectorError> = None;
    let mut last_5xx: Option<RawSolrResponse> = None;
    let effective_collection = collection_override.or(client.collection.as_deref());

    for (attempt_idx, &node_idx) in candidates.iter().enumerate() {
        let base_ep = &client.endpoints[node_idx];
        let url = build_solr_url(base_ep, effective_collection, handler)?;
        let is_last = attempt_idx + 1 == candidates.len();
        let mut refreshed_auth = false;

        loop {
            let mut req = client.http_client.request(method.clone(), &url);
            if !query_params.is_empty() {
                req = req.query(query_params);
            }
            for (k, v) in &client.default_headers {
                req = req.header(k.as_str(), v.as_str());
            }
            if let Some(ct) = content_type {
                req = req.header(reqwest::header::CONTENT_TYPE, ct);
            }
            if let Some(t) = client.timeout {
                req = req.timeout(t);
            }
            req = apply_auth(req, client.resolved_auth.as_ref());
            if let Some(body) = body_bytes {
                req = req.body(body.to_vec());
            }

            let start = Instant::now();
            match req.send().await {
                Err(err) => {
                    let is_connect = err.is_connect();
                    let classified = classify_solr_reqwest_error(err);
                    client.ring.mark_unhealthy(
                        node_idx,
                        now_epoch_ms(),
                        client.unhealthy_cooldown_ms,
                    );
                    let can_failover = !is_last && (is_read || is_connect);
                    if can_failover {
                        last_err = Some(classified);
                        break;
                    }
                    return Err(classified);
                }
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let latency_ms = start.elapsed().as_millis() as u64;
                    let mut headers = HashMap::with_capacity(resp.headers().len());
                    for (k, v) in resp.headers() {
                        if let Ok(val_str) = v.to_str() {
                            headers.insert(k.as_str().to_ascii_lowercase(), val_str.to_string());
                        }
                    }

                    // Single-flight OAuth2 / token_endpoint 401 refresh on the same node.
                    if status == 401
                        && !refreshed_auth
                        && let Some(ResolvedHttpAuth::Header {
                            is_dynamic: true,
                            retry_on_401: true,
                            raw_token: Some(failed_token),
                            ..
                        }) = client.resolved_auth.clone()
                        && let Some(auth_src) = client.auth_source.clone()
                        && let Some(pm) = ctx.pool_manager.as_deref()
                    {
                        refreshed_auth = true;
                        let new_auth = pm
                            .refresh_http_auth(&auth_src, &failed_token, &client.env)
                            .await
                            .map_err(|e| {
                                ConnectorError::auth(
                                    PROTOCOL_NAME,
                                    false,
                                    format!("failed to refresh solr auth token after 401: {e}"),
                                )
                            })?;
                        push_auth_secrets(&new_auth, &mut client.secrets_to_register);
                        client.resolved_auth = Some(new_auth);
                        continue;
                    }

                    let bytes = read_bounded_body(resp, client.max_bytes).await?;
                    let raw = RawSolrResponse {
                        status_code: status,
                        latency_ms,
                        headers,
                        bytes,
                        endpoint: redact_text_secrets(base_ep, &client.secrets_to_register),
                        url: redact_text_secrets(&url, &client.secrets_to_register),
                    };

                    if status >= 500 {
                        client.ring.mark_unhealthy(
                            node_idx,
                            now_epoch_ms(),
                            client.unhealthy_cooldown_ms,
                        );
                        let can_failover = !is_last && (is_read || status == 503);
                        if can_failover {
                            last_5xx = Some(raw);
                            break;
                        }
                        return Ok(raw);
                    }

                    client.ring.mark_healthy(node_idx);
                    return Ok(raw);
                }
            }
        }
    }

    if let Some(raw) = last_5xx {
        return Ok(raw);
    }
    Err(last_err.unwrap_or_else(|| {
        ConnectorError::transport(PROTOCOL_NAME, "all solr endpoints failed", None)
    }))
}

fn normalize_facet_fields(raw: &Value) -> Value {
    let Some(obj) = raw.as_object() else {
        return raw.clone();
    };
    let mut normalized = Map::with_capacity(obj.len());
    for (field, vals) in obj {
        if let Some(arr) = vals.as_array() {
            let mut field_map = Map::with_capacity(arr.len() / 2);
            let mut iter = arr.iter();
            while let (Some(k), Some(v)) = (iter.next(), iter.next()) {
                if let Some(key_str) = k.as_str() {
                    field_map.insert(key_str.to_string(), v.clone());
                }
            }
            normalized.insert(field.clone(), Value::Object(field_map));
        } else {
            normalized.insert(field.clone(), vals.clone());
        }
    }
    Value::Object(normalized)
}

fn extract_error_body(bytes: &[u8], status_code: u16, endpoint: &str) -> (Value, String) {
    let text = String::from_utf8_lossy(bytes).into_owned();
    if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
        let mut obj = Map::new();
        let header = parsed.get("responseHeader");
        obj.insert(
            "status".to_string(),
            header
                .and_then(|h| h.get("status"))
                .cloned()
                .unwrap_or_else(|| json!(status_code)),
        );
        if let Some(qtime) = header.and_then(|h| h.get("QTime")) {
            obj.insert("qtime_ms".to_string(), qtime.clone());
        }
        if let Some(err) = parsed.get("error") {
            obj.insert("error".to_string(), err.clone());
        }
        obj.insert("row_count".to_string(), json!(0));
        obj.insert("rows".to_string(), json!([]));
        obj.insert("endpoint".to_string(), json!(endpoint));
        return (Value::Object(obj), text);
    }
    let body = json!({
        "status": status_code,
        "row_count": 0,
        "rows": [],
        "error": { "msg": text.chars().take(2048).collect::<String>() },
        "endpoint": endpoint,
    });
    (body, text)
}

fn build_select_params(
    cfg: Option<&SolrStepConfig>,
    step: &Step,
    ctx: &VuContext,
) -> ConnectorResult<Vec<(String, String)>> {
    let mut params = Vec::new();
    params.push(("wt".to_string(), "json".to_string()));
    let q = cfg
        .and_then(|c| c.q.as_deref())
        .or(step.query.as_deref())
        .map(|s| ctx.interpolate(s))
        .unwrap_or_else(|| "*:*".to_string());
    params.push(("q".to_string(), q));

    if let Some(cfg) = cfg {
        if let Some(fqs) = &cfg.fq {
            for fq in fqs {
                params.push(("fq".to_string(), ctx.interpolate(fq)));
            }
        }
        if let Some(fl) = &cfg.fl
            && !fl.is_empty()
        {
            let joined = fl
                .iter()
                .map(|f| ctx.interpolate(f))
                .collect::<Vec<_>>()
                .join(",");
            params.push(("fl".to_string(), joined));
        }
        if let Some(sort) = &cfg.sort {
            params.push(("sort".to_string(), ctx.interpolate(sort)));
        }
        if let Some(rows) = cfg.rows {
            params.push(("rows".to_string(), rows.to_string()));
        }
        if let Some(start) = cfg.start {
            params.push(("start".to_string(), start.to_string()));
        }
        if let Some(cm) = &cfg.cursor_mark {
            params.push(("cursorMark".to_string(), ctx.interpolate(cm)));
        }
        if let Some(dt) = &cfg.def_type {
            params.push(("defType".to_string(), ctx.interpolate(dt)));
        }
        if let Some(qf) = &cfg.qf {
            params.push(("qf".to_string(), ctx.interpolate(qf)));
        }
        let has_classic_facets = cfg.facet == Some(true)
            || cfg.facet_fields.as_ref().is_some_and(|v| !v.is_empty())
            || cfg.facet_queries.as_ref().is_some_and(|v| !v.is_empty());
        if has_classic_facets {
            params.push(("facet".to_string(), "true".to_string()));
            if let Some(fields) = &cfg.facet_fields {
                for f in fields {
                    params.push(("facet.field".to_string(), ctx.interpolate(f)));
                }
            }
            if let Some(queries) = &cfg.facet_queries {
                for fq in queries {
                    params.push(("facet.query".to_string(), ctx.interpolate(fq)));
                }
            }
            if let Some(limit) = cfg.facet_limit {
                params.push(("facet.limit".to_string(), limit.to_string()));
            }
            if let Some(mincount) = cfg.facet_mincount {
                params.push(("facet.mincount".to_string(), mincount.to_string()));
            }
        }
        if let Some(jf) = &cfg.json_facet {
            let empty = HashMap::new();
            let raw_json = serde_json::to_value(jf).map_err(|e| {
                ConnectorError::config(format!("invalid solr json_facet YAML: {e}"))
            })?;
            let interp = ctx.interpolate_json_value(&raw_json, &empty);
            let encoded = serde_json::to_string(&interp).map_err(|e| {
                ConnectorError::config(format!("failed to serialize solr json_facet: {e}"))
            })?;
            params.push(("json.facet".to_string(), encoded));
        }
        if let Some(extra) = &cfg.extra_params {
            for (k, v) in extra {
                params.push((k.clone(), ctx.interpolate(v)));
            }
        }
    }
    if let Some(step_params) = &step.params {
        for (k, v) in step_params {
            params.push((k.clone(), ctx.interpolate(v)));
        }
    }
    Ok(params)
}

fn build_update_payload(
    op: SolrOperation,
    cfg: Option<&SolrStepConfig>,
    step: &Step,
    ctx: &VuContext,
) -> ConnectorResult<(Vec<u8>, &'static str, Option<usize>)> {
    let empty = HashMap::new();
    match op {
        SolrOperation::Update => {
            if let Some(xml_raw) = cfg.and_then(|c| c.xml.as_deref()) {
                let interpolated = ctx.interpolate(xml_raw);
                return Ok((
                    interpolated.into_bytes(),
                    "application/xml; charset=utf-8",
                    None,
                ));
            }
            if cfg
                .and_then(|c| c.format.as_deref())
                .is_some_and(|f| f.eq_ignore_ascii_case("xml"))
            {
                let xml_val = step.body.as_ref().ok_or_else(|| {
                    ConnectorError::config("solr XML update requires 'solr.xml' or 'body'")
                })?;
                let xml_str = xml_val.as_str().ok_or_else(|| {
                    ConnectorError::config("solr XML update body must be a string")
                })?;
                return Ok((
                    ctx.interpolate(xml_str).into_bytes(),
                    "application/xml; charset=utf-8",
                    None,
                ));
            }

            let docs: Vec<Value> = if let Some(list) = cfg.and_then(|c| c.docs.as_ref()) {
                let mut out = Vec::with_capacity(list.len());
                for item in list {
                    let val = serde_json::to_value(item).map_err(|e| {
                        ConnectorError::config(format!("invalid solr docs entry: {e}"))
                    })?;
                    out.push(ctx.interpolate_json_value(&val, &empty));
                }
                out
            } else if let Some(doc) = cfg.and_then(|c| c.doc.as_ref()).or(step.body.as_ref()) {
                let val = serde_json::to_value(doc)
                    .map_err(|e| ConnectorError::config(format!("invalid solr doc: {e}")))?;
                let interp = ctx.interpolate_json_value(&val, &empty);
                match interp {
                    Value::Array(arr) => arr,
                    other => vec![other],
                }
            } else {
                return Err(ConnectorError::config(
                    "solr update requires 'solr.doc', 'solr.docs', 'solr.xml', or 'body'",
                ));
            };
            let affected = docs.len();
            let payload = serde_json::to_vec(&docs).map_err(|e| {
                ConnectorError::config(format!("failed to serialize solr docs JSON: {e}"))
            })?;
            Ok((payload, "application/json; charset=utf-8", Some(affected)))
        }
        SolrOperation::AtomicUpdate => {
            let cfg = cfg.ok_or_else(|| {
                ConnectorError::config("solr atomic_update requires a 'solr:' block")
            })?;
            let id = cfg
                .id
                .as_deref()
                .map(|s| ctx.interpolate(s))
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| ConnectorError::config("solr atomic_update requires 'solr.id'"))?;
            let id_field = cfg
                .id_field
                .as_deref()
                .map(|s| ctx.interpolate(s))
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "id".to_string());

            let mut doc = Map::new();
            doc.insert(id_field, Value::String(id));
            if let Some(ver) = cfg.version {
                doc.insert("_version_".to_string(), json!(ver));
            }
            let mut has_modifier = false;
            for (modifier, map_opt) in [
                ("set", cfg.set.as_ref()),
                ("add", cfg.add.as_ref()),
                ("add-distinct", cfg.add_distinct.as_ref()),
                ("inc", cfg.inc.as_ref()),
                ("remove", cfg.remove.as_ref()),
            ] {
                if let Some(map) = map_opt {
                    for (field, raw_val) in map {
                        has_modifier = true;
                        let val = serde_json::to_value(raw_val).map_err(|e| {
                            ConnectorError::config(format!(
                                "invalid solr atomic_update '{modifier}.{field}' value: {e}"
                            ))
                        })?;
                        let interp = ctx.interpolate_json_value(&val, &empty);
                        let mut mod_obj = match doc.remove(field) {
                            Some(Value::Object(existing)) => existing,
                            _ => Map::new(),
                        };
                        mod_obj.insert(modifier.to_string(), interp);
                        doc.insert(field.clone(), Value::Object(mod_obj));
                    }
                }
            }
            if !has_modifier {
                return Err(ConnectorError::config(
                    "solr atomic_update requires at least one of set, add, add_distinct, inc, or remove",
                ));
            }
            let payload = serde_json::to_vec(&vec![Value::Object(doc)]).map_err(|e| {
                ConnectorError::config(format!("failed to serialize solr atomic update: {e}"))
            })?;
            Ok((payload, "application/json; charset=utf-8", Some(1)))
        }
        SolrOperation::DeleteById => {
            let cfg = cfg.ok_or_else(|| {
                ConnectorError::config("solr delete_by_id requires a 'solr:' block")
            })?;
            let (payload, count) = if let Some(ids) = &cfg.ids
                && !ids.is_empty()
            {
                let resolved: Vec<String> = ids.iter().map(|s| ctx.interpolate(s)).collect();
                let count = resolved.len();
                (json!({ "delete": resolved }), count)
            } else if let Some(id) = cfg.id.as_deref().map(|s| ctx.interpolate(s)) {
                (json!({ "delete": { "id": id } }), 1)
            } else {
                return Err(ConnectorError::config(
                    "solr delete_by_id requires 'solr.id' or 'solr.ids'",
                ));
            };
            let bytes = serde_json::to_vec(&payload).map_err(|e| {
                ConnectorError::config(format!("failed to serialize solr delete payload: {e}"))
            })?;
            Ok((bytes, "application/json; charset=utf-8", Some(count)))
        }
        SolrOperation::DeleteByQuery => {
            let q = cfg
                .and_then(|c| c.delete_query.as_deref().or(c.q.as_deref()))
                .or(step.query.as_deref())
                .map(|s| ctx.interpolate(s))
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    ConnectorError::config(
                        "solr delete_by_query requires 'solr.delete_query' (or 'solr.q')",
                    )
                })?;
            let bytes = serde_json::to_vec(&json!({ "delete": { "query": q } })).map_err(|e| {
                ConnectorError::config(format!(
                    "failed to serialize solr delete_by_query payload: {e}"
                ))
            })?;
            Ok((bytes, "application/json; charset=utf-8", None))
        }
        SolrOperation::Commit => {
            let mut commit_obj = Map::new();
            if let Some(expunge) = cfg.and_then(|c| c.expunge_deletes) {
                commit_obj.insert("expungeDeletes".to_string(), json!(expunge));
            }
            if let Some(wait) = cfg.and_then(|c| c.wait_searcher) {
                commit_obj.insert("waitSearcher".to_string(), json!(wait));
            }
            let bytes = serde_json::to_vec(&json!({ "commit": commit_obj })).map_err(|e| {
                ConnectorError::config(format!("failed to serialize solr commit payload: {e}"))
            })?;
            Ok((bytes, "application/json; charset=utf-8", None))
        }
        _ => Err(ConnectorError::config("operation does not use update body")),
    }
}

fn parse_select_response(
    raw: &RawSolrResponse,
    collection: Option<&str>,
    max_rows: Option<usize>,
) -> ConnectorResult<(Value, String)> {
    if raw.status_code >= 400 {
        return Ok(extract_error_body(
            &raw.bytes,
            raw.status_code,
            &raw.endpoint,
        ));
    }
    let text = String::from_utf8_lossy(&raw.bytes).into_owned();
    let parsed: Value = serde_json::from_str(&text).map_err(|e| {
        ConnectorError::protocol(
            PROTOCOL_NAME,
            Some(raw.status_code),
            format!("invalid JSON from solr /select: {e}"),
        )
    })?;
    let header = parsed.get("responseHeader");
    let resp = parsed.get("response");
    let docs = resp
        .and_then(|r| r.get("docs"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(cap) = max_rows
        && docs.len() > cap
    {
        return Err(ConnectorError::protocol(
            PROTOCOL_NAME,
            Some(raw.status_code),
            format!(
                "solr /select returned {} rows, exceeding max_rows limit ({cap})",
                docs.len()
            ),
        ));
    }

    let mut obj = Map::new();
    obj.insert(
        "status".to_string(),
        header
            .and_then(|h| h.get("status"))
            .cloned()
            .unwrap_or_else(|| json!(0)),
    );
    if let Some(qtime) = header.and_then(|h| h.get("QTime")) {
        obj.insert("qtime_ms".to_string(), qtime.clone());
    }
    if let Some(num_found) = resp.and_then(|r| r.get("numFound")) {
        obj.insert("num_found".to_string(), num_found.clone());
    } else {
        obj.insert("num_found".to_string(), json!(docs.len()));
    }
    if let Some(start) = resp.and_then(|r| r.get("start")) {
        obj.insert("start".to_string(), start.clone());
    }
    if let Some(max_score) = resp.and_then(|r| r.get("maxScore")) {
        obj.insert("max_score".to_string(), max_score.clone());
    }
    obj.insert("row_count".to_string(), json!(docs.len()));
    obj.insert("rows".to_string(), Value::Array(docs));
    if let Some(next_cm) = parsed.get("nextCursorMark") {
        obj.insert("next_cursor_mark".to_string(), next_cm.clone());
    }
    if let Some(facet_counts) = parsed.get("facet_counts") {
        if let Some(ff) = facet_counts.get("facet_fields") {
            obj.insert("facet_fields".to_string(), normalize_facet_fields(ff));
        }
        obj.insert("facet_counts".to_string(), facet_counts.clone());
    }
    if let Some(facets) = parsed.get("facets") {
        obj.insert("facets".to_string(), facets.clone());
    }
    if let Some(coll) = collection {
        obj.insert("collection".to_string(), json!(coll));
    }
    obj.insert("endpoint".to_string(), json!(raw.endpoint));
    Ok((Value::Object(obj), text))
}

fn parse_write_response(
    raw: &RawSolrResponse,
    collection: Option<&str>,
    commit_mode: CommitMode,
    rows_affected: Option<usize>,
) -> (Value, String) {
    if raw.status_code >= 400 {
        return extract_error_body(&raw.bytes, raw.status_code, &raw.endpoint);
    }
    let text = String::from_utf8_lossy(&raw.bytes).into_owned();
    let parsed = serde_json::from_str::<Value>(&text).ok();
    let header = parsed.as_ref().and_then(|v| v.get("responseHeader"));
    let mut obj = Map::new();
    obj.insert(
        "status".to_string(),
        header
            .and_then(|h| h.get("status"))
            .cloned()
            .unwrap_or_else(|| json!(0)),
    );
    if let Some(qtime) = header.and_then(|h| h.get("QTime")) {
        obj.insert("qtime_ms".to_string(), qtime.clone());
    }
    obj.insert("row_count".to_string(), json!(0));
    if let Some(affected) = rows_affected {
        obj.insert("rows_affected".to_string(), json!(affected));
    }
    obj.insert("rows".to_string(), json!([]));
    obj.insert("commit_mode".to_string(), json!(commit_mode.label()));
    if let Some(coll) = collection {
        obj.insert("collection".to_string(), json!(coll));
    }
    obj.insert("endpoint".to_string(), json!(raw.endpoint));
    (Value::Object(obj), text)
}

/// Protocol executor for Apache Solr and SolrCloud over HTTP/HTTPS.
pub struct SolrExecutor;

#[async_trait]
impl ProtocolExecutor for SolrExecutor {
    async fn execute(&self, step: &Step, ctx: &mut VuContext) -> ConnectorResult<ProtocolResponse> {
        let cfg = step.solr.as_ref();
        let op = SolrOperation::parse(
            cfg.and_then(|c| c.operation.as_deref())
                .or(step.method.as_deref()),
            cfg,
        )?;
        let defaults = ctx.solr_defaults.clone();
        let endpoint_hint = step
            .endpoint
            .as_deref()
            .or_else(|| defaults.as_ref().and_then(|d| d.endpoint.as_deref()))
            .or_else(|| defaults.as_ref().and_then(|d| d.base_url.as_deref()));

        if op == SolrOperation::Noop || endpoint_hint.is_some_and(is_noop_endpoint) {
            let collection = cfg
                .and_then(|c| c.collection.as_deref())
                .or_else(|| defaults.as_ref().and_then(|d| d.collection.as_deref()))
                .map(|s| ctx.interpolate(s));
            let body = json!({
                "status": 0,
                "qtime_ms": 0,
                "num_found": 0,
                "row_count": 0,
                "rows": [],
                "noop": true,
                "operation": op.as_str(),
                "collection": collection,
            });
            return Ok(ProtocolResponse {
                status_code: 200,
                latency_ms: 0,
                headers: HashMap::new(),
                body_text: Some(body.to_string()),
                body_json: Some(body),
                meta: json!({ "protocol": PROTOCOL_NAME, "noop": true, "operation": op.as_str() }),
                body_bytes: None,
            });
        }

        let mut prepared =
            prepare_client(step, ctx, defaults.as_ref(), op != SolrOperation::Ping).await?;
        let new_secrets = std::mem::take(&mut prepared.secrets_to_register);
        ctx.secret_values.extend(new_secrets);

        let handler_override = cfg
            .and_then(|c| c.handler.as_deref())
            .map(|s| ctx.interpolate(s))
            .filter(|s| !s.trim().is_empty());

        let (raw, body_json, body_text, extra_meta) = match op {
            SolrOperation::Select => {
                let handler = handler_override.unwrap_or_else(|| "select".to_string());
                let params = build_select_params(cfg, step, ctx)?;
                let raw = execute_with_failover(
                    &mut prepared,
                    ctx,
                    Method::GET,
                    &handler,
                    &params,
                    None,
                    None,
                    true,
                    None,
                )
                .await?;
                let (json_body, text) =
                    parse_select_response(&raw, prepared.collection.as_deref(), prepared.max_rows)?;
                let meta = json!({
                    "protocol": PROTOCOL_NAME,
                    "operation": op.as_str(),
                    "endpoint": raw.endpoint,
                    "url": raw.url,
                    "collection": prepared.collection,
                    "qtime_ms": json_body.get("qtime_ms"),
                    "num_found": json_body.get("num_found"),
                });
                (raw, json_body, text, meta)
            }
            SolrOperation::Ping => {
                let handler = handler_override.unwrap_or_else(|| {
                    if prepared.collection.is_some() {
                        "admin/ping".to_string()
                    } else {
                        "admin/info/system".to_string()
                    }
                });
                let params = vec![("wt".to_string(), "json".to_string())];
                let raw = execute_with_failover(
                    &mut prepared,
                    ctx,
                    Method::GET,
                    &handler,
                    &params,
                    None,
                    None,
                    true,
                    None,
                )
                .await?;
                let text = String::from_utf8_lossy(&raw.bytes).into_owned();
                let body = if raw.status_code >= 400 {
                    extract_error_body(&raw.bytes, raw.status_code, &raw.endpoint).0
                } else {
                    let parsed = serde_json::from_str::<Value>(&text).unwrap_or(Value::Null);
                    json!({
                        "status": parsed.get("responseHeader").and_then(|h| h.get("status")).cloned().unwrap_or_else(|| json!(0)),
                        "qtime_ms": parsed.get("responseHeader").and_then(|h| h.get("QTime")).cloned(),
                        "ping_status": parsed.get("status").cloned(),
                        "row_count": 0,
                        "rows": [],
                        "collection": prepared.collection,
                        "endpoint": raw.endpoint,
                    })
                };
                let meta = json!({
                    "protocol": PROTOCOL_NAME,
                    "operation": op.as_str(),
                    "endpoint": raw.endpoint,
                    "url": raw.url,
                    "collection": prepared.collection,
                });
                (raw, body, text, meta)
            }
            SolrOperation::Update
            | SolrOperation::AtomicUpdate
            | SolrOperation::DeleteById
            | SolrOperation::DeleteByQuery
            | SolrOperation::Commit => {
                let handler = handler_override.unwrap_or_else(|| "update".to_string());
                let commit_mode = if op == SolrOperation::Commit {
                    CommitMode::Hard
                } else {
                    resolve_commit_mode(cfg, defaults.as_ref())?
                };
                let mut params = vec![("wt".to_string(), "json".to_string())];
                if op != SolrOperation::Commit {
                    commit_mode.push_query_params(&mut params);
                }
                if let Some(ow) = cfg.and_then(|c| c.overwrite) {
                    params.push(("overwrite".to_string(), ow.to_string()));
                }
                if let Some(extra) = cfg.and_then(|c| c.extra_params.as_ref()) {
                    for (k, v) in extra {
                        params.push((k.clone(), ctx.interpolate(v)));
                    }
                }
                let (payload, content_type, affected) = build_update_payload(op, cfg, step, ctx)?;
                let raw = execute_with_failover(
                    &mut prepared,
                    ctx,
                    Method::POST,
                    &handler,
                    &params,
                    Some(&payload),
                    Some(content_type),
                    false,
                    None,
                )
                .await?;
                let (body, text) = parse_write_response(
                    &raw,
                    prepared.collection.as_deref(),
                    commit_mode,
                    affected,
                );
                let meta = json!({
                    "protocol": PROTOCOL_NAME,
                    "operation": op.as_str(),
                    "endpoint": raw.endpoint,
                    "url": raw.url,
                    "collection": prepared.collection,
                    "commit_mode": commit_mode.label(),
                    "qtime_ms": body.get("qtime_ms"),
                });
                (raw, body, text, meta)
            }
            SolrOperation::Noop => unreachable!(),
        };

        let late_secrets = std::mem::take(&mut prepared.secrets_to_register);
        if !late_secrets.is_empty() {
            ctx.secret_values.extend(late_secrets);
        }

        let scrubbed_text = redact_text_secrets(&body_text, &ctx.secret_values);
        Ok(ProtocolResponse {
            status_code: raw.status_code,
            latency_ms: raw.latency_ms,
            headers: raw.headers,
            body_json: Some(body_json),
            body_text: Some(scrubbed_text),
            meta: extra_meta,
            body_bytes: Some(raw.bytes),
        })
    }
}

/// Live `--probe` check hitting `/{collection}/admin/ping` (or `/admin/info/system` if no collection).
pub async fn probe_solr_step(step: &Step, ctx: &VuContext) -> anyhow::Result<(bool, String)> {
    let defaults = ctx.solr_defaults.clone();
    let mut prepared = prepare_client(step, ctx, defaults.as_ref(), false)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let handler = if prepared.collection.is_some() {
        "admin/ping"
    } else {
        "admin/info/system"
    };
    let params = vec![("wt".to_string(), "json".to_string())];
    let raw = execute_with_failover(
        &mut prepared,
        ctx,
        Method::GET,
        handler,
        &params,
        None,
        None,
        true,
        None,
    )
    .await
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    if (200..300).contains(&raw.status_code) {
        let label = prepared
            .collection
            .as_deref()
            .map(|c| format!("Solr /{c}/admin/ping returned {}", raw.status_code))
            .unwrap_or_else(|| format!("Solr /admin/info/system returned {}", raw.status_code));
        Ok((true, label))
    } else {
        Ok((
            false,
            format!("Solr probe /{handler} returned HTTP {}", raw.status_code),
        ))
    }
}

/// Streams documents from Apache Solr using `cursorMark` deep paging into an NDJSON writer.
#[allow(clippy::too_many_arguments)]
pub async fn stream_solr_query_to_ndjson<W: Write>(
    pm: &PoolManager,
    env: &str,
    connection: &str,
    collection_override: Option<&str>,
    query: &str,
    fq: Option<&[String]>,
    fl: Option<&[String]>,
    sort: Option<&str>,
    page_size: Option<usize>,
    max_bytes: Option<u64>,
    max_rows: Option<usize>,
    auth_profile_override: Option<&str>,
    tls_profile_override: Option<&str>,
    defaults: Option<&SolrDefaults>,
    writer: &mut W,
) -> anyhow::Result<(u64, u64)> {
    let mut synthetic = Step {
        name: "data_source.solr".to_string(),
        connection: Some(connection.to_string()),
        auth_profile: auth_profile_override.map(str::to_string),
        tls_profile: tls_profile_override.map(str::to_string),
        solr: Some(SolrStepConfig {
            collection: collection_override.map(str::to_string),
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
    ctx.solr_defaults = defaults.cloned();
    // Share the caller PoolManager via a lightweight Arc clone? Wait: PoolManager is borrowed.
    // Resolve using the caller's PoolManager directly below.
    let profiles = pm
        .resolve_step_profiles(&synthetic, &ctx.profile_defaults)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let conn_spec = profiles.connection.as_ref().map(|c| &c.spec);
    if let Some(conn) = conn_spec
        && conn.protocol != ConnectionProtocol::Solr
    {
        anyhow::bail!(
            "data_source solr connection uses protocol '{}', expected 'solr'",
            conn.protocol.as_str()
        );
    }
    let endpoints = collect_endpoints(&synthetic, conn_spec, defaults, &ctx)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let collection = collection_override
        .or_else(|| conn_spec.and_then(|c| c.collection.as_deref()))
        .or_else(|| defaults.and_then(|d| d.collection.as_deref()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("source: solr requires 'collection'"))?;

    let effective_max_bytes = max_bytes
        .map(|b| usize::try_from(b).unwrap_or(MAX_ALLOWED_BYTES))
        .unwrap_or_else(|| {
            defaults
                .and_then(|d| d.max_bytes)
                .unwrap_or(DEFAULT_MAX_BYTES)
        });
    validate_max_bytes(Some(effective_max_bytes)).map_err(|e| anyhow::anyhow!("{e}"))?;
    let effective_max_rows =
        validate_max_rows(max_rows.or_else(|| defaults.and_then(|d| d.max_rows)))
            .map_err(|e| anyhow::anyhow!("{e}"))?;
    let rows_per_page = page_size
        .unwrap_or(DEFAULT_STREAM_PAGE_SIZE)
        .clamp(1, 10_000);
    let effective_sort = sort
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_STREAM_SORT);
    let timeout = conn_spec
        .and_then(|c| c.timeout.as_deref())
        .or_else(|| defaults.and_then(|d| d.timeout.as_deref()))
        .and_then(parse_duration);
    let http_client = pm
        .get_shared_http_client(
            profiles.tls.as_ref(),
            conn_spec.and_then(|c| c.pool.as_ref()),
            timeout,
            HttpCookieMode::None,
        )
        .await?;
    let ring = pm.get_solr_ring(&endpoints)?;
    let mut resolved_auth = if let Some(auth_src) = &profiles.auth {
        Some(pm.resolve_http_auth(auth_src, &profiles.env).await?)
    } else {
        None
    };
    let mut default_headers = HashMap::new();
    if let Some(hdrs) = conn_spec.and_then(|c| c.headers.as_ref()) {
        default_headers.extend(hdrs.clone());
    }
    let cooldown_ms = defaults
        .and_then(|d| d.unhealthy_cooldown_ms)
        .unwrap_or(DEFAULT_UNHEALTHY_COOLDOWN_MS);

    let mut cursor = "*".to_string();
    let mut total_rows: u64 = 0;
    let mut total_bytes: u64 = 0;
    let q_str = if query.trim().is_empty() {
        "*:*"
    } else {
        query
    };

    loop {
        let mut params = vec![
            ("wt".to_string(), "json".to_string()),
            ("q".to_string(), q_str.to_string()),
            ("sort".to_string(), effective_sort.to_string()),
            ("rows".to_string(), rows_per_page.to_string()),
            ("cursorMark".to_string(), cursor.clone()),
        ];
        if let Some(fqs) = fq {
            for item in fqs {
                params.push(("fq".to_string(), item.clone()));
            }
        }
        if let Some(fields) = fl
            && !fields.is_empty()
        {
            params.push(("fl".to_string(), fields.join(",")));
        }

        let candidates = ring.pick_candidates(now_epoch_ms());
        let mut page_resp: Option<Vec<u8>> = None;
        let mut last_err: Option<anyhow::Error> = None;

        for (attempt_idx, &node_idx) in candidates.iter().enumerate() {
            let is_last = attempt_idx + 1 == candidates.len();
            let url = build_solr_url(&endpoints[node_idx], Some(&collection), "select")
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let mut refreshed = false;
            loop {
                let mut req = http_client.get(&url).query(&params);
                for (k, v) in &default_headers {
                    req = req.header(k.as_str(), v.as_str());
                }
                if let Some(t) = timeout {
                    req = req.timeout(t);
                }
                req = apply_auth(req, resolved_auth.as_ref());
                match req.send().await {
                    Err(e) => {
                        ring.mark_unhealthy(node_idx, now_epoch_ms(), cooldown_ms);
                        let err = anyhow::anyhow!(classify_solr_reqwest_error(e));
                        if !is_last {
                            last_err = Some(err);
                            break;
                        }
                        return Err(err);
                    }
                    Ok(resp) => {
                        let status = resp.status().as_u16();
                        if status == 401
                            && !refreshed
                            && let Some(ResolvedHttpAuth::Header {
                                is_dynamic: true,
                                retry_on_401: true,
                                raw_token: Some(failed_tok),
                                ..
                            }) = resolved_auth.clone()
                            && let Some(auth_src) = profiles.auth.as_ref()
                        {
                            refreshed = true;
                            resolved_auth = Some(
                                pm.refresh_http_auth(auth_src, &failed_tok, &profiles.env)
                                    .await?,
                            );
                            continue;
                        }
                        if status >= 500 {
                            ring.mark_unhealthy(node_idx, now_epoch_ms(), cooldown_ms);
                            if !is_last {
                                last_err = Some(anyhow::anyhow!(
                                    "solr data_source returned HTTP {status}"
                                ));
                                break;
                            }
                            anyhow::bail!("solr data_source returned HTTP {status}");
                        }
                        let bytes = read_bounded_body(resp, effective_max_bytes)
                            .await
                            .map_err(|e| anyhow::anyhow!("{e}"))?;
                        if status >= 400 {
                            let body_text = String::from_utf8_lossy(&bytes);
                            anyhow::bail!(
                                "solr data_source /select returned HTTP {status}: {}",
                                body_text.chars().take(512).collect::<String>()
                            );
                        }
                        ring.mark_healthy(node_idx);
                        page_resp = Some(bytes);
                        break;
                    }
                }
            }
            if page_resp.is_some() {
                break;
            }
        }

        let bytes = page_resp
            .ok_or_else(|| last_err.unwrap_or_else(|| anyhow::anyhow!("all solr nodes failed")))?;
        let parsed: Value = serde_json::from_slice(&bytes)
            .map_err(|e| anyhow::anyhow!("invalid JSON from solr data_source: {e}"))?;
        let docs = parsed
            .get("response")
            .and_then(|r| r.get("docs"))
            .and_then(Value::as_array)
            .ok_or_else(|| {
                anyhow::anyhow!("solr data_source response missing 'response.docs' array")
            })?;

        for doc in docs {
            if let Some(cap) = effective_max_rows
                && total_rows as usize >= cap
            {
                anyhow::bail!("solr data_source exceeded max_rows limit ({cap})");
            }
            let line = serde_json::to_vec(doc)?;
            let new_total = total_bytes.saturating_add(line.len() as u64 + 1);
            if new_total > effective_max_bytes as u64 {
                anyhow::bail!("solr data_source exceeded max_bytes limit ({effective_max_bytes})");
            }
            writer.write_all(&line)?;
            writer.write_all(b"\n")?;
            total_bytes = new_total;
            total_rows += 1;
        }

        let next_cursor = parsed
            .get("nextCursorMark")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "solr data_source response missing 'nextCursorMark'; ensure 'sort' includes the uniqueKey field (e.g. 'id asc')"
                )
            })?;
        if docs.is_empty() || next_cursor == cursor {
            break;
        }
        cursor = next_cursor.to_string();
    }

    Ok((total_rows, total_bytes))
}
