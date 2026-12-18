use crate::engine::state::ContextChange;
use crate::engine::validate_expr::{ResolvedLhs, parse_validate_rule};
use crate::profiles::variables::standalone_mustache_var;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

/// Thread-safe, clearable HTTP cookie jar shared with a `reqwest::Client`.
///
/// The inner `std::sync::RwLock` is only locked synchronously inside trait methods
/// and `clear()`, never across `.await` boundaries.
#[derive(Default, Debug)]
pub struct ResettableCookieJar(RwLock<reqwest::cookie::Jar>);

impl ResettableCookieJar {
    /// Clears all stored HTTP cookies so a new VU iteration starts cleanly.
    pub fn clear(&self) {
        let mut guard = self.0.write().unwrap_or_else(|e| e.into_inner());
        *guard = reqwest::cookie::Jar::default();
    }
}

impl reqwest::cookie::CookieStore for ResettableCookieJar {
    fn set_cookies(
        &self,
        cookie_headers: &mut dyn Iterator<Item = &reqwest::header::HeaderValue>,
        url: &url::Url,
    ) {
        let guard = self.0.read().unwrap_or_else(|e| e.into_inner());
        guard.set_cookies(cookie_headers, url);
    }

    fn cookies(&self, url: &url::Url) -> Option<reqwest::header::HeaderValue> {
        let guard = self.0.read().unwrap_or_else(|e| e.into_inner());
        guard.cookies(url)
    }
}

tokio::task_local! {
    static CURRENT_VU_COOKIE_JAR: Arc<ResettableCookieJar>;
}

/// Cookie store delegating to the active VU's task-local [`ResettableCookieJar`].
///
/// Allows a worker-shared `reqwest::Client` (and its underlying hyper connection pool)
/// to isolate cookies per Virtual User across concurrent tasks and HTTP redirects.
#[derive(Debug, Default)]
pub struct TaskLocalCookieStore;

impl reqwest::cookie::CookieStore for TaskLocalCookieStore {
    fn set_cookies(
        &self,
        cookie_headers: &mut dyn Iterator<Item = &reqwest::header::HeaderValue>,
        url: &url::Url,
    ) {
        let _ = CURRENT_VU_COOKIE_JAR.try_with(|jar| {
            jar.set_cookies(cookie_headers, url);
        });
    }

    fn cookies(&self, url: &url::Url) -> Option<reqwest::header::HeaderValue> {
        CURRENT_VU_COOKIE_JAR
            .try_with(|jar| jar.cookies(url))
            .ok()
            .flatten()
    }
}

/// Executes `fut` with `jar` bound as the active VU's task-local cookie jar.
pub async fn with_vu_cookie_jar<F, T>(jar: Arc<ResettableCookieJar>, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    CURRENT_VU_COOKIE_JAR.scope(jar, fut).await
}

#[derive(Clone, Default, Debug)]
pub struct ProtocolClients {
    pub http: Option<reqwest::Client>,
    pub http_cookies: Option<Arc<ResettableCookieJar>>,
    pub http_by_profile: HashMap<String, (reqwest::Client, Arc<ResettableCookieJar>)>,
    // Postgres pool is Clone (internally Arc)
    pub postgres: Option<sqlx::PgPool>,
    // Cassandra session is Clone (internally Arc)
    pub cassandra: Option<Arc<scylla::Session>>,
    // gRPC channels cached per endpoint (tonic Channel is Clone & multiplexed over HTTP/2)
    pub grpc: HashMap<String, tonic::transport::Channel>,
}

/// Context holds the variables extracted and manipulated by a Virtual User (VU) during a test run.
#[derive(Serialize, Deserialize, Clone)]
pub struct VuContext {
    pub vu_id: u32,
    pub run_id: String,
    pub variables: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub typed_values: HashMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_defaults: Option<crate::dsl::dsl_parser::GrpcDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ldap_defaults: Option<crate::dsl::dsl_parser::LdapDefaults>,
    #[serde(skip)]
    pub profile_defaults: crate::engine::pool::PlanProfileDefaults,
    #[serde(skip)]
    pub pool_manager: Option<Arc<crate::engine::pool::PoolManager>>,
    #[serde(skip)]
    pub data_sources: Option<Arc<crate::engine::data_source::DataSourceRegistry>>,
    #[serde(skip)]
    pub secret_variable_names: HashSet<String>,
    #[serde(skip)]
    pub secret_values: Vec<String>,
    #[serde(skip)]
    pub clients: ProtocolClients,
    #[serde(skip)]
    pub observe_anchors: HashMap<String, super::kafka_observe::ObserveAnchor>,
}

impl std::fmt::Debug for VuContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VuContext")
            .field("vu_id", &self.vu_id)
            .field("run_id", &self.run_id)
            .field("variables", &self.redacted_variables())
            .field("secret_variable_names", &self.secret_variable_names)
            .field("secret_values_count", &self.secret_values.len())
            .finish_non_exhaustive()
    }
}

/// Replaces all non-empty secret substrings in `input` with `"[REDACTED]"`.
#[must_use]
pub fn scrub_secret_substrings(input: &str, secret_values: &[String]) -> String {
    let mut out = input.to_string();
    for secret in secret_values {
        if !secret.is_empty() && out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), "[REDACTED]");
        }
    }
    out
}

/// Recursively replaces any secret substrings inside string leaves of a JSON value with `"[REDACTED]"`.
pub fn scrub_secret_substrings_in_json(val: &mut serde_json::Value, secret_values: &[String]) {
    if secret_values.is_empty() {
        return;
    }
    match val {
        serde_json::Value::String(s) => {
            *s = scrub_secret_substrings(s, secret_values);
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                scrub_secret_substrings_in_json(item, secret_values);
            }
        }
        serde_json::Value::Object(map) => {
            for child in map.values_mut() {
                scrub_secret_substrings_in_json(child, secret_values);
            }
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

pub(crate) fn is_sensitive_key(key: &str) -> bool {
    crate::profiles::secret_value::is_sensitive_key_name(key)
}

/// Recursively masks sensitive JSON object fields and scrubs secret patterns inside string leaves.
pub fn redact_json_value_and_text(val: &mut serde_json::Value, secret_values: &[String]) {
    match val {
        serde_json::Value::Object(map) => {
            for (k, child) in map.iter_mut() {
                if is_sensitive_key(k) {
                    *child = serde_json::Value::String("[REDACTED]".to_string());
                } else {
                    redact_json_value_and_text(child, secret_values);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                redact_json_value_and_text(item, secret_values);
            }
        }
        serde_json::Value::String(s) => {
            *s = crate::profiles::secret_value::redact_text_secrets(s, secret_values);
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {}
    }
}

/// Recursively masks sensitive JSON object fields (passwords, tokens, secrets, auth headers, cookies)
/// and scrubs secret patterns in string leaves (URLs, Bearer/Basic, form bodies, XML, SQL).
pub fn redact_json_value(val: &mut serde_json::Value) {
    redact_json_value_and_text(val, &[]);
}

/// Masks sensitive keys (passwords, tokens, secrets, auth headers, cookies) as `"[REDACTED]"`,
/// including nested fields inside JSON-encoded context values.
#[must_use]
pub fn redact_map(map: &HashMap<String, String>) -> HashMap<String, String> {
    map.iter()
        .map(|(k, v)| {
            if is_sensitive_key(k) {
                (k.clone(), "[REDACTED]".to_string())
            } else {
                let trimmed = v.trim_start();
                if (trimmed.starts_with('{') || trimmed.starts_with('['))
                    && let Ok(mut parsed) = serde_json::from_str::<serde_json::Value>(v)
                {
                    redact_json_value(&mut parsed);
                    return (k.clone(), parsed.to_string());
                }
                (k.clone(), v.clone())
            }
        })
        .collect()
}

/// Computes only added, modified, and removed context keys between `before` and `after`.
#[must_use]
pub fn compute_context_diff(
    before: &HashMap<String, String>,
    after: &HashMap<String, String>,
) -> HashMap<String, ContextChange> {
    let mut diff = HashMap::new();
    for (k, after_val) in after {
        match before.get(k) {
            None => {
                diff.insert(
                    k.clone(),
                    ContextChange::Added {
                        value: after_val.clone(),
                    },
                );
            }
            Some(before_val) if before_val != after_val => {
                diff.insert(
                    k.clone(),
                    ContextChange::Modified {
                        before: before_val.clone(),
                        after: after_val.clone(),
                    },
                );
            }
            _ => {}
        }
    }
    for (k, before_val) in before {
        if !after.contains_key(k) {
            diff.insert(
                k.clone(),
                ContextChange::Removed {
                    before: before_val.clone(),
                },
            );
        }
    }
    diff
}

fn read_non_empty_env(upper: &str, lower: &str) -> Option<String> {
    std::env::var(upper)
        .ok()
        .or_else(|| std::env::var(lower).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Returns a deterministic fingerprint of active HTTP/HTTPS/ALL/NO proxy environment variables.
#[must_use]
pub(crate) fn proxy_env_fingerprint() -> String {
    format!(
        "http={}|https={}|all={}|no={}",
        read_non_empty_env("HTTP_PROXY", "http_proxy").unwrap_or_default(),
        read_non_empty_env("HTTPS_PROXY", "https_proxy").unwrap_or_default(),
        read_non_empty_env("ALL_PROXY", "all_proxy").unwrap_or_default(),
        read_non_empty_env("NO_PROXY", "no_proxy").unwrap_or_default(),
    )
}

/// Builds a `reqwest::Client` that honors env proxies without querying OS dynamic proxy stores.
/// Disabling OS auto-proxy prevents `system-configuration` NULL panics in sandboxed macOS processes.
#[must_use]
pub fn build_http_client(cookie_store: bool) -> reqwest::Client {
    let jar = cookie_store.then(|| Arc::new(ResettableCookieJar::default()));
    build_http_client_with_cookie_provider(jar)
}

/// Builds a `reqwest::Client` backed by an optional clearable `ResettableCookieJar`.
#[must_use]
pub fn build_http_client_with_cookie_provider(
    cookie_jar: Option<Arc<ResettableCookieJar>>,
) -> reqwest::Client {
    crate::telemetry::ensure_rustls_crypto_provider();
    let mut builder = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .no_proxy();
    if let Some(jar) = cookie_jar {
        builder = builder.cookie_provider(jar);
    }

    type ProxyBuilderFn = fn(&str) -> reqwest::Result<reqwest::Proxy>;
    let no_proxy = reqwest::NoProxy::from_env();
    let proxy_specs: [(&str, &str, ProxyBuilderFn); 3] = [
        ("HTTP_PROXY", "http_proxy", |u| reqwest::Proxy::http(u)),
        ("HTTPS_PROXY", "https_proxy", |u| reqwest::Proxy::https(u)),
        ("ALL_PROXY", "all_proxy", |u| reqwest::Proxy::all(u)),
    ];

    for (upper, lower, make_proxy) in proxy_specs {
        if let Some(url) = read_non_empty_env(upper, lower) {
            match make_proxy(&url) {
                Ok(proxy) => builder = builder.proxy(proxy.no_proxy(no_proxy.clone())),
                Err(e) => tracing::warn!("Ignoring invalid proxy in {} ({}): {}", upper, url, e),
            }
        }
    }

    builder.build().unwrap_or_else(|e| {
        tracing::warn!(
            "Failed to build configured HTTP client ({}), falling back to direct client",
            e
        );
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("Failed to build fallback HTTP client")
    })
}

impl VuContext {
    pub fn new(run_id: String, vu_id: u32) -> Self {
        Self {
            vu_id,
            run_id,
            variables: HashMap::new(),
            typed_values: HashMap::new(),
            grpc_defaults: None,
            ldap_defaults: None,
            profile_defaults: crate::engine::pool::PlanProfileDefaults::default(),
            pool_manager: None,
            data_sources: None,
            secret_variable_names: HashSet::new(),
            secret_values: Vec::new(),
            clients: ProtocolClients::default(),
            observe_anchors: HashMap::new(),
        }
    }

    /// Clears per-iteration variables and HTTP cookies while keeping protocol connection pools warm.
    pub fn reset_for_next_iteration(&mut self) {
        self.observe_anchors.clear();
        self.variables.clear();
        self.typed_values.clear();
        if let Some(jar) = &self.clients.http_cookies {
            jar.clear();
        }
        for (_, jar) in self.clients.http_by_profile.values() {
            jar.clear();
        }
    }

    /// Returns this VU's clearable cookie jar, initializing it on first use.
    pub fn get_or_init_cookie_jar(&mut self) -> Arc<ResettableCookieJar> {
        self.clients
            .http_cookies
            .get_or_insert_with(|| Arc::new(ResettableCookieJar::default()))
            .clone()
    }

    /// Lazily initialize and get the HTTP client
    pub fn get_http_client(&mut self) -> &reqwest::Client {
        if self.clients.http.is_none() {
            let jar = self.get_or_init_cookie_jar();
            self.clients.http = Some(build_http_client_with_cookie_provider(Some(jar)));
        }
        self.clients.http.as_ref().unwrap()
    }

    pub async fn get_postgres_client(
        &mut self,
        endpoint: &str,
    ) -> Result<&sqlx::PgPool, anyhow::Error> {
        if self.clients.postgres.is_none() {
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(5)
                .acquire_timeout(std::time::Duration::from_secs(5))
                .connect(endpoint)
                .await?;
            self.clients.postgres = Some(pool);
        }
        Ok(self.clients.postgres.as_ref().unwrap())
    }

    pub async fn get_cassandra_client(
        &mut self,
        endpoint: &str,
    ) -> Result<std::sync::Arc<scylla::Session>, anyhow::Error> {
        if self.clients.cassandra.is_none() {
            let session = scylla::SessionBuilder::new()
                .known_node(endpoint)
                .build()
                .await?;
            self.clients.cassandra = Some(std::sync::Arc::new(session));
        }
        Ok(self.clients.cassandra.as_ref().unwrap().clone())
    }

    /// Lazily connect and reuse a multiplexed HTTP/2 gRPC channel per endpoint and TLS config.
    pub async fn get_grpc_channel(
        &mut self,
        endpoint: &str,
        tls: Option<&crate::dsl::dsl_parser::GrpcTlsConfig>,
    ) -> Result<tonic::transport::Channel, anyhow::Error> {
        crate::telemetry::ensure_rustls_crypto_provider();
        let normalized = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
            endpoint.to_string()
        } else if tls.is_some() {
            format!("https://{}", endpoint)
        } else {
            format!("http://{}", endpoint)
        };

        let interpolated_tls = tls.map(|cfg| {
            (
                cfg.ca_cert
                    .as_deref()
                    .map(|p| self.interpolate(p))
                    .filter(|s| !s.trim().is_empty()),
                cfg.client_cert
                    .as_deref()
                    .map(|p| self.interpolate(p))
                    .filter(|s| !s.trim().is_empty()),
                cfg.client_key
                    .as_deref()
                    .map(|p| self.interpolate(p))
                    .filter(|s| !s.trim().is_empty()),
                cfg.domain_name
                    .as_deref()
                    .map(|d| self.interpolate(d))
                    .filter(|s| !s.trim().is_empty()),
            )
        });

        let cache_key = match &interpolated_tls {
            Some((ca, cert, key, domain)) => format!(
                "{}|ca={}|cert={}|key={}|domain={}",
                normalized,
                ca.as_deref().unwrap_or(""),
                cert.as_deref().unwrap_or(""),
                key.as_deref().unwrap_or(""),
                domain.as_deref().unwrap_or(""),
            ),
            None => normalized.clone(),
        };

        if let Some((_ca, cert, key, _domain)) = &interpolated_tls
            && (cert.is_some() ^ key.is_some())
        {
            anyhow::bail!("gRPC mTLS requires both tls.client_cert and tls.client_key");
        }

        if let Some(ch) = self.clients.grpc.get(&cache_key) {
            return Ok(ch.clone());
        }

        let mut ep = tonic::transport::Endpoint::from_shared(normalized.clone())?
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(30));

        if let Some((ca, cert, key, domain)) = interpolated_tls {
            let mut tls_cfg = tonic::transport::ClientTlsConfig::new();
            if let Some(ca_path) = ca {
                let ca_pem = std::fs::read(&ca_path).map_err(|e| {
                    anyhow::anyhow!("Failed to read gRPC tls.ca_cert '{}': {}", ca_path, e)
                })?;
                tls_cfg = tls_cfg.ca_certificate(tonic::transport::Certificate::from_pem(ca_pem));
            } else {
                tls_cfg = tls_cfg.with_enabled_roots();
            }
            if let (Some(cert_path), Some(key_path)) = (cert, key) {
                let cert_pem = std::fs::read(&cert_path).map_err(|e| {
                    anyhow::anyhow!("Failed to read gRPC tls.client_cert '{}': {}", cert_path, e)
                })?;
                let key_pem = std::fs::read(&key_path).map_err(|e| {
                    anyhow::anyhow!("Failed to read gRPC tls.client_key '{}': {}", key_path, e)
                })?;
                tls_cfg = tls_cfg.identity(tonic::transport::Identity::from_pem(cert_pem, key_pem));
            }
            if let Some(dom) = domain {
                tls_cfg = tls_cfg.domain_name(dom);
            }
            ep = ep.tls_config(tls_cfg)?;
        } else if normalized.starts_with("https://") {
            let tls_cfg = tonic::transport::ClientTlsConfig::new().with_enabled_roots();
            ep = ep.tls_config(tls_cfg)?;
        }

        let channel = ep.connect().await?;
        self.clients.grpc.insert(cache_key, channel.clone());
        Ok(channel)
    }

    /// Returns a copy of `variables` with sensitive values and registered secret globals masked for safe persistence.
    #[must_use]
    pub fn redacted_variables(&self) -> HashMap<String, String> {
        let mut redacted = redact_map(&self.variables);
        if !self.secret_variable_names.is_empty() || !self.secret_values.is_empty() {
            for (k, v) in redacted.iter_mut() {
                let bare = k.strip_prefix("global.").unwrap_or(k.as_str());
                if self.secret_variable_names.contains(k)
                    || self.secret_variable_names.contains(bare)
                {
                    *v = "[REDACTED]".to_string();
                } else if !self.secret_values.is_empty() {
                    *v = scrub_secret_substrings(v, &self.secret_values);
                }
            }
        }
        redacted
    }

    /// Scrubs registered secret values from arbitrary log/trace/error strings.
    #[must_use]
    pub fn scrub_secrets_in_str(&self, input: &str) -> String {
        scrub_secret_substrings(input, &self.secret_values)
    }

    /// Scrubs registered secret values from JSON trace bodies.
    pub fn scrub_secrets_in_json(&self, val: &mut serde_json::Value) {
        scrub_secret_substrings_in_json(val, &self.secret_values);
    }

    /// Evaluates a compound boolean `validate` rule, returning a parse/regex error loudly on invalid input.
    ///
    /// # Errors
    /// Returns a descriptive error string if the interpolated expression has invalid syntax
    /// or fails to compile a dynamic regex pattern.
    pub fn try_evaluate_boolean_rule(
        &self,
        rule: &str,
        response: &crate::engine::protocol::ProtocolResponse,
    ) -> Result<bool, String> {
        self.try_evaluate_boolean_rule_with_detail(rule, response)
            .map(|outcome| outcome.passed)
    }

    pub fn try_evaluate_boolean_rule_with_detail(
        &self,
        rule: &str,
        response: &crate::engine::protocol::ProtocolResponse,
    ) -> Result<crate::engine::validate_expr::RuleEvalOutcome, String> {
        let interpolated = self.interpolate(rule);
        let ast = parse_validate_rule(&interpolated, true)?;
        crate::engine::validate_expr::evaluate_expr_with_detail(&ast, &|lhs| {
            self.resolve_rule_lhs_typed(lhs, response)
        })
    }

    pub fn evaluate_boolean_rule(
        &self,
        rule: &str,
        response: &crate::engine::protocol::ProtocolResponse,
    ) -> bool {
        self.try_evaluate_boolean_rule(rule, response)
            .unwrap_or(false)
    }

    pub(crate) fn resolve_rule_lhs_typed(
        &self,
        left_path: &str,
        response: &crate::engine::protocol::ProtocolResponse,
    ) -> ResolvedLhs {
        if left_path == "response.status_code" || left_path == "response.status" {
            return ResolvedLhs::Value(response.status_code.to_string());
        }
        if left_path == "response.time" || left_path == "response.latency_ms" {
            return ResolvedLhs::Value(response.latency_ms.to_string());
        }
        if left_path.starts_with("header.") || left_path.starts_with("header[") {
            return match response.extract(left_path) {
                Some(v) => ResolvedLhs::Value(v),
                None => ResolvedLhs::Missing,
            };
        }
        if matches!(left_path, "message" | "json")
            || left_path.starts_with("kafka.")
            || left_path == "response.body"
            || left_path.starts_with("response.body.")
            || left_path.starts_with("json.")
            || left_path.starts_with("result.")
            || left_path.starts_with("message.")
        {
            return match response.extract_value(left_path) {
                Some(serde_json::Value::Null) => ResolvedLhs::Null,
                Some(serde_json::Value::String(s)) => ResolvedLhs::Value(s),
                Some(other) => ResolvedLhs::Value(other.to_string()),
                None => ResolvedLhs::Missing,
            };
        }

        let key = left_path
            .strip_prefix("$context.")
            .or_else(|| left_path.strip_prefix("context."))
            .unwrap_or(left_path);

        if let Some(val) = self.typed_values.get(key) {
            return match val {
                serde_json::Value::Null => ResolvedLhs::Null,
                serde_json::Value::String(s) => ResolvedLhs::Value(s.clone()),
                other => ResolvedLhs::Value(other.to_string()),
            };
        }

        if let Some((root_key, sub_path)) = key.split_once('.') {
            if let Some(root_val) = self.typed_values.get(root_key)
                && let Some(extracted) = traverse_json_value(root_val, sub_path)
            {
                return match extracted {
                    serde_json::Value::Null => ResolvedLhs::Null,
                    serde_json::Value::String(s) => ResolvedLhs::Value(s.clone()),
                    other => ResolvedLhs::Value(other.to_string()),
                };
            }
            if let Some(raw_json) = self.variables.get(root_key)
                && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw_json)
                && let Some(extracted) = traverse_json_value(&parsed, sub_path)
            {
                return match extracted {
                    serde_json::Value::Null => ResolvedLhs::Null,
                    serde_json::Value::String(s) => ResolvedLhs::Value(s.clone()),
                    other => ResolvedLhs::Value(other.to_string()),
                };
            }
        }

        match self.variables.get(key) {
            Some(v) => ResolvedLhs::Value(v.clone()),
            None => ResolvedLhs::Missing,
        }
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.variables.get(key)
    }

    pub fn set(&mut self, key: String, value: String) {
        self.typed_values
            .insert(key.clone(), serde_json::Value::String(value.clone()));
        self.variables.insert(key, value);
    }

    /// Stores a lossless JSON value in `typed_values` and its string representation in `variables`.
    pub fn set_typed(&mut self, key: String, value: serde_json::Value) {
        let str_repr = json_value_to_string(&value);
        self.variables.insert(key.clone(), str_repr);
        self.typed_values.insert(key, value);
    }

    /// Returns the stored typed JSON value for `key`, if present.
    #[must_use]
    pub fn get_typed(&self, key: &str) -> Option<&serde_json::Value> {
        self.typed_values.get(key)
    }

    /// Interpolates `${...}` placeholders inside a JSON tree, preserving native JSON types
    /// when a string value is a single standalone `${...}` placeholder.
    #[must_use]
    pub fn interpolate_json_value(
        &self,
        val: &serde_json::Value,
        extras: &HashMap<String, String>,
    ) -> serde_json::Value {
        match val {
            serde_json::Value::String(s) => {
                if let Some(inner) = standalone_placeholder_expr(s)
                    && !inner.is_empty()
                    && let Some(resolved) = self.resolve_typed_expression(inner, extras)
                {
                    return resolved;
                }
                serde_json::Value::String(self.interpolate_with_extras(s, extras))
            }
            serde_json::Value::Array(arr) => serde_json::Value::Array(
                arr.iter()
                    .map(|v| self.interpolate_json_value(v, extras))
                    .collect(),
            ),
            serde_json::Value::Object(map) => {
                let mut out = serde_json::Map::new();
                for (k, v) in map {
                    out.insert(k.clone(), self.interpolate_json_value(v, extras));
                }
                serde_json::Value::Object(out)
            }
            other => other.clone(),
        }
    }

    /// Recursively collects field paths and unresolved `${...}` tokens inside a JSON tree.
    #[must_use]
    pub fn find_unresolved_in_json(
        &self,
        val: &serde_json::Value,
        prefix: &str,
        extras: &HashMap<String, String>,
    ) -> Vec<(String, Vec<String>)> {
        let mut out = Vec::new();
        self.collect_unresolved_json(val, prefix, extras, &mut out);
        out
    }

    fn collect_unresolved_json(
        &self,
        val: &serde_json::Value,
        prefix: &str,
        extras: &HashMap<String, String>,
        out: &mut Vec<(String, Vec<String>)>,
    ) {
        match val {
            serde_json::Value::String(s) => {
                if let Some(inner) = standalone_placeholder_expr(s) {
                    if inner.is_empty() || self.resolve_typed_expression(inner, extras).is_none() {
                        out.push((prefix.to_string(), vec![s.clone()]));
                    }
                } else {
                    let missing = self.find_unresolved_in_str(s, extras);
                    if !missing.is_empty() {
                        out.push((prefix.to_string(), missing));
                    }
                }
            }
            serde_json::Value::Array(arr) => {
                for (idx, item) in arr.iter().enumerate() {
                    let child_prefix = format!("{prefix}[{idx}]");
                    self.collect_unresolved_json(item, &child_prefix, extras, out);
                }
            }
            serde_json::Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for k in keys {
                    if let Some(v) = map.get(k) {
                        let child_prefix = if prefix.is_empty() {
                            k.clone()
                        } else {
                            format!("{prefix}.{k}")
                        };
                        self.collect_unresolved_json(v, &child_prefix, extras, out);
                    }
                }
            }
            serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            }
        }
    }

    /// Resolves a `${...}` expression into its lossless typed JSON value when available.
    #[must_use]
    pub fn resolve_typed_expression(
        &self,
        expr: &str,
        extras: &HashMap<String, String>,
    ) -> Option<serde_json::Value> {
        if expr.is_empty() {
            return None;
        }
        if (expr.starts_with("$faker.") || expr.starts_with("$random."))
            && let Some(generated) = eval_generator(expr)
        {
            return Some(serde_json::Value::String(generated));
        }

        if let Some(val) = extras.get(expr) {
            return Some(serde_json::Value::String(val.clone()));
        }
        if let Some(stripped) = expr.strip_prefix('$')
            && let Some(val) = extras.get(stripped)
        {
            return Some(serde_json::Value::String(val.clone()));
        }

        if let Some(source_name) = expr
            .strip_prefix("$data_sources.")
            .or_else(|| expr.strip_prefix("data_sources."))
            && !source_name.is_empty()
            && let Some(ds) = &self.data_sources
            && let Ok(rows) = ds.all_rows(source_name)
        {
            return Some(serde_json::Value::Array(
                rows.into_iter().map(serde_json::Value::Object).collect(),
            ));
        }

        let normalized = expr
            .strip_prefix("$context.")
            .or_else(|| expr.strip_prefix("context."))
            .or_else(|| expr.strip_prefix('$'))
            .unwrap_or(expr);

        if let Some(val) = self.typed_values.get(normalized) {
            return Some(val.clone());
        }

        if let Some((root_key, sub_path)) = normalized.split_once('.') {
            if let Some(root_val) = self.typed_values.get(root_key)
                && let Some(extracted) = traverse_json_value(root_val, sub_path)
            {
                return Some(extracted.clone());
            }
            if let Some(raw_json) = self.variables.get(root_key)
                && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw_json)
                && let Some(extracted) = traverse_json_value(&parsed, sub_path)
            {
                return Some(extracted.clone());
            }
        }

        if let Some(val) = self.variables.get(normalized) {
            return Some(serde_json::Value::String(val.clone()));
        }

        if let Ok(env_val) = std::env::var(normalized).or_else(|_| std::env::var(expr)) {
            return Some(serde_json::Value::String(env_val));
        }

        None
    }

    /// Replaces `${...}` expressions using context variables, `$context.*`, `$faker.*`, `$random.*`, and env vars.
    pub fn interpolate(&self, input: &str) -> String {
        let empty = HashMap::new();
        self.interpolate_with_extras(input, &empty)
    }

    /// Replaces `${...}` expressions using `extras` (e.g. `$request.*`, `$mock.call_count`), context, generators, and env vars.
    pub fn interpolate_with_extras(&self, input: &str, extras: &HashMap<String, String>) -> String {
        self.interpolate_checked(input, extras).0
    }

    /// Replaces `${...}` and `{{...}}` expressions (supporting `$${...}` escape -> `${...}`) and returns `(rendered, unresolved_tokens)`.
    #[must_use]
    pub fn interpolate_checked(
        &self,
        input: &str,
        extras: &HashMap<String, String>,
    ) -> (String, Vec<String>) {
        let mut out = String::with_capacity(input.len());
        let mut unresolved = Vec::new();
        let mut rest = input;

        while !rest.is_empty() {
            let next_dollar = rest.find('$');
            let next_mustache = rest.find("{{");

            let (pos, is_dollar) = match (next_dollar, next_mustache) {
                (Some(d), Some(m)) => {
                    if d <= m {
                        (d, true)
                    } else {
                        (m, false)
                    }
                }
                (Some(d), None) => (d, true),
                (None, Some(m)) => (m, false),
                (None, None) => {
                    out.push_str(rest);
                    break;
                }
            };

            out.push_str(&rest[..pos]);
            rest = &rest[pos..];

            if is_dollar {
                if let Some(after_escape) = rest.strip_prefix("$${") {
                    out.push_str("${");
                    rest = after_escape;
                } else if let Some(after_start) = rest.strip_prefix("${") {
                    if let Some(end_idx) = after_start.find('}') {
                        let raw_expr = &after_start[..end_idx];
                        let expr = raw_expr.trim();
                        if !expr.is_empty()
                            && let Some(val) = self.resolve_expression(expr, extras)
                        {
                            out.push_str(&val);
                        } else {
                            out.push_str("${");
                            out.push_str(raw_expr);
                            out.push('}');
                            unresolved.push(format!("${{{raw_expr}}}"));
                        }
                        rest = &after_start[end_idx + 1..];
                    } else {
                        out.push_str("${");
                        rest = after_start;
                    }
                } else {
                    out.push('$');
                    rest = &rest[1..];
                }
            } else {
                let after = &rest[2..];
                if let Some(end_idx) = after.find("}}") {
                    let raw_expr = &after[..end_idx];
                    let expr = raw_expr.trim();
                    if expr.is_empty() {
                        out.push_str(&rest[..end_idx + 4]);
                        unresolved.push("{{}}".to_string());
                        rest = &after[end_idx + 2..];
                    } else if is_mustache_ident(expr) {
                        if let Some(val) = self.resolve_expression(expr, extras) {
                            out.push_str(&val);
                        } else {
                            out.push_str("{{");
                            out.push_str(raw_expr);
                            out.push_str("}}");
                            unresolved.push(format!("{{{{{expr}}}}}"));
                        }
                        rest = &after[end_idx + 2..];
                    } else {
                        out.push_str("{{");
                        rest = after;
                    }
                } else {
                    out.push_str("{{");
                    rest = after;
                }
            }
        }
        (out, unresolved)
    }

    /// Returns any unresolved `${...}` placeholders remaining in `input`.
    #[must_use]
    pub fn find_unresolved_in_str(
        &self,
        input: &str,
        extras: &HashMap<String, String>,
    ) -> Vec<String> {
        self.interpolate_checked(input, extras).1
    }

    /// Interpolates `input` and returns an error listing all unresolved `${...}` tokens.
    ///
    /// # Errors
    /// Returns an error if any `${...}` expression in `input` cannot be resolved.
    pub fn try_interpolate(&self, input: &str) -> anyhow::Result<String> {
        let empty = HashMap::new();
        self.try_interpolate_with_extras(input, &empty)
    }

    /// Interpolates `input` with `extras` and returns an error listing all unresolved `${...}` tokens.
    ///
    /// # Errors
    /// Returns an error if any `${...}` expression in `input` cannot be resolved.
    pub fn try_interpolate_with_extras(
        &self,
        input: &str,
        extras: &HashMap<String, String>,
    ) -> anyhow::Result<String> {
        let (rendered, unresolved) = self.interpolate_checked(input, extras);
        if unresolved.is_empty() {
            Ok(rendered)
        } else {
            anyhow::bail!("Unresolved variable(s): {}", unresolved.join(", "));
        }
    }

    fn resolve_expression(&self, expr: &str, extras: &HashMap<String, String>) -> Option<String> {
        if expr.is_empty() {
            return None;
        }
        if (expr.starts_with("$faker.") || expr.starts_with("$random."))
            && let Some(generated) = eval_generator(expr)
        {
            return Some(generated);
        }

        if let Some(val) = extras.get(expr) {
            return Some(val.clone());
        }
        if let Some(stripped) = expr.strip_prefix('$')
            && let Some(val) = extras.get(stripped)
        {
            return Some(val.clone());
        }

        if let Some(source_name) = expr
            .strip_prefix("$data_sources.")
            .or_else(|| expr.strip_prefix("data_sources."))
            && !source_name.is_empty()
            && let Some(ds) = &self.data_sources
            && let Ok(rows) = ds.all_rows(source_name)
        {
            return Some(
                serde_json::Value::Array(rows.into_iter().map(serde_json::Value::Object).collect())
                    .to_string(),
            );
        }

        let normalized = expr
            .strip_prefix("$context.")
            .or_else(|| expr.strip_prefix("context."))
            .or_else(|| expr.strip_prefix('$'))
            .unwrap_or(expr);

        if let Some(val) = self.variables.get(normalized) {
            return Some(val.clone());
        }

        if let Some((root_key, sub_path)) = normalized.split_once('.') {
            if let Some(root_val) = self.typed_values.get(root_key)
                && let Some(extracted) = traverse_json_value(root_val, sub_path)
            {
                return Some(json_value_to_string(extracted));
            }
            if let Some(raw_json) = self.variables.get(root_key)
                && let Ok(json_val) = serde_json::from_str::<serde_json::Value>(raw_json)
                && let Some(extracted) = traverse_json_value(&json_val, sub_path)
            {
                return Some(json_value_to_string(extracted));
            }
        }

        if let Ok(env_val) = std::env::var(normalized).or_else(|_| std::env::var(expr)) {
            return Some(env_val);
        }

        None
    }
}

/// Converts a JSON value to its interpolation string representation while preserving string values verbatim.
#[must_use]
pub fn json_value_to_string(val: &serde_json::Value) -> String {
    match val {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn is_mustache_ident(expr: &str) -> bool {
    !expr.is_empty()
        && expr
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn standalone_placeholder_expr(s: &str) -> Option<&str> {
    if let Some(rest) = s.strip_prefix("${") {
        let end_idx = rest.find('}')?;
        return (end_idx + 1 == rest.len()).then(|| rest[..end_idx].trim());
    }
    if standalone_mustache_var(s).is_some()
        && let Some(inner) = s.strip_prefix("{{").and_then(|r| r.strip_suffix("}}"))
    {
        return Some(inner.trim());
    }
    if let Some(inner) = s.strip_prefix("{{").and_then(|r| r.strip_suffix("}}"))
        && inner.trim().is_empty()
    {
        return Some("");
    }
    None
}

pub(crate) fn traverse_json_value<'a>(
    root: &'a serde_json::Value,
    path: &str,
) -> Option<&'a serde_json::Value> {
    let mut current = root;
    for dot_part in path.split('.') {
        let mut rest = dot_part;
        while let Some(bracket_start) = rest.find('[') {
            let prefix = &rest[..bracket_start];
            if !prefix.is_empty() {
                current = current.get(prefix)?;
            }
            let after = &rest[bracket_start + 1..];
            let bracket_end = after.find(']')?;
            let idx_str = after[..bracket_end].trim_matches(|c| c == '\'' || c == '"');
            if let Ok(idx) = idx_str.parse::<usize>() {
                current = current.get(idx)?;
            } else {
                current = current.get(idx_str)?;
            }
            rest = &after[bracket_end + 1..];
        }
        if !rest.is_empty() {
            if let Some(next) = current.get(rest) {
                current = next;
            } else if let Ok(idx) = rest.parse::<usize>() {
                current = current.get(idx)?;
            } else {
                return None;
            }
        }
    }
    Some(current)
}

pub(crate) fn traverse_json_path(root: &serde_json::Value, path: &str) -> Option<String> {
    match traverse_json_value(root, path)? {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Null => None,
        other => Some(other.to_string()),
    }
}

pub(crate) fn eval_generator(expr: &str) -> Option<String> {
    match expr {
        "$faker.uuid()" => Some(uuid::Uuid::new_v4().to_string()),
        "$faker.username()" => Some(format!(
            "user_{}",
            (rand::random::<u32>() % 900_000) + 100_000
        )),
        "$faker.email()" => Some(format!(
            "user_{}@example.com",
            (rand::random::<u32>() % 900_000) + 100_000
        )),
        "$faker.name()" => {
            const NAMES: &[&str] = &[
                "Alex Rivera",
                "Jordan Lee",
                "Morgan Taylor",
                "Casey Kim",
                "Riley Patel",
                "Quinn Chen",
            ];
            let idx = (rand::random::<u32>() as usize) % NAMES.len();
            Some(NAMES[idx].to_string())
        }
        "$faker.iso8601()" => Some(chrono::Utc::now().to_rfc3339()),
        _ => {
            if let Some(inner) = expr
                .strip_prefix("$random.int(")
                .and_then(|s| s.strip_suffix(')'))
            {
                let mut parts = inner.split(',').map(|p| p.trim().parse::<i64>().ok());
                if let (Some(Some(min)), Some(Some(max)), None) =
                    (parts.next(), parts.next(), parts.next())
                    && max >= min
                {
                    let span = (max - min) as u64 + 1;
                    let val = min + (rand::random::<u64>() % span) as i64;
                    return Some(val.to_string());
                }
            } else if let Some(inner) = expr
                .strip_prefix("$random.decimal(")
                .and_then(|s| s.strip_suffix(')'))
            {
                let mut parts = inner.split(',').map(|p| p.trim().parse::<f64>().ok());
                if let (Some(Some(min)), Some(Some(max)), None) =
                    (parts.next(), parts.next(), parts.next())
                    && max >= min
                {
                    let val = min + rand::random::<f64>() * (max - min);
                    return Some(format!("{:.2}", val));
                }
            }
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::protocol::ProtocolResponse;
    use reqwest::cookie::CookieStore as _;

    #[test]
    fn test_interpolation_generators_context_and_env() {
        let mut ctx = VuContext::new("run-1".to_string(), 0);
        ctx.set("orderId".to_string(), "ord-42".to_string());

        let mut extras = HashMap::new();
        extras.insert("$request.body.amount".to_string(), "99.50".to_string());
        extras.insert("$mock.call_count".to_string(), "2".to_string());

        let rendered = ctx.interpolate_with_extras(
            "id=${$context.orderId},amt=${$request.body.amount},n=${$mock.call_count},legacy=${orderId}",
            &extras,
        );
        assert_eq!(rendered, "id=ord-42,amt=99.50,n=2,legacy=ord-42");

        let uuid_str = ctx.interpolate("${$faker.uuid()}");
        assert!(uuid::Uuid::parse_str(&uuid_str).is_ok());

        let rand_int: i64 = ctx.interpolate("${$random.int(10, 20)}").parse().unwrap();
        assert!((10..=20).contains(&rand_int));
    }

    #[test]
    fn test_evaluate_boolean_rules_and_redaction() {
        let mut ctx = VuContext::new("run-1".to_string(), 0);
        ctx.set("expected".to_string(), "approved".to_string());
        ctx.set("auth_token".to_string(), "super-secret".to_string());
        ctx.set("db_password".to_string(), "pw123".to_string());

        let redacted = ctx.redacted_variables();
        assert_eq!(redacted.get("expected").unwrap(), "approved");
        assert_eq!(redacted.get("auth_token").unwrap(), "[REDACTED]");
        assert_eq!(redacted.get("db_password").unwrap(), "[REDACTED]");

        let mut headers = HashMap::new();
        headers.insert("X-Idempotency-Key".to_string(), "idem-1".to_string());
        let resp = ProtocolResponse {
            status_code: 201,
            latency_ms: 120,
            headers,
            body_json: Some(serde_json::json!({
                "status": "approved",
                "message": "order created",
                "amount": 150
            })),
            body_text: None,
            meta: serde_json::Value::Null,
            body_bytes: None,
        };

        assert!(ctx.evaluate_boolean_rule("response.status == 201", &resp));
        assert!(ctx.evaluate_boolean_rule("response.time < 500ms", &resp));
        assert!(ctx.evaluate_boolean_rule("json.status == \"${expected}\"", &resp));
        assert!(ctx.evaluate_boolean_rule("response.body.message contains \"created\"", &resp));
        assert!(ctx.evaluate_boolean_rule("json.amount >= 150", &resp));
        assert!(ctx.evaluate_boolean_rule("header['X-Idempotency-Key'] exists", &resp));
        assert!(!ctx.evaluate_boolean_rule("header['X-Missing'] exists", &resp));

        let resp_404 = ProtocolResponse {
            status_code: 404,
            latency_ms: 15,
            headers: HashMap::new(),
            body_json: Some(serde_json::json!({
                "errorCode": "ERR_NOT_FOUND",
                "message": "account missing"
            })),
            body_text: None,
            meta: serde_json::Value::Null,
            body_bytes: None,
        };
        assert!(ctx.evaluate_boolean_rule("response.status == 404", &resp_404));
        assert!(ctx.evaluate_boolean_rule("response.status in [400, 404]", &resp_404));
        assert!(!ctx.evaluate_boolean_rule("response.status in [200, 201]", &resp_404));
        assert!(
            ctx.evaluate_boolean_rule("json.errorCode in ['ERR_NOT_FOUND', 'ERR_GONE']", &resp_404)
        );
        assert!(
            !ctx.evaluate_boolean_rule("json.errorCode in ['ERR_AUTH', 'ERR_RATE']", &resp_404)
        );
    }

    #[test]
    fn test_redact_headers_and_compute_context_diff() {
        let mut hdrs = HashMap::new();
        hdrs.insert("Authorization".to_string(), "Bearer secret-abc".to_string());
        hdrs.insert("X-Api-Key".to_string(), "key-123".to_string());
        hdrs.insert("Content-Type".to_string(), "application/json".to_string());
        let redacted = redact_map(&hdrs);
        assert_eq!(redacted.get("Authorization").unwrap(), "[REDACTED]");
        assert_eq!(redacted.get("X-Api-Key").unwrap(), "[REDACTED]");
        assert_eq!(redacted.get("Content-Type").unwrap(), "application/json");

        let mut before = HashMap::new();
        before.insert("unchanged".to_string(), "same".to_string());
        before.insert("total".to_string(), "200".to_string());
        before.insert("temp".to_string(), "gone".to_string());

        let mut after = HashMap::new();
        after.insert("unchanged".to_string(), "same".to_string());
        after.insert("total".to_string(), "175".to_string());
        after.insert("orderId".to_string(), "ord-99".to_string());

        let diff = compute_context_diff(&before, &after);
        assert!(!diff.contains_key("unchanged"));
        assert_eq!(
            diff.get("orderId"),
            Some(&ContextChange::Added {
                value: "ord-99".to_string()
            })
        );
        assert_eq!(
            diff.get("total"),
            Some(&ContextChange::Modified {
                before: "200".to_string(),
                after: "175".to_string()
            })
        );
        assert_eq!(
            diff.get("temp"),
            Some(&ContextChange::Removed {
                before: "gone".to_string()
            })
        );
    }

    #[test]
    fn test_dollar_variable_and_nested_json_interpolation() {
        let mut ctx = VuContext::new("run-loop".to_string(), 0);
        ctx.set("current_account".to_string(), "552641246858".to_string());
        ctx.set(
            "accounts".to_string(),
            r#"["552641246858","555665688059"]"#.to_string(),
        );
        ctx.set(
            "selected_product".to_string(),
            r#"{"id":"prod-42","nested":{"tier":"gold"}}"#.to_string(),
        );

        assert_eq!(ctx.interpolate("${$current_account}"), "552641246858");
        assert_eq!(
            ctx.interpolate("${$context.accounts}"),
            r#"["552641246858","555665688059"]"#
        );
        assert_eq!(ctx.interpolate("${$selected_product.id}"), "prod-42");
        assert_eq!(
            ctx.interpolate("${$context.selected_product.nested.tier}"),
            "gold"
        );
    }

    #[test]
    fn test_reset_for_next_iteration_clears_vars_and_cookies_keeping_clients() {
        let mut ctx = VuContext::new("run-iter".to_string(), 1);
        ctx.set("session_token".to_string(), "abc-123".to_string());
        let _ = ctx.get_http_client();
        assert!(ctx.clients.http.is_some());

        let jar = ctx
            .clients
            .http_cookies
            .as_ref()
            .expect("cookie jar")
            .clone();
        let url = url::Url::parse("https://example.test/login").unwrap();
        let header = reqwest::header::HeaderValue::from_static("sid=xyz; Path=/");
        jar.set_cookies(&mut std::iter::once(&header), &url);
        assert!(jar.cookies(&url).is_some());

        ctx.reset_for_next_iteration();

        assert!(ctx.variables.is_empty());
        assert!(ctx.clients.http.is_some());
        assert!(
            ctx.clients
                .http_cookies
                .as_ref()
                .unwrap()
                .cookies(&url)
                .is_none()
        );
    }

    #[test]
    fn test_redact_map_redacts_nested_json_and_preserves_leading_zeros() {
        let mut map = HashMap::new();
        map.insert("customers.password".to_string(), "s3cr3t".to_string());
        map.insert("customers.id".to_string(), "00123".to_string());
        map.insert(
            "customers".to_string(),
            r#"{"id":"00123","email":"a@b.com","password":"pw","nested":{"api_key":"k-9"}}"#
                .to_string(),
        );

        let redacted = redact_map(&map);
        assert_eq!(
            redacted.get("customers.password").map(String::as_str),
            Some("[REDACTED]")
        );
        assert_eq!(
            redacted.get("customers.id").map(String::as_str),
            Some("00123")
        );

        let json_val: serde_json::Value =
            serde_json::from_str(redacted.get("customers").unwrap()).unwrap();
        assert_eq!(json_val["id"], "00123");
        assert_eq!(json_val["email"], "a@b.com");
        assert_eq!(json_val["password"], "[REDACTED]");
        assert_eq!(json_val["nested"]["api_key"], "[REDACTED]");
    }

    #[test]
    fn test_typed_values_and_json_interpolation_preserve_types_and_escape_strings() {
        let mut ctx = VuContext::new("run-typed".to_string(), 0);
        ctx.set_typed(
            "item".to_string(),
            serde_json::json!({
                "id": "00123",
                "amount": 1000.01,
                "qty": 3,
                "active": true,
                "note": "Say \"hi\"\nline2"
            }),
        );
        ctx.set_typed("tags".to_string(), serde_json::json!(["alpha", "beta"]));

        let template = serde_json::json!({
            "id": "${$item.id}",
            "amount": "${$item.amount}",
            "qty": "${$item.qty}",
            "active": "${$item.active}",
            "tags": "${$tags}",
            "summary": "Order ${$item.id}: ${$item.note}"
        });

        let rendered = ctx.interpolate_json_value(&template, &HashMap::new());
        assert_eq!(rendered["id"], serde_json::json!("00123"));
        assert_eq!(rendered["amount"], serde_json::json!(1000.01));
        assert_eq!(rendered["qty"], serde_json::json!(3));
        assert_eq!(rendered["active"], serde_json::json!(true));
        assert_eq!(rendered["tags"], serde_json::json!(["alpha", "beta"]));
        assert_eq!(
            rendered["summary"],
            serde_json::json!("Order 00123: Say \"hi\"\nline2")
        );

        ctx.reset_for_next_iteration();
        assert!(ctx.typed_values.is_empty());
        assert!(ctx.variables.is_empty());
    }

    #[test]
    fn test_strict_interpolation_escapes_nulls_and_json_scanner() {
        let mut ctx = VuContext::new("run-strict".to_string(), 0);
        ctx.set("a".to_string(), "alpha".to_string());
        ctx.set("blank".to_string(), "".to_string());
        ctx.set_typed("top_null".to_string(), serde_json::Value::Null);
        ctx.set_typed(
            "row".to_string(),
            serde_json::json!({
                "id": "001",
                "nullable": null
            }),
        );

        let extras = HashMap::new();

        // Escaped $${...}, dollar prices, and SQL $$...$$ stay intact with 0 unresolved tokens
        let (rendered, missing) =
            ctx.interpolate_checked("${a}-$${literal}-$100-DO $$ SELECT 1 $$", &extras);
        assert_eq!(rendered, "alpha-${literal}-$100-DO $$ SELECT 1 $$");
        assert!(missing.is_empty(), "{missing:?}");

        // Defined empty string and top-level/nested JSON null count as resolved
        let (null_rendered, null_missing) =
            ctx.interpolate_checked("${blank}|${top_null}|${row.nullable}|${row.id}", &extras);
        assert_eq!(null_rendered, "|||001");
        assert!(null_missing.is_empty(), "{null_missing:?}");

        // Unclosed ${abc stays literal without false positive, while missing keys, ${}, and bad generators fail
        let (unclosed, unclosed_missing) = ctx.interpolate_checked("prefix ${abc", &extras);
        assert_eq!(unclosed, "prefix ${abc");
        assert!(unclosed_missing.is_empty(), "{unclosed_missing:?}");

        let err = ctx
            .try_interpolate("${missing_key} ${} ${$faker.typo()} ${row.nope}")
            .unwrap_err()
            .to_string();
        assert!(err.contains("${missing_key}"), "{err}");
        assert!(err.contains("${}"), "{err}");
        assert!(err.contains("${$faker.typo()}"), "{err}");
        assert!(err.contains("${row.nope}"), "{err}");

        // JSON scanner catches nested unresolved keys/elements while passing escapes & nulls
        let json_payload = serde_json::json!({
            "ok_escape": "$${keep_me}",
            "ok_null": "${row.nullable}",
            "ok_top_null": "${top_null}",
            "items": [
                { "good": "${row.id}", "bad": "${missing_item}" }
            ],
            "empty_token": "${}"
        });
        let json_findings = ctx.find_unresolved_in_json(&json_payload, "body", &extras);
        assert_eq!(json_findings.len(), 2, "{json_findings:?}");
        assert_eq!(
            json_findings[0],
            ("body.empty_token".to_string(), vec!["${}".to_string()])
        );
        assert_eq!(
            json_findings[1],
            (
                "body.items[0].bad".to_string(),
                vec!["${missing_item}".to_string()]
            )
        );
    }
}
