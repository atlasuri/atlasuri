use crate::dsl::dsl_parser::ProtoFiles;
use crate::engine::config::parse_duration;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use thiserror::Error;

/// Default environment namespace when none is specified.
pub const DEFAULT_ENV: &str = "default";

/// Default global variable scope matching all test namespaces in an environment.
pub const GLOBAL_VARIABLE_SCOPE: &str = "*";

/// Reserved Sled storage key segment representing the `*` global scope.
pub const GLOBAL_SCOPE_STORAGE_KEY: &str = "_global";

/// Sentinel string returned for masked secret fields in API/UI/MCP responses.
pub const REDACTED_SENTINEL: &str = "[REDACTED]";

/// Kind of profile stored under an environment namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileKind {
    Auth,
    Tls,
    Connections,
    Variables,
}

impl ProfileKind {
    /// Returns the canonical key segment used in Sled and REST paths.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::Tls => "tls",
            Self::Connections => "connections",
            Self::Variables => "variables",
        }
    }
}

impl fmt::Display for ProfileKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ProfileKind {
    type Err = ProfileError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auth" | "auth_profile" | "auth_profiles" => Ok(Self::Auth),
            "tls" | "tls_profile" | "tls_profiles" => Ok(Self::Tls),
            "connections" | "connection" => Ok(Self::Connections),
            "variables" | "variable" | "var" | "vars" => Ok(Self::Variables),
            other => Err(ProfileError::Validation(format!(
                "invalid profile kind '{other}': expected 'auth', 'tls', 'connections', or 'variables'"
            ))),
        }
    }
}

/// Domain errors returned by profile storage, validation, crypto, and secret resolution.
#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("profile '{name}' ({kind}) not found in environment '{env}'")]
    NotFound {
        env: String,
        kind: String,
        name: String,
    },

    #[error("profile '{name}' ({kind}) already exists in environment '{env}'")]
    AlreadyExists {
        env: String,
        kind: String,
        name: String,
    },

    #[error("{0}")]
    Validation(String),

    #[error("{message}")]
    Conflict {
        message: String,
        referencing_connections: Vec<String>,
    },

    #[error("profile encryption error: {0}")]
    Crypto(String),

    #[error("secret resolution error: {0}")]
    SecretResolution(String),

    #[error("profile storage error: {0}")]
    Storage(String),
}

/// Validates an environment or profile identifier (`[A-Za-z0-9._-]+`).
pub fn validate_profile_identifier(label: &str, value: &str) -> Result<String, ProfileError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ProfileError::Validation(format!(
            "{label} must not be empty"
        )));
    }
    if trimmed.len() > 128 {
        return Err(ProfileError::Validation(format!(
            "{label} '{trimmed}' exceeds maximum length of 128 characters"
        )));
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(ProfileError::Validation(format!(
            "{label} '{trimmed}' may only contain ASCII letters, digits, '-', '_', and '.'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validates and normalizes a variable scope (`"*"` or dotted test namespace prefix `[A-Za-z0-9._-]+`).
pub fn validate_variable_scope(scope: &str) -> Result<String, ProfileError> {
    let trimmed = scope.trim();
    if trimmed.is_empty() || trimmed == GLOBAL_VARIABLE_SCOPE {
        return Ok(GLOBAL_VARIABLE_SCOPE.to_string());
    }
    if trimmed == GLOBAL_SCOPE_STORAGE_KEY {
        return Err(ProfileError::Validation(format!(
            "scope '{trimmed}' is reserved; use '*' for environment-global variables"
        )));
    }
    if trimmed.len() > 128 {
        return Err(ProfileError::Validation(format!(
            "variable scope '{trimmed}' exceeds maximum length of 128 characters"
        )));
    }
    if trimmed.starts_with('.') || trimmed.ends_with('.') || trimmed.contains("..") {
        return Err(ProfileError::Validation(format!(
            "variable scope '{trimmed}' must not start/end with '.' or contain '..'"
        )));
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(ProfileError::Validation(format!(
            "variable scope '{trimmed}' may only contain ASCII letters, digits, '-', '_', and '.'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Encodes a validated scope into its Sled storage key segment (`*` -> `_global`).
#[must_use]
pub fn encode_scope_key(scope: &str) -> &str {
    if scope == GLOBAL_VARIABLE_SCOPE {
        GLOBAL_SCOPE_STORAGE_KEY
    } else {
        scope
    }
}

/// Decodes a Sled storage key segment back into the user-facing scope (`_global` -> `*`).
#[must_use]
pub fn decode_scope_key(key: &str) -> &str {
    if key == GLOBAL_SCOPE_STORAGE_KEY {
        GLOBAL_VARIABLE_SCOPE
    } else {
        key
    }
}

fn default_variable_scope() -> String {
    GLOBAL_VARIABLE_SCOPE.to_string()
}

/// Strongly-typed value stored in a namespaced [`VariableProfile`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum VariableValue {
    String(String),
    Integer(i64),
    Float(f64),
    Bool(bool),
}

impl VariableValue {
    /// Returns the canonical lowercase type name.
    #[must_use]
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Integer(_) => "integer",
            Self::Float(_) => "float",
            Self::Bool(_) => "bool",
        }
    }

    /// Converts the value to a native JSON value.
    #[must_use]
    pub fn to_json_value(&self) -> serde_json::Value {
        match self {
            Self::String(s) => serde_json::Value::String(s.clone()),
            Self::Integer(n) => serde_json::Value::Number((*n).into()),
            Self::Float(f) => serde_json::Number::from_f64(*f).map_or_else(
                || serde_json::Value::String(f.to_string()),
                serde_json::Value::Number,
            ),
            Self::Bool(b) => serde_json::Value::Bool(*b),
        }
    }

    /// Converts the value to a native YAML value for lossless AST parameterization.
    #[must_use]
    pub fn to_yaml_value(&self) -> serde_yaml::Value {
        match self {
            Self::String(s) => serde_yaml::Value::String(s.clone()),
            Self::Integer(n) => serde_yaml::Value::Number((*n).into()),
            Self::Float(f) => serde_yaml::Value::Number((*f).into()),
            Self::Bool(b) => serde_yaml::Value::Bool(*b),
        }
    }

    /// Converts the value to its string representation when embedded inside strings or URLs.
    #[must_use]
    pub fn to_display_string(&self) -> String {
        match self {
            Self::String(s) => s.clone(),
            Self::Integer(n) => n.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Bool(b) => b.to_string(),
        }
    }

    /// Parses a string input into a [`VariableValue`] using an explicit type tag (`string|integer|float|bool`).
    pub fn from_typed_str(var_type: &str, raw: &str) -> Result<Self, ProfileError> {
        match var_type.trim().to_ascii_lowercase().as_str() {
            "string" | "str" => Ok(Self::String(raw.to_string())),
            "integer" | "int" | "i64" => {
                let parsed = raw.trim().parse::<i64>().map_err(|e| {
                    ProfileError::Validation(format!("invalid integer variable value '{raw}': {e}"))
                })?;
                Ok(Self::Integer(parsed))
            }
            "float" | "number" | "f64" => {
                let parsed = raw.trim().parse::<f64>().map_err(|e| {
                    ProfileError::Validation(format!("invalid float variable value '{raw}': {e}"))
                })?;
                if !parsed.is_finite() {
                    return Err(ProfileError::Validation(format!(
                        "float variable value '{raw}' must be finite"
                    )));
                }
                Ok(Self::Float(parsed))
            }
            "bool" | "boolean" => match raw.trim().to_ascii_lowercase().as_str() {
                "true" => Ok(Self::Bool(true)),
                "false" => Ok(Self::Bool(false)),
                _ => Err(ProfileError::Validation(format!(
                    "invalid bool variable value '{raw}': expected 'true' or 'false'"
                ))),
            },
            other => Err(ProfileError::Validation(format!(
                "invalid variable type '{other}': expected 'string', 'integer', 'float', or 'bool'"
            ))),
        }
    }
}

/// Scoped, optionally secret global variable stored under `(env, scope, name)`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct VariableProfile {
    pub value: VariableValue,
    #[serde(default = "default_variable_scope")]
    pub scope: String,
    #[serde(default)]
    pub secret: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl fmt::Debug for VariableProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let displayed_value: String = if self.secret {
            REDACTED_SENTINEL.to_string()
        } else {
            format!("{:?}", self.value)
        };
        f.debug_struct("VariableProfile")
            .field("value", &displayed_value)
            .field("scope", &self.scope)
            .field("secret", &self.secret)
            .field("description", &self.description)
            .finish()
    }
}

impl VariableProfile {
    /// Validates scope syntax, finite float values, and secret string requirements.
    pub fn validate(&self) -> Result<(), ProfileError> {
        validate_variable_scope(&self.scope)?;
        if let VariableValue::Float(f) = self.value
            && !f.is_finite()
        {
            return Err(ProfileError::Validation(
                "float variable value must be finite".to_string(),
            ));
        }
        if self.secret {
            match &self.value {
                VariableValue::String(s) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() || trimmed == REDACTED_SENTINEL {
                        return Err(ProfileError::Validation(
                            "secret variable requires a non-empty string value".to_string(),
                        ));
                    }
                }
                _ => {
                    return Err(ProfileError::Validation(
                        "secret variables must have type 'string'".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Returns a secret-masked copy of this variable profile and whether it is secret.
    #[must_use]
    pub fn masked(&self) -> (Self, bool) {
        let mut copy = self.clone();
        if self.secret {
            copy.value = VariableValue::String(REDACTED_SENTINEL.to_string());
            (copy, true)
        } else {
            (copy, false)
        }
    }

    /// Restores an omitted or `"[REDACTED]"` secret value from `existing` during updates.
    pub fn preserve_secrets_from(&mut self, existing: &Self) {
        if self.secret
            && existing.secret
            && let VariableValue::String(incoming) = &self.value
            && is_preserve_sentinel(incoming)
        {
            self.value = existing.value.clone();
        }
    }
}

/// Normalizes an optional environment name, falling back to [`DEFAULT_ENV`].
#[must_use]
pub fn normalize_env(env: Option<&str>) -> String {
    env.map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_ENV)
        .to_string()
}

/// Client authentication method for RFC 6749 OAuth2 client-credentials token requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OAuth2AuthMethod {
    #[default]
    ClientSecretBasic,
    ClientSecretPost,
}

/// Reusable authentication profile definition.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthProfile {
    Bearer {
        #[serde(default)]
        token: String,
    },
    Basic {
        username: String,
        #[serde(default)]
        password: String,
    },
    ApiKey {
        #[serde(default)]
        key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        header: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query_param: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
    },
    Credentials {
        username: String,
        #[serde(default)]
        password: String,
    },
    Oauth2ClientCredentials {
        token_url: String,
        client_id: String,
        #[serde(default)]
        client_secret: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_method: Option<OAuth2AuthMethod>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_margin_secs: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tls_profile: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_on_401: Option<bool>,
    },
    TokenEndpoint {
        token_url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        method: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        headers: Option<HashMap<String, String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body: Option<serde_json::Value>,
        token_json_path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_in_json_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_ttl_secs: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_margin_secs: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tls_profile: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_on_401: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_prefix: Option<String>,
    },
    AzureEntra {
        credential: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_secret: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        certificate_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        certificate_password: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_file_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
}

impl fmt::Debug for AuthProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bearer { .. } => f
                .debug_struct("Bearer")
                .field("token", &REDACTED_SENTINEL)
                .finish(),
            Self::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &REDACTED_SENTINEL)
                .finish(),
            Self::ApiKey {
                header,
                query_param,
                prefix,
                ..
            } => f
                .debug_struct("ApiKey")
                .field("key", &REDACTED_SENTINEL)
                .field("header", header)
                .field("query_param", query_param)
                .field("prefix", prefix)
                .finish(),
            Self::Credentials { username, .. } => f
                .debug_struct("Credentials")
                .field("username", username)
                .field("password", &REDACTED_SENTINEL)
                .finish(),
            Self::Oauth2ClientCredentials {
                token_url,
                client_id,
                scope,
                audience,
                auth_method,
                refresh_margin_secs,
                tls_profile,
                retry_on_401,
                ..
            } => f
                .debug_struct("Oauth2ClientCredentials")
                .field("token_url", token_url)
                .field("client_id", client_id)
                .field("client_secret", &REDACTED_SENTINEL)
                .field("scope", scope)
                .field("audience", audience)
                .field("auth_method", auth_method)
                .field("refresh_margin_secs", refresh_margin_secs)
                .field("tls_profile", tls_profile)
                .field("retry_on_401", retry_on_401)
                .finish(),
            Self::TokenEndpoint {
                token_url,
                method,
                token_json_path,
                expires_in_json_path,
                default_ttl_secs,
                refresh_margin_secs,
                tls_profile,
                retry_on_401,
                token_prefix,
                ..
            } => f
                .debug_struct("TokenEndpoint")
                .field("token_url", token_url)
                .field("method", method)
                .field("headers", &REDACTED_SENTINEL)
                .field("body", &REDACTED_SENTINEL)
                .field("token_json_path", token_json_path)
                .field("expires_in_json_path", expires_in_json_path)
                .field("default_ttl_secs", default_ttl_secs)
                .field("refresh_margin_secs", refresh_margin_secs)
                .field("tls_profile", tls_profile)
                .field("retry_on_401", retry_on_401)
                .field("token_prefix", token_prefix)
                .finish(),
            Self::AzureEntra {
                credential,
                tenant_id,
                client_id,
                certificate_path,
                token_file_path,
                scope,
                ..
            } => f
                .debug_struct("AzureEntra")
                .field("credential", credential)
                .field("tenant_id", tenant_id)
                .field("client_id", client_id)
                .field("client_secret", &REDACTED_SENTINEL)
                .field("certificate_path", certificate_path)
                .field("certificate_password", &REDACTED_SENTINEL)
                .field("token_file_path", token_file_path)
                .field("scope", scope)
                .finish(),
        }
    }
}

fn validate_http_url(label: &str, raw: &str) -> Result<(), ProfileError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProfileError::Validation(format!(
            "{label} must not be empty"
        )));
    }
    if trimmed.contains("${") || trimmed.contains("{{") {
        return Ok(());
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|e| ProfileError::Validation(format!("invalid {label} '{trimmed}': {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ProfileError::Validation(format!(
            "invalid {label} '{trimmed}': scheme must be http or https"
        )));
    }
    Ok(())
}

fn is_preserve_sentinel(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.is_empty() || trimmed == REDACTED_SENTINEL
}

fn is_sensitive_header_name(name: &str) -> bool {
    crate::profiles::secret_value::is_sensitive_key_name(name)
}

fn mask_json_secrets(val: &mut serde_json::Value) -> bool {
    let mut masked = false;
    match val {
        serde_json::Value::Object(map) => {
            for (k, child) in map.iter_mut() {
                if is_sensitive_header_name(k) {
                    if !matches!(child, serde_json::Value::String(s) if s.is_empty()) {
                        *child = serde_json::Value::String(REDACTED_SENTINEL.to_string());
                        masked = true;
                    }
                } else if mask_json_secrets(child) {
                    masked = true;
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items.iter_mut() {
                if mask_json_secrets(item) {
                    masked = true;
                }
            }
        }
        _ => {}
    }
    masked
}

fn restore_json_secrets(incoming: &mut serde_json::Value, existing: &serde_json::Value) {
    match (incoming, existing) {
        (serde_json::Value::Object(in_map), serde_json::Value::Object(ex_map)) => {
            for (k, in_val) in in_map.iter_mut() {
                if let Some(ex_val) = ex_map.get(k) {
                    if is_sensitive_header_name(k)
                        && let Some(s) = in_val.as_str()
                        && is_preserve_sentinel(s)
                    {
                        *in_val = ex_val.clone();
                        continue;
                    }
                    restore_json_secrets(in_val, ex_val);
                }
            }
        }
        (serde_json::Value::Array(in_arr), serde_json::Value::Array(ex_arr)) => {
            for (in_item, ex_item) in in_arr.iter_mut().zip(ex_arr.iter()) {
                restore_json_secrets(in_item, ex_item);
            }
        }
        _ => {}
    }
}

impl crate::profiles::secret_value::EnforceSecret for AuthProfile {
    const SECRET_FIELDS: &'static [&'static str] = &[
        "token",
        "password",
        "client_secret",
        "certificate_password",
        "key",
        "value",
    ];
}

impl AuthProfile {
    /// Rejects plaintext secrets in secret-bearing fields unless they use a reference (`env:`, `enc:`, `${...}`, `{{...}}`).
    pub fn enforce_secret_references(&self) -> Result<(), ProfileError> {
        use crate::profiles::secret_value::EnforceSecret;
        let res = match self {
            Self::Bearer { token } => Self::enforce_secret_refs([("token", token.as_str())]),
            Self::Basic { password, .. } | Self::Credentials { password, .. } => {
                Self::enforce_secret_refs([("password", password.as_str())])
            }
            Self::ApiKey { key, .. } => Self::enforce_secret_refs([("key", key.as_str())]),
            Self::Oauth2ClientCredentials { client_secret, .. } => {
                Self::enforce_secret_refs([("client_secret", client_secret.as_str())])
            }
            Self::TokenEndpoint { headers, .. } => {
                let refs: Vec<(&str, &str)> = headers
                    .iter()
                    .flatten()
                    .filter(|(k, _)| is_sensitive_header_name(k))
                    .map(|(_, v)| ("value", v.as_str()))
                    .collect();
                Self::enforce_secret_refs(refs)
            }
            Self::AzureEntra {
                client_secret,
                certificate_password,
                ..
            } => {
                let mut refs = Vec::new();
                if let Some(s) = client_secret.as_deref() {
                    refs.push(("client_secret", s));
                }
                if let Some(p) = certificate_password.as_deref() {
                    refs.push(("certificate_password", p));
                }
                Self::enforce_secret_refs(refs)
            }
        };
        res.map_err(ProfileError::Validation)
    }

    /// Validates structural correctness and required fields of this auth profile.
    pub fn validate(&self) -> Result<(), ProfileError> {
        match self {
            Self::Bearer { token } => {
                if token.trim().is_empty() || token.trim() == REDACTED_SENTINEL {
                    return Err(ProfileError::Validation(
                        "bearer auth profile requires a non-empty 'token'".to_string(),
                    ));
                }
            }
            Self::Basic { username, password } => {
                if username.trim().is_empty() {
                    return Err(ProfileError::Validation(
                        "basic auth profile requires a non-empty 'username'".to_string(),
                    ));
                }
                if password.trim().is_empty() || password.trim() == REDACTED_SENTINEL {
                    return Err(ProfileError::Validation(
                        "basic auth profile requires a non-empty 'password'".to_string(),
                    ));
                }
            }
            Self::ApiKey {
                key,
                header,
                query_param,
                ..
            } => {
                if key.trim().is_empty() || key.trim() == REDACTED_SENTINEL {
                    return Err(ProfileError::Validation(
                        "api_key auth profile requires a non-empty 'key'".to_string(),
                    ));
                }
                let has_header = header.as_deref().is_some_and(|s| !s.trim().is_empty());
                let has_query = query_param.as_deref().is_some_and(|s| !s.trim().is_empty());
                if has_header == has_query {
                    return Err(ProfileError::Validation(
                        "api_key auth profile must specify exactly one of 'header' or 'query_param'"
                            .to_string(),
                    ));
                }
            }
            Self::Credentials { username, password } => {
                if username.trim().is_empty() {
                    return Err(ProfileError::Validation(
                        "credentials auth profile requires a non-empty 'username'".to_string(),
                    ));
                }
                if password.trim().is_empty() || password.trim() == REDACTED_SENTINEL {
                    return Err(ProfileError::Validation(
                        "credentials auth profile requires a non-empty 'password'".to_string(),
                    ));
                }
            }
            Self::Oauth2ClientCredentials {
                token_url,
                client_id,
                client_secret,
                tls_profile,
                ..
            } => {
                validate_http_url("token_url", token_url)?;
                if client_id.trim().is_empty() {
                    return Err(ProfileError::Validation(
                        "oauth2_client_credentials requires a non-empty 'client_id'".to_string(),
                    ));
                }
                if client_secret.trim().is_empty() || client_secret.trim() == REDACTED_SENTINEL {
                    return Err(ProfileError::Validation(
                        "oauth2_client_credentials requires a non-empty 'client_secret'"
                            .to_string(),
                    ));
                }
                if let Some(tls) = tls_profile {
                    validate_profile_identifier("tls_profile", tls)?;
                }
            }
            Self::TokenEndpoint {
                token_url,
                method,
                token_json_path,
                tls_profile,
                ..
            } => {
                validate_http_url("token_url", token_url)?;
                if token_json_path.trim().is_empty() {
                    return Err(ProfileError::Validation(
                        "token_endpoint requires a non-empty 'token_json_path'".to_string(),
                    ));
                }
                if let Some(m) = method {
                    let upper = m.trim().to_ascii_uppercase();
                    if !matches!(upper.as_str(), "GET" | "POST" | "PUT") {
                        return Err(ProfileError::Validation(format!(
                            "token_endpoint method '{m}' must be GET, POST, or PUT"
                        )));
                    }
                }
                if let Some(tls) = tls_profile {
                    validate_profile_identifier("tls_profile", tls)?;
                }
            }
            Self::AzureEntra {
                credential,
                tenant_id,
                client_id,
                client_secret,
                certificate_path,
                ..
            } => match credential.trim().to_ascii_lowercase().as_str() {
                "managed_identity" | "azure_cli" | "developer_tools" | "workload_identity" => {}
                "client_secret" => {
                    if tenant_id.as_deref().is_none_or(|s| s.trim().is_empty())
                        || client_id.as_deref().is_none_or(|s| s.trim().is_empty())
                        || client_secret
                            .as_deref()
                            .is_none_or(|s| s.trim().is_empty() || s.trim() == REDACTED_SENTINEL)
                    {
                        return Err(ProfileError::Validation(
                            "azure_entra client_secret requires 'tenant_id', 'client_id', and 'client_secret'"
                                .to_string(),
                        ));
                    }
                }
                "client_certificate" => {
                    if tenant_id.as_deref().is_none_or(|s| s.trim().is_empty())
                        || client_id.as_deref().is_none_or(|s| s.trim().is_empty())
                        || certificate_path
                            .as_deref()
                            .is_none_or(|s| s.trim().is_empty())
                    {
                        return Err(ProfileError::Validation(
                            "azure_entra client_certificate requires 'tenant_id', 'client_id', and 'certificate_path'"
                                .to_string(),
                        ));
                    }
                }
                other => {
                    return Err(ProfileError::Validation(format!(
                        "unsupported azure_entra credential '{other}': expected managed_identity, workload_identity, client_secret, client_certificate, azure_cli, or developer_tools"
                    )));
                }
            },
        }
        Ok(())
    }

    /// Returns the optional TLS profile referenced by dynamic token issuers.
    #[must_use]
    pub fn referenced_tls_profile(&self) -> Option<&str> {
        match self {
            Self::Oauth2ClientCredentials { tls_profile, .. }
            | Self::TokenEndpoint { tls_profile, .. } => tls_profile.as_deref(),
            _ => None,
        }
    }

    /// Returns a secret-masked copy of this auth profile and whether a secret was present.
    #[must_use]
    pub fn masked(&self) -> (Self, bool) {
        let mut copy = self.clone();
        let has_secret = match &mut copy {
            Self::Bearer { token } => {
                let present = !token.is_empty();
                if present {
                    *token = REDACTED_SENTINEL.to_string();
                }
                present
            }
            Self::Basic { password, .. } | Self::Credentials { password, .. } => {
                let present = !password.is_empty();
                if present {
                    *password = REDACTED_SENTINEL.to_string();
                }
                present
            }
            Self::ApiKey { key, .. } => {
                let present = !key.is_empty();
                if present {
                    *key = REDACTED_SENTINEL.to_string();
                }
                present
            }
            Self::Oauth2ClientCredentials { client_secret, .. } => {
                let present = !client_secret.is_empty();
                if present {
                    *client_secret = REDACTED_SENTINEL.to_string();
                }
                present
            }
            Self::TokenEndpoint { headers, body, .. } => {
                let mut present = false;
                if let Some(hdrs) = headers {
                    for (k, v) in hdrs.iter_mut() {
                        if is_sensitive_header_name(k) && !v.is_empty() {
                            *v = REDACTED_SENTINEL.to_string();
                            present = true;
                        }
                    }
                }
                if let Some(body_val) = body
                    && mask_json_secrets(body_val)
                {
                    present = true;
                }
                present
            }
            Self::AzureEntra {
                client_secret,
                certificate_password,
                ..
            } => {
                let mut present = false;
                if let Some(s) = client_secret.as_mut()
                    && !s.is_empty()
                {
                    *s = REDACTED_SENTINEL.to_string();
                    present = true;
                }
                if let Some(p) = certificate_password.as_mut()
                    && !p.is_empty()
                {
                    *p = REDACTED_SENTINEL.to_string();
                    present = true;
                }
                present
            }
        };
        (copy, has_secret)
    }

    /// Restores omitted or `"[REDACTED]"` secret fields from `existing` during updates.
    pub fn preserve_secrets_from(&mut self, existing: &Self) {
        match (self, existing) {
            (Self::Bearer { token }, Self::Bearer { token: old_tok }) => {
                if is_preserve_sentinel(token) {
                    *token = old_tok.clone();
                }
            }
            (
                Self::Basic { password, .. },
                Self::Basic {
                    password: old_pw, ..
                },
            )
            | (
                Self::Credentials { password, .. },
                Self::Credentials {
                    password: old_pw, ..
                },
            ) => {
                if is_preserve_sentinel(password) {
                    *password = old_pw.clone();
                }
            }
            (Self::ApiKey { key, .. }, Self::ApiKey { key: old_key, .. }) => {
                if is_preserve_sentinel(key) {
                    *key = old_key.clone();
                }
            }
            (
                Self::Oauth2ClientCredentials { client_secret, .. },
                Self::Oauth2ClientCredentials {
                    client_secret: old_secret,
                    ..
                },
            ) => {
                if is_preserve_sentinel(client_secret) {
                    *client_secret = old_secret.clone();
                }
            }
            (
                Self::TokenEndpoint { headers, body, .. },
                Self::TokenEndpoint {
                    headers: old_headers,
                    body: old_body,
                    ..
                },
            ) => {
                if let (Some(hdrs), Some(old_hdrs)) = (headers.as_mut(), old_headers.as_ref()) {
                    for (k, v) in hdrs.iter_mut() {
                        if is_sensitive_header_name(k)
                            && is_preserve_sentinel(v)
                            && let Some(old_v) = old_hdrs.get(k)
                        {
                            *v = old_v.clone();
                        }
                    }
                }
                if let (Some(in_body), Some(ex_body)) = (body.as_mut(), old_body.as_ref()) {
                    restore_json_secrets(in_body, ex_body);
                }
            }
            (
                Self::AzureEntra {
                    client_secret,
                    certificate_password,
                    ..
                },
                Self::AzureEntra {
                    client_secret: old_secret,
                    certificate_password: old_pw,
                    ..
                },
            ) => {
                if let (Some(s), Some(old_s)) = (client_secret.as_mut(), old_secret.as_ref())
                    && is_preserve_sentinel(s)
                {
                    *s = old_s.clone();
                } else if client_secret.is_none() {
                    *client_secret = old_secret.clone();
                }
                if let (Some(p), Some(old_p)) = (certificate_password.as_mut(), old_pw.as_ref())
                    && is_preserve_sentinel(p)
                {
                    *p = old_p.clone();
                } else if certificate_password.is_none() {
                    *certificate_password = old_pw.clone();
                }
            }
            _ => {}
        }
    }
}

/// Reusable TLS/mTLS profile supporting file paths (CLI/GitOps) and inline PEM strings (UI/MCP).
#[derive(Hash, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_pem: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_cert_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_cert_pem: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_key_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_key_pem: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insecure_skip_verify: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starttls: Option<bool>,
}

impl fmt::Debug for TlsProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsProfile")
            .field("ca_cert_path", &self.ca_cert_path)
            .field(
                "ca_cert_pem",
                &self.ca_cert_pem.as_ref().map(|_| "<PEM_PRESENT>"),
            )
            .field("client_cert_path", &self.client_cert_path)
            .field(
                "client_cert_pem",
                &self.client_cert_pem.as_ref().map(|_| "<PEM_PRESENT>"),
            )
            .field("client_key_path", &self.client_key_path)
            .field(
                "client_key_pem",
                &self.client_key_pem.as_ref().map(|_| REDACTED_SENTINEL),
            )
            .field("domain_name", &self.domain_name)
            .field("insecure_skip_verify", &self.insecure_skip_verify)
            .field("starttls", &self.starttls)
            .finish()
    }
}

impl crate::profiles::secret_value::EnforceSecret for TlsProfile {
    const SECRET_FIELDS: &'static [&'static str] = &["client_key_pem"];
}

impl TlsProfile {
    /// Rejects plaintext inline `client_key_pem` unless it uses a secret reference (`env:`, `enc:`, `${...}`, `{{...}}`).
    pub fn enforce_secret_references(&self) -> Result<(), ProfileError> {
        use crate::profiles::secret_value::EnforceSecret;
        let entries = self
            .client_key_pem
            .as_deref()
            .into_iter()
            .map(|v| ("client_key_pem", v));
        Self::enforce_secret_refs(entries).map_err(ProfileError::Validation)
    }

    /// Returns a secret-masked copy (redacting inline `client_key_pem`) and `has_secret`.
    #[must_use]
    pub fn masked(&self) -> (Self, bool) {
        let mut copy = self.clone();
        let has_secret = copy
            .client_key_pem
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if has_secret {
            copy.client_key_pem = Some(REDACTED_SENTINEL.to_string());
        }
        (copy, has_secret)
    }

    /// Restores omitted or `"[REDACTED]"` `client_key_pem` from `existing` when updating.
    pub fn preserve_secrets_from(&mut self, existing: &Self) {
        let replace = match self.client_key_pem.as_deref() {
            Some(s) => is_preserve_sentinel(s),
            None => self
                .client_key_path
                .as_deref()
                .is_none_or(|p| p.trim().is_empty()),
        };
        if replace && existing.client_key_pem.is_some() && self.client_key_path.is_none() {
            self.client_key_pem = existing.client_key_pem.clone();
        }
    }
}

/// Cookie isolation mode for HTTP connection pools.
#[derive(Hash, Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpCookieMode {
    #[default]
    PerVu,
    None,
}

/// Shared pool tuning settings across protocol connections.
#[derive(Hash, Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_connections: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquire_timeout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_timeout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_idle_per_host: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cookie_mode: Option<HttpCookieMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channels: Option<usize>,
}

impl PoolConfig {
    /// Validates duration strings and positive numeric bounds.
    pub fn validate(&self) -> Result<(), ProfileError> {
        if self.max_connections == Some(0) {
            return Err(ProfileError::Validation(
                "pool.max_connections must be at least 1".to_string(),
            ));
        }
        if self.channels == Some(0) {
            return Err(ProfileError::Validation(
                "pool.channels must be at least 1".to_string(),
            ));
        }
        if let Some(acq) = &self.acquire_timeout {
            match parse_duration(acq) {
                Some(d) if !d.is_zero() => {}
                _ => {
                    return Err(ProfileError::Validation(format!(
                        "invalid pool.acquire_timeout '{acq}': expected positive duration like '5s'"
                    )));
                }
            }
        }
        if let Some(idle) = &self.idle_timeout {
            match parse_duration(idle) {
                Some(d) if !d.is_zero() => {}
                _ => {
                    return Err(ProfileError::Validation(format!(
                        "invalid pool.idle_timeout '{idle}': expected positive duration like '60s'"
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Supported target protocol types for named connection profiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionProtocol {
    #[serde(alias = "https")]
    Http,
    Grpc,
    Postgres,
    Ldap,
    Kafka,
    #[serde(rename = "eventhub")]
    EventHub,
    Cassandra,
    #[serde(alias = "flight_sql")]
    ArrowFlight,
    #[serde(alias = "cosmos_nosql", alias = "cosmosdb.nosql")]
    Cosmos,
    #[serde(alias = "solrcloud", alias = "apache_solr")]
    Solr,
}

impl ConnectionProtocol {
    /// Returns the canonical lowercase protocol name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Grpc => "grpc",
            Self::Postgres => "postgres",
            Self::Ldap => "ldap",
            Self::Kafka => "kafka",
            Self::EventHub => "eventhub",
            Self::Cassandra => "cassandra",
            Self::ArrowFlight => "arrow_flight",
            Self::Cosmos => "cosmos",
            Self::Solr => "solr",
        }
    }
}

/// Reusable connection profile combining endpoint settings, pool tuning, auth, and TLS.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionProfile {
    pub protocol: ConnectionProtocol,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<PoolConfig>,

    // HTTP fields
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    // gRPC / LDAP shared endpoint field
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proto: Option<ProtoFiles>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proto_includes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub descriptor_set: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<HashMap<String, String>>,

    // Postgres fields
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,

    // LDAP fields
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_dn: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_dn: Option<String>,

    #[serde(flatten)]
    pub kafka: super::kafka::KafkaSecurity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brokers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,

    // Cassandra fields
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyspace: Option<String>,

    // Cosmos DB NoSQL fields
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_regions: Option<Vec<String>>,

    // Apache Solr fields
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoints: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
}

impl fmt::Debug for ConnectionProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted_headers: Option<HashMap<String, String>> = self.headers.as_ref().map(|m| {
            m.iter()
                .map(|(k, v)| {
                    if is_sensitive_header_name(k) {
                        (k.clone(), REDACTED_SENTINEL.to_string())
                    } else {
                        (
                            k.clone(),
                            crate::profiles::secret_value::redact_text_secrets(v, &[]),
                        )
                    }
                })
                .collect()
        });
        let redacted_metadata: Option<HashMap<String, String>> = self.metadata.as_ref().map(|m| {
            m.iter()
                .map(|(k, v)| {
                    if is_sensitive_header_name(k) {
                        (k.clone(), REDACTED_SENTINEL.to_string())
                    } else {
                        (
                            k.clone(),
                            crate::profiles::secret_value::redact_text_secrets(v, &[]),
                        )
                    }
                })
                .collect()
        });
        let redacted_url = self
            .url
            .as_deref()
            .map(crate::profiles::secret_value::redact_url_credentials);
        let redacted_base_url = self
            .base_url
            .as_deref()
            .map(crate::profiles::secret_value::redact_url_credentials);
        let redacted_endpoint = self
            .endpoint
            .as_deref()
            .map(crate::profiles::secret_value::redact_url_credentials);
        let redacted_endpoints: Option<Vec<String>> = self.endpoints.as_ref().map(|eps| {
            eps.iter()
                .map(|u| crate::profiles::secret_value::redact_url_credentials(u))
                .collect()
        });

        f.debug_struct("ConnectionProfile")
            .field("protocol", &self.protocol)
            .field("auth_profile", &self.auth_profile)
            .field("auth", &self.auth)
            .field("tls_profile", &self.tls_profile)
            .field("tls", &self.tls)
            .field("pool", &self.pool)
            .field("base_url", &redacted_base_url)
            .field("headers", &redacted_headers)
            .field("timeout", &self.timeout)
            .field("endpoint", &redacted_endpoint)
            .field("metadata", &redacted_metadata)
            .field("url", &redacted_url)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("bind_dn", &self.bind_dn)
            .field("base_dn", &self.base_dn)
            .field("kafka", &self.kafka)
            .field("brokers", &self.brokers)
            .field("topic", &self.topic)
            .field("nodes", &self.nodes)
            .field("keyspace", &self.keyspace)
            .field("container", &self.container)
            .field("region", &self.region)
            .field("preferred_regions", &self.preferred_regions)
            .field("endpoints", &redacted_endpoints)
            .field("collection", &self.collection)
            .finish_non_exhaustive()
    }
}

impl ConnectionProfile {
    /// Validates mutual-exclusion rules, protocol-required target fields, pool config, and inline auth/tls.
    pub fn validate(&self) -> Result<(), ProfileError> {
        if self.auth_profile.is_some() && self.auth.is_some() {
            return Err(ProfileError::Validation(
                "connection cannot specify both 'auth_profile' and inline 'auth'".to_string(),
            ));
        }
        if self.tls_profile.is_some() && self.tls.is_some() {
            return Err(ProfileError::Validation(
                "connection cannot specify both 'tls_profile' and inline 'tls'".to_string(),
            ));
        }
        if let Some(auth_ref) = &self.auth_profile {
            validate_profile_identifier("auth_profile", auth_ref)?;
        }
        if let Some(tls_ref) = &self.tls_profile {
            validate_profile_identifier("tls_profile", tls_ref)?;
        }
        if let Some(inline_auth) = &self.auth {
            inline_auth.validate()?;
        }
        if let Some(inline_tls) = &self.tls {
            inline_tls.validate()?;
        }
        if let Some(pool) = &self.pool {
            pool.validate()?;
        }
        if let Some(t) = &self.timeout {
            match parse_duration(t) {
                Some(d) if !d.is_zero() => {}
                _ => {
                    return Err(ProfileError::Validation(format!(
                        "invalid connection timeout '{t}': expected positive duration like '10s'"
                    )));
                }
            }
        }

        match self.protocol {
            ConnectionProtocol::Http => {
                let base = self.base_url.as_deref().map(str::trim).unwrap_or("");
                if base.is_empty() {
                    return Err(ProfileError::Validation(
                        "http connection requires 'base_url'".to_string(),
                    ));
                }
                validate_http_url("base_url", base)?;
            }
            ConnectionProtocol::Grpc => {
                if self
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    return Err(ProfileError::Validation(
                        "grpc connection requires 'endpoint'".to_string(),
                    ));
                }
            }
            ConnectionProtocol::Postgres => {
                let has_url = self.url.as_deref().is_some_and(|s| !s.trim().is_empty());
                let has_host = self.host.as_deref().is_some_and(|s| !s.trim().is_empty());
                if !has_url && !has_host {
                    return Err(ProfileError::Validation(
                        "postgres connection requires 'url' or 'host'".to_string(),
                    ));
                }
            }
            ConnectionProtocol::Ldap => {
                if self
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    return Err(ProfileError::Validation(
                        "ldap connection requires 'endpoint'".to_string(),
                    ));
                }
            }
            ConnectionProtocol::EventHub => self.kafka.validate(true)?,
            ConnectionProtocol::Kafka => {
                self.kafka.validate(false)?;
                let has_brokers = self
                    .brokers
                    .as_ref()
                    .is_some_and(|b| b.iter().any(|item| !item.trim().is_empty()));
                if !has_brokers {
                    return Err(ProfileError::Validation(
                        "kafka connection requires non-empty 'brokers'".to_string(),
                    ));
                }
            }
            ConnectionProtocol::Cassandra => {
                let has_nodes = self
                    .nodes
                    .as_ref()
                    .is_some_and(|n| n.iter().any(|item| !item.trim().is_empty()));
                if !has_nodes {
                    return Err(ProfileError::Validation(
                        "cassandra connection requires non-empty 'nodes'".to_string(),
                    ));
                }
            }
            ConnectionProtocol::ArrowFlight => {
                if self
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    return Err(ProfileError::Validation(
                        "arrow_flight connection requires 'endpoint'".to_string(),
                    ));
                }
            }
            ConnectionProtocol::Cosmos => {
                let endpoint = self.endpoint.as_deref().map(str::trim).unwrap_or("");
                let conn_str = self
                    .kafka
                    .connection_string
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("");
                if endpoint.is_empty() && conn_str.is_empty() {
                    return Err(ProfileError::Validation(
                        "cosmos connection requires 'endpoint' or 'connection_string'".to_string(),
                    ));
                }
                if !endpoint.is_empty() {
                    validate_http_url("endpoint", endpoint)?;
                }
                if !conn_str.is_empty()
                    && !crate::profiles::secret_value::is_secret_reference(conn_str)
                {
                    let lower = conn_str.to_ascii_lowercase();
                    if !lower.contains("accountendpoint=") || !lower.contains("accountkey=") {
                        return Err(ProfileError::Validation(
                            "cosmos connection_string must include AccountEndpoint= and AccountKey="
                                .to_string(),
                        ));
                    }
                }
            }
            ConnectionProtocol::Solr => {
                let base = self.base_url.as_deref().map(str::trim).unwrap_or("");
                let ep = self.endpoint.as_deref().map(str::trim).unwrap_or("");
                let has_endpoints = if let Some(eps) = &self.endpoints {
                    if eps.is_empty() {
                        return Err(ProfileError::Validation(
                            "solr connection 'endpoints' must not be empty when specified"
                                .to_string(),
                        ));
                    }
                    for item in eps {
                        let trimmed = item.trim();
                        if trimmed.is_empty() {
                            return Err(ProfileError::Validation(
                                "solr connection 'endpoints' must not contain blank entries"
                                    .to_string(),
                            ));
                        }
                        validate_http_url("endpoints", trimmed)?;
                    }
                    true
                } else {
                    false
                };
                if base.is_empty() && ep.is_empty() && !has_endpoints {
                    return Err(ProfileError::Validation(
                        "solr connection requires 'base_url', 'endpoint', or 'endpoints'"
                            .to_string(),
                    ));
                }
                if !base.is_empty() {
                    validate_http_url("base_url", base)?;
                }
                if !ep.is_empty() {
                    validate_http_url("endpoint", ep)?;
                }
            }
        }

        Ok(())
    }

    /// Returns a secret-masked copy of this connection profile and `has_secret`.
    #[must_use]
    pub fn masked(&self) -> (Self, bool) {
        let mut copy = self.clone();
        let mut has_secret = copy.kafka.mask();

        if let Some(auth) = &self.auth {
            let (masked_auth, auth_secret) = auth.masked();
            copy.auth = Some(masked_auth);
            has_secret |= auth_secret;
        }
        if let Some(tls) = &self.tls {
            let (masked_tls, tls_secret) = tls.masked();
            copy.tls = Some(masked_tls);
            has_secret |= tls_secret;
        }
        if let Some(hdrs) = &mut copy.headers {
            for (k, v) in hdrs.iter_mut() {
                if is_sensitive_header_name(k) && !v.is_empty() {
                    *v = REDACTED_SENTINEL.to_string();
                    has_secret = true;
                }
            }
        }
        if let Some(meta) = &mut copy.metadata {
            for (k, v) in meta.iter_mut() {
                if is_sensitive_header_name(k) && !v.is_empty() {
                    *v = REDACTED_SENTINEL.to_string();
                    has_secret = true;
                }
            }
        }
        if let Some(url) = &mut copy.url
            && let Ok(mut parsed) = url::Url::parse(url)
            && parsed.password().is_some()
        {
            let _ = parsed.set_password(Some(REDACTED_SENTINEL));
            *url = parsed.to_string();
            has_secret = true;
        }
        if let Some(base_url) = &mut copy.base_url
            && let Ok(mut parsed) = url::Url::parse(base_url)
            && parsed.password().is_some()
        {
            let _ = parsed.set_password(Some(REDACTED_SENTINEL));
            *base_url = parsed.to_string();
            has_secret = true;
        }
        if let Some(endpoint) = &mut copy.endpoint
            && let Ok(mut parsed) = url::Url::parse(endpoint)
            && parsed.password().is_some()
        {
            let _ = parsed.set_password(Some(REDACTED_SENTINEL));
            *endpoint = parsed.to_string();
            has_secret = true;
        }
        if let Some(endpoints) = &mut copy.endpoints {
            for ep in endpoints.iter_mut() {
                if let Ok(mut parsed) = url::Url::parse(ep)
                    && parsed.password().is_some()
                {
                    let _ = parsed.set_password(Some(REDACTED_SENTINEL));
                    *ep = parsed.to_string();
                    has_secret = true;
                }
            }
        }

        (copy, has_secret)
    }

    /// Restores omitted or `"[REDACTED]"` inline secrets from `existing`.
    pub fn preserve_secrets_from(&mut self, existing: &Self) {
        self.kafka.preserve(&existing.kafka);
        if let (Some(in_auth), Some(ex_auth)) = (&mut self.auth, &existing.auth) {
            in_auth.preserve_secrets_from(ex_auth);
        }
        if let (Some(in_tls), Some(ex_tls)) = (&mut self.tls, &existing.tls) {
            in_tls.preserve_secrets_from(ex_tls);
        }
        if let (Some(hdrs), Some(ex_hdrs)) = (&mut self.headers, &existing.headers) {
            for (k, v) in hdrs.iter_mut() {
                if is_sensitive_header_name(k)
                    && is_preserve_sentinel(v)
                    && let Some(old_v) = ex_hdrs.get(k)
                {
                    *v = old_v.clone();
                }
            }
        }
        if let (Some(meta), Some(ex_meta)) = (&mut self.metadata, &existing.metadata) {
            for (k, v) in meta.iter_mut() {
                if is_sensitive_header_name(k)
                    && is_preserve_sentinel(v)
                    && let Some(old_v) = ex_meta.get(k)
                {
                    *v = old_v.clone();
                }
            }
        }
        if let (Some(in_url), Some(ex_url)) = (&mut self.url, &existing.url)
            && let (Ok(mut parsed_in), Ok(parsed_ex)) =
                (url::Url::parse(in_url), url::Url::parse(ex_url))
            && parsed_in
                .password()
                .is_some_and(|p| p == REDACTED_SENTINEL || p == "%5BREDACTED%5D")
            && let Some(old_pw) = parsed_ex.password()
        {
            let _ = parsed_in.set_password(Some(old_pw));
            *in_url = parsed_in.to_string();
        }
        if let (Some(in_url), Some(ex_url)) = (&mut self.base_url, &existing.base_url)
            && let (Ok(mut parsed_in), Ok(parsed_ex)) =
                (url::Url::parse(in_url), url::Url::parse(ex_url))
            && parsed_in
                .password()
                .is_some_and(|p| p == REDACTED_SENTINEL || p == "%5BREDACTED%5D")
            && let Some(old_pw) = parsed_ex.password()
        {
            let _ = parsed_in.set_password(Some(old_pw));
            *in_url = parsed_in.to_string();
        }
        if let (Some(in_url), Some(ex_url)) = (&mut self.endpoint, &existing.endpoint)
            && let (Ok(mut parsed_in), Ok(parsed_ex)) =
                (url::Url::parse(in_url), url::Url::parse(ex_url))
            && parsed_in
                .password()
                .is_some_and(|p| p == REDACTED_SENTINEL || p == "%5BREDACTED%5D")
            && let Some(old_pw) = parsed_ex.password()
        {
            let _ = parsed_in.set_password(Some(old_pw));
            *in_url = parsed_in.to_string();
        }
        if let (Some(in_eps), Some(ex_eps)) = (&mut self.endpoints, &existing.endpoints) {
            for (in_ep, ex_ep) in in_eps.iter_mut().zip(ex_eps.iter()) {
                if let (Ok(mut parsed_in), Ok(parsed_ex)) =
                    (url::Url::parse(in_ep), url::Url::parse(ex_ep))
                    && parsed_in
                        .password()
                        .is_some_and(|p| p == REDACTED_SENTINEL || p == "%5BREDACTED%5D")
                    && let Some(old_pw) = parsed_ex.password()
                {
                    let _ = parsed_in.set_password(Some(old_pw));
                    *in_ep = parsed_in.to_string();
                }
            }
        }
    }
}

/// Extracted X.509 certificate metadata and expiry diagnostics produced by [`TlsProfile::validate`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsCertMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_after: Option<String>,
    pub expired: bool,
    pub cert_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_not_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_expired: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Persisted profile envelope stored in Sled with version tracking.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredProfile<T> {
    pub name: String,
    pub env: String,
    pub version: u64,
    pub updated_at: DateTime<Utc>,
    #[serde(flatten)]
    pub spec: T,
}

/// Secret-masked API/CLI/MCP projection of a stored profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileView<T> {
    pub name: String,
    pub env: String,
    pub version: u64,
    pub updated_at: DateTime<Utc>,
    pub has_secret: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_metadata: Option<TlsCertMetadata>,
    #[serde(flatten)]
    pub spec: T,
}

/// Environment summary returned by `GET /api/v1/environments`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentSummary {
    pub name: String,
    pub auth_count: usize,
    pub tls_count: usize,
    pub connection_count: usize,
    #[serde(default)]
    pub variable_count: usize,
}
