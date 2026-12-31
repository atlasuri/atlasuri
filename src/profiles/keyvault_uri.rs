//! Azure Key Vault secret URI parser, sovereign cloud scope mapping, and SSRF host validation.

use crate::profiles::models::ProfileError;
use url::Url;

const ALLOWED_VAULT_SUFFIXES: &[(&str, &str)] = &[
    (".vault.azure.net", "https://vault.azure.net/.default"),
    (
        ".vault.usgovcloudapi.net",
        "https://vault.usgovcloudapi.net/.default",
    ),
    (".vault.azure.cn", "https://vault.azure.cn/.default"),
    (
        ".vault.microsoftazure.de",
        "https://vault.microsoftazure.de/.default",
    ),
];

/// Parsed and SSRF-validated reference to an Azure Key Vault secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyVaultSecretRef {
    pub base_url: String,
    pub vault_host: String,
    pub secret_name: String,
    pub version: Option<String>,
    pub scope: String,
    pub is_loopback_override: bool,
}

impl KeyVaultSecretRef {
    /// Parses either shorthand (`<vault>/<secret>[/<version>]`) or an explicit Key Vault URL
    /// (`https://<vault>.vault.azure.net/secrets/<secret>[/<version>]`), with optional `azure-kv://` prefix.
    ///
    /// # Errors
    /// Returns [`ProfileError::SecretResolution`] when the URI is malformed or targets a disallowed host.
    pub fn parse(raw: &str, allow_unsafe_endpoint: bool) -> Result<Self, ProfileError> {
        let stripped = raw.trim();
        let body = stripped
            .strip_prefix("azure-kv://")
            .or_else(|| stripped.strip_prefix("AZURE-KV://"))
            .unwrap_or(stripped)
            .trim();

        if body.is_empty() {
            return Err(ProfileError::SecretResolution(
                "empty azure-kv:// secret reference".to_string(),
            ));
        }

        if body.starts_with("https://") || body.starts_with("http://") {
            return Self::parse_explicit_url(body, allow_unsafe_endpoint);
        }

        if body.contains('?') || body.contains('#') || body.contains("..") {
            return Err(ProfileError::SecretResolution(
                "invalid azure-kv:// secret reference: query, fragment, or path traversal is not allowed"
                    .to_string(),
            ));
        }

        let parts: Vec<&str> = body.split('/').collect();
        if !(2..=3).contains(&parts.len()) {
            return Err(ProfileError::SecretResolution(
                "invalid azure-kv:// reference: expected 'azure-kv://<vault>/<secret>[/<version>]'"
                    .to_string(),
            ));
        }

        let vault = parts[0].trim();
        let secret_name = parts[1].trim();
        let version = parts.get(2).map(|v| v.trim());

        validate_vault_name(vault)?;
        validate_secret_name(secret_name)?;
        if let Some(v) = version {
            validate_version(v)?;
        }

        let vault_host = format!("{}.vault.azure.net", vault.to_ascii_lowercase());
        Ok(Self {
            base_url: format!("https://{vault_host}"),
            vault_host,
            secret_name: secret_name.to_string(),
            version: version.map(ToString::to_string),
            scope: "https://vault.azure.net/.default".to_string(),
            is_loopback_override: false,
        })
    }

    fn parse_explicit_url(
        url_str: &str,
        allow_unsafe_endpoint: bool,
    ) -> Result<Self, ProfileError> {
        let parsed = Url::parse(url_str).map_err(|e| {
            ProfileError::SecretResolution(format!("invalid azure-kv:// URL '{url_str}': {e}"))
        })?;

        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(ProfileError::SecretResolution(
                "invalid azure-kv:// URL: query strings and fragments are not allowed".to_string(),
            ));
        }

        let host = parsed
            .host_str()
            .ok_or_else(|| {
                ProfileError::SecretResolution("azure-kv:// URL is missing host".to_string())
            })?
            .to_ascii_lowercase();

        let scheme = parsed.scheme().to_ascii_lowercase();
        let (scope, is_loopback_override) = match resolve_allowed_host_scope(&host, &scheme) {
            Some(s) => (s.to_string(), false),
            None if allow_unsafe_endpoint && is_loopback_host(&host) => {
                ("https://vault.azure.net/.default".to_string(), true)
            }
            None => {
                return Err(ProfileError::SecretResolution(format!(
                    "disallowed Azure Key Vault host '{host}' (SSRF protection)"
                )));
            }
        };

        let path = parsed.path().trim_matches('/');
        let segments: Vec<&str> = path.split('/').collect();
        if segments.len() < 2 || segments.len() > 3 || segments[0] != "secrets" {
            return Err(ProfileError::SecretResolution(
                "invalid azure-kv:// URL path: expected '/secrets/<secret>[/<version>]'"
                    .to_string(),
            ));
        }

        let secret_name = segments[1];
        let version = segments.get(2).copied();
        validate_secret_name(secret_name)?;
        if let Some(v) = version {
            validate_version(v)?;
        }

        let base_url = match parsed.port() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        };

        Ok(Self {
            base_url,
            vault_host: host,
            secret_name: secret_name.to_string(),
            version: version.map(ToString::to_string),
            scope,
            is_loopback_override,
        })
    }

    /// Canonical cache key independent of shorthand vs explicit URL spelling.
    #[must_use]
    pub fn cache_key(&self) -> String {
        match &self.version {
            Some(v) => format!("{}/secrets/{}/{}", self.base_url, self.secret_name, v),
            None => format!("{}/secrets/{}", self.base_url, self.secret_name),
        }
    }

    /// Builds the full Azure Key Vault Secrets REST API GET URL.
    #[must_use]
    pub fn api_url(&self, api_version: &str) -> String {
        format!("{}?api-version={api_version}", self.cache_key())
    }
}

fn resolve_allowed_host_scope(host: &str, scheme: &str) -> Option<&'static str> {
    if scheme != "https" {
        return None;
    }
    for (suffix, scope) in ALLOWED_VAULT_SUFFIXES {
        if let Some(prefix) = host.strip_suffix(suffix)
            && !prefix.is_empty()
            && !prefix.contains('.')
        {
            return Some(scope);
        }
    }
    None
}

fn is_loopback_host(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]")
}

fn validate_vault_name(name: &str) -> Result<(), ProfileError> {
    let bytes = name.as_bytes();
    if !(3..=24).contains(&bytes.len()) {
        return Err(ProfileError::SecretResolution(format!(
            "invalid Azure Key Vault name '{name}': length must be 3..=24"
        )));
    }
    if !bytes[0].is_ascii_alphabetic() || !bytes[bytes.len() - 1].is_ascii_alphanumeric() {
        return Err(ProfileError::SecretResolution(format!(
            "invalid Azure Key Vault name '{name}': must start with a letter and end with a letter or digit"
        )));
    }
    if name.contains("--")
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-')
    {
        return Err(ProfileError::SecretResolution(format!(
            "invalid Azure Key Vault name '{name}': only ASCII alphanumeric and single hyphens allowed"
        )));
    }
    Ok(())
}

fn validate_secret_name(name: &str) -> Result<(), ProfileError> {
    if name.is_empty()
        || name.len() > 127
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(ProfileError::SecretResolution(format!(
            "invalid Azure Key Vault secret name '{name}': expected 1..=127 ASCII alphanumeric or hyphen chars"
        )));
    }
    Ok(())
}

fn validate_version(version: &str) -> Result<(), ProfileError> {
    if version.is_empty()
        || version.len() > 64
        || !version.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(ProfileError::SecretResolution(format!(
            "invalid Azure Key Vault secret version '{version}': expected 1..=64 ASCII alphanumeric chars"
        )));
    }
    Ok(())
}
