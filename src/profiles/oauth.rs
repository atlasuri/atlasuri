use crate::profiles::models::{AuthProfile, OAuth2AuthMethod, ProfileError};
use crate::profiles::secret_value::{SecretString, redact_text_secrets};
use crate::profiles::secrets::CompositeSecretResolver;
use crate::profiles::store::ProfileRegistry;
use crate::profiles::tls_validate::build_reqwest_client_with_tls;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use reqwest::Method;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Cache key scoping a token slot by environment, profile identifier, and profile version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TokenCacheKey {
    pub env: String,
    pub profile_key: String,
    pub version: u64,
}

#[derive(Debug, Clone)]
struct CachedToken {
    access_token: SecretString,
    token_prefix: String,
    expires_at: Instant,
}

/// Worker-shared single-flight OAuth2 & custom token-endpoint cache.
///
/// Concurrent VUs sharing the same `(env, profile_key, version)` synchronize on a
/// per-key `tokio::sync::Mutex`, guaranteeing only one IdP request is sent per expiry window.
#[derive(Debug, Default)]
pub struct OAuthTokenCache {
    slots: RwLock<HashMap<TokenCacheKey, Arc<Mutex<Option<CachedToken>>>>>,
}

impl OAuthTokenCache {
    /// Creates an empty token cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn slot_for(&self, key: &TokenCacheKey) -> Arc<Mutex<Option<CachedToken>>> {
        if let Ok(guard) = self.slots.read()
            && let Some(slot) = guard.get(key)
        {
            return Arc::clone(slot);
        }
        let mut guard = self.slots.write().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(None))),
        )
    }

    /// Returns `(header_prefix, token)` from cache or fetches a fresh token under single-flight lock.
    pub async fn get_token(
        &self,
        key: &TokenCacheKey,
        auth: &AuthProfile,
        env: &str,
        registry: &ProfileRegistry,
        resolver: &CompositeSecretResolver,
    ) -> Result<(String, String), ProfileError> {
        let slot = self.slot_for(key);
        let mut guard = slot.lock().await;
        let margin = Duration::from_secs(refresh_margin_secs(auth));

        if let Some(cached) = guard.as_ref()
            && Instant::now() + margin < cached.expires_at
        {
            return Ok((
                cached.token_prefix.clone(),
                cached.access_token.expose_secret().to_string(),
            ));
        }

        let fetched = fetch_token(auth, env, registry, resolver).await?;
        let out = (
            fetched.token_prefix.clone(),
            fetched.access_token.expose_secret().to_string(),
        );
        *guard = Some(fetched);
        Ok(out)
    }

    /// Refreshes the token after a 401 response, deduplicating concurrent refresh attempts.
    pub async fn force_refresh(
        &self,
        key: &TokenCacheKey,
        failed_token: &str,
        auth: &AuthProfile,
        env: &str,
        registry: &ProfileRegistry,
        resolver: &CompositeSecretResolver,
    ) -> Result<(String, String), ProfileError> {
        let slot = self.slot_for(key);
        let mut guard = slot.lock().await;
        let margin = Duration::from_secs(refresh_margin_secs(auth));

        if let Some(cached) = guard.as_ref()
            && cached.access_token.expose_secret() != failed_token
            && Instant::now() + margin < cached.expires_at
        {
            return Ok((
                cached.token_prefix.clone(),
                cached.access_token.expose_secret().to_string(),
            ));
        }

        let fetched = fetch_token(auth, env, registry, resolver).await?;
        let out = (
            fetched.token_prefix.clone(),
            fetched.access_token.expose_secret().to_string(),
        );
        *guard = Some(fetched);
        Ok(out)
    }
}

fn refresh_margin_secs(auth: &AuthProfile) -> u64 {
    match auth {
        AuthProfile::Oauth2ClientCredentials {
            refresh_margin_secs,
            ..
        }
        | AuthProfile::TokenEndpoint {
            refresh_margin_secs,
            ..
        } => refresh_margin_secs.unwrap_or(30),
        _ => 30,
    }
}

async fn fetch_token(
    auth: &AuthProfile,
    env: &str,
    registry: &ProfileRegistry,
    resolver: &CompositeSecretResolver,
) -> Result<CachedToken, ProfileError> {
    let resolved_auth = resolver.resolve_auth(auth).await?;

    let tls_material = if let Some(tls_name) = resolved_auth.referenced_tls_profile() {
        let stored_tls =
            registry
                .resolve_tls(env, tls_name)?
                .ok_or_else(|| ProfileError::NotFound {
                    env: env.to_string(),
                    kind: "tls".to_string(),
                    name: tls_name.to_string(),
                })?;
        Some(stored_tls.spec.load_resolved_material(resolver).await?)
    } else {
        None
    };

    let client = build_reqwest_client_with_tls(
        None,
        tls_material.as_ref(),
        None,
        Some(Duration::from_secs(20)),
    )?;

    match resolved_auth {
        AuthProfile::Oauth2ClientCredentials {
            token_url,
            client_id,
            client_secret,
            scope,
            audience,
            auth_method,
            ..
        } => {
            let mut form: Vec<(&str, String)> =
                vec![("grant_type", "client_credentials".to_string())];
            if let Some(s) = scope.filter(|v| !v.trim().is_empty()) {
                form.push(("scope", s));
            }
            if let Some(a) = audience.filter(|v| !v.trim().is_empty()) {
                form.push(("audience", a));
            }

            let mut req = client.post(&token_url);
            match auth_method.unwrap_or_default() {
                OAuth2AuthMethod::ClientSecretBasic => {
                    let creds = BASE64_STD.encode(format!("{client_id}:{client_secret}"));
                    req = req.header("Authorization", format!("Basic {creds}"));
                }
                OAuth2AuthMethod::ClientSecretPost => {
                    form.push(("client_id", client_id));
                    form.push(("client_secret", client_secret));
                }
            }

            let resp = req.form(&form).send().await.map_err(|e| {
                ProfileError::SecretResolution(format!("OAuth2 token request failed: {e}"))
            })?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(ProfileError::SecretResolution(format!(
                    "OAuth2 token endpoint returned HTTP {}: {}",
                    status.as_u16(),
                    truncate_body(&text)
                )));
            }

            let json: serde_json::Value = serde_json::from_str(&text).map_err(|e| {
                ProfileError::SecretResolution(format!(
                    "OAuth2 token response is not valid JSON: {e}"
                ))
            })?;
            let access_token = json
                .get("access_token")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ProfileError::SecretResolution(
                        "OAuth2 token response missing non-empty 'access_token'".to_string(),
                    )
                })?
                .to_string();
            let ttl_secs = json
                .get("expires_in")
                .and_then(json_value_as_u64)
                .unwrap_or(3600)
                .max(1);
            let token_type = json
                .get("token_type")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(normalize_token_prefix)
                .unwrap_or_else(|| "Bearer".to_string());

            Ok(CachedToken {
                access_token: SecretString::new(access_token),
                token_prefix: token_type,
                expires_at: Instant::now() + Duration::from_secs(ttl_secs),
            })
        }
        AuthProfile::TokenEndpoint {
            token_url,
            method,
            headers,
            body,
            token_json_path,
            expires_in_json_path,
            default_ttl_secs,
            token_prefix,
            ..
        } => {
            let http_method = match method
                .as_deref()
                .unwrap_or("POST")
                .trim()
                .to_ascii_uppercase()
                .as_str()
            {
                "GET" => Method::GET,
                "PUT" => Method::PUT,
                _ => Method::POST,
            };

            let mut req = client.request(http_method, &token_url);
            if let Some(hdrs) = headers {
                for (k, v) in hdrs {
                    req = req.header(k, v);
                }
            }
            if let Some(body_val) = body {
                if let Some(s) = body_val.as_str() {
                    req = req.body(s.to_string());
                } else {
                    req = req.json(&body_val);
                }
            }

            let resp = req.send().await.map_err(|e| {
                ProfileError::SecretResolution(format!("token_endpoint request failed: {e}"))
            })?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(ProfileError::SecretResolution(format!(
                    "token_endpoint returned HTTP {}: {}",
                    status.as_u16(),
                    truncate_body(&text)
                )));
            }

            let json: serde_json::Value = serde_json::from_str(&text).map_err(|e| {
                ProfileError::SecretResolution(format!(
                    "token_endpoint response is not valid JSON: {e}"
                ))
            })?;
            let access_token = extract_json_path(&json, &token_json_path)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ProfileError::SecretResolution(format!(
                        "token_endpoint response missing string at '{token_json_path}'"
                    ))
                })?
                .to_string();

            let ttl_secs = expires_in_json_path
                .as_deref()
                .and_then(|p| extract_json_path(&json, p))
                .and_then(json_value_as_u64)
                .or(default_ttl_secs)
                .unwrap_or(300)
                .max(1);

            let prefix = token_prefix
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Bearer")
                .to_string();

            Ok(CachedToken {
                access_token: SecretString::new(access_token),
                token_prefix: prefix,
                expires_at: Instant::now() + Duration::from_secs(ttl_secs),
            })
        }
        _ => Err(ProfileError::Validation(
            "only oauth2_client_credentials and token_endpoint produce dynamic tokens".to_string(),
        )),
    }
}

fn normalize_token_prefix(raw: &str) -> String {
    if raw.eq_ignore_ascii_case("bearer") {
        "Bearer".to_string()
    } else {
        raw.to_string()
    }
}

fn json_value_as_u64(val: &serde_json::Value) -> Option<u64> {
    val.as_u64()
        .or_else(|| val.as_i64().and_then(|i| u64::try_from(i).ok()))
        .or_else(|| val.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
}

fn extract_json_path<'a>(root: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let trimmed = path
        .trim()
        .strip_prefix("$.")
        .or_else(|| path.trim().strip_prefix('$'))
        .unwrap_or(path.trim())
        .trim_start_matches('.');
    if trimmed.is_empty() {
        return Some(root);
    }

    let mut current = root;
    for segment in trimmed.split('.') {
        if let Some(next) = current.get(segment) {
            current = next;
        } else if let Ok(idx) = segment.parse::<usize>() {
            current = current.get(idx)?;
        } else {
            return None;
        }
    }
    Some(current)
}

fn truncate_body(text: &str) -> String {
    const MAX: usize = 200;
    let scrubbed = redact_text_secrets(text, &[]);
    if scrubbed.chars().count() <= MAX {
        scrubbed
    } else {
        let end = scrubbed
            .char_indices()
            .nth(MAX)
            .map_or(scrubbed.len(), |(idx, _)| idx);
        format!("{}...", &scrubbed[..end])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_oauth_token_cache_debug_redacts_access_token() {
        let cache = OAuthTokenCache::new();
        let key = TokenCacheKey {
            env: "dev".to_string(),
            profile_key: "idp".to_string(),
            version: 1,
        };
        let slot = cache.slot_for(&key);
        let mut guard = slot.blocking_lock();
        *guard = Some(CachedToken {
            access_token: SecretString::new("SUPER_SECRET_OAUTH_TOKEN_XYZ"),
            token_prefix: "Bearer".to_string(),
            expires_at: Instant::now() + Duration::from_secs(60),
        });
        drop(guard);

        let dbg = format!("{cache:?}");
        assert!(dbg.contains("[REDACTED]"), "expected redacted token: {dbg}");
        assert!(!dbg.contains("SUPER_SECRET_OAUTH_TOKEN_XYZ"));
    }

    #[test]
    fn test_truncate_body_handles_multibyte_utf8_and_redacts() {
        let text = format!(
            "{} client_secret=LEAKED_IDP_SECRET",
            "café-日本語🚀".repeat(25)
        );
        let truncated = truncate_body(&text);
        assert!(truncated.ends_with("..."));
        assert!(!truncated.contains("LEAKED_IDP_SECRET"));

        let short_secret = "error: Bearer SHOULD_NOT_LEAK_TOKEN";
        let scrubbed = truncate_body(short_secret);
        assert!(!scrubbed.contains("SHOULD_NOT_LEAK_TOKEN"));
        assert!(scrubbed.contains("[REDACTED]"));
    }
}
