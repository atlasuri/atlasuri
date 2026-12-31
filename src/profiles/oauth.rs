use super::kafka::TokenProvider;
use crate::profiles::models::{AuthProfile, OAuth2AuthMethod, ProfileError};
use crate::profiles::secret_value::{SecretString, redact_text_secrets};
use crate::profiles::secrets::CompositeSecretResolver;
use crate::profiles::store::ProfileRegistry;
use crate::profiles::tls_validate::build_reqwest_client_with_tls;
use anyhow::{anyhow, bail, ensure};
use azure_core::credentials::{Secret, SecretBytes, TokenCredential};
use azure_identity::*;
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

    pub(crate) fn clear(&self) {
        self.slots
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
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
            let (access_token, token_type, ttl) = client_credentials(
                &client,
                token_url,
                client_id,
                client_secret,
                scope,
                audience,
                auth_method,
            )
            .await?;
            let ttl_secs = ttl.unwrap_or(3600).max(1);
            Ok(CachedToken {
                access_token: SecretString::new(access_token),
                token_prefix: token_type,
                expires_at: Instant::now()
                    .checked_add(Duration::from_secs(ttl_secs))
                    .ok_or_else(|| ProfileError::Validation("invalid token lifetime".into()))?,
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
                expires_at: Instant::now()
                    .checked_add(Duration::from_secs(ttl_secs))
                    .ok_or_else(|| ProfileError::Validation("invalid token lifetime".into()))?,
            })
        }
        _ => Err(ProfileError::Validation(
            "only oauth2_client_credentials and token_endpoint produce dynamic tokens".to_string(),
        )),
    }
}

async fn client_credentials(
    client: &reqwest::Client,
    token_url: String,
    client_id: String,
    client_secret: String,
    scope: Option<String>,
    audience: Option<String>,
    auth_method: Option<OAuth2AuthMethod>,
) -> Result<(String, String, Option<u64>), ProfileError> {
    let mut form: Vec<(&str, String)> = vec![("grant_type", "client_credentials".to_string())];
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
        ProfileError::SecretResolution(format!("OAuth2 token request failed: {}", e.without_url()))
    })?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(ProfileError::SecretResolution(format!(
            "OAuth2 token endpoint returned HTTP {}",
            status.as_u16()
        )));
    }

    let json: serde_json::Value = serde_json::from_str(&text).map_err(|e| {
        ProfileError::SecretResolution(format!("OAuth2 token response is not valid JSON: {e}"))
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
    let ttl_secs = json.get("expires_in").and_then(json_value_as_u64);
    let token_type = json
        .get("token_type")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(normalize_token_prefix)
        .unwrap_or_else(|| "Bearer".to_string());

    Ok((access_token, token_type, ttl_secs))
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

pub(crate) fn required(value: &Option<String>) -> anyhow::Result<String> {
    value
        .clone()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow!("missing Kafka credential field"))
}

impl TokenProvider {
    pub(crate) async fn fetch(&self) -> anyhow::Result<(String, i64)> {
        let now = chrono::Utc::now().timestamp_millis();
        match self.kind.as_str() {
            "static" => Ok((
                required(&self.token)?,
                self.expires_at_ms.unwrap_or(now + 3_600_000),
            )),
            "aws_msk_iam" => aws_msk_iam_sasl_signer::generate_auth_token(
                aws_types::region::Region::new(required(&self.region)?),
            )
            .await
            .map_err(|e| anyhow!("MSK signing failed: {e}")),
            "oidc_client_credentials" => {
                let url = url::Url::parse(&required(&self.token_url)?)?;
                ensure!(
                    url.scheme() == "https"
                        || matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
                    "OIDC requires HTTPS"
                );
                let client = reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()?;
                let (token, _, ttl) = client_credentials(
                    &client,
                    url.into(),
                    required(&self.client_id)?,
                    required(&self.client_secret)?,
                    self.scope.clone(),
                    None,
                    Some(OAuth2AuthMethod::ClientSecretBasic),
                )
                .await?;
                let expiry = ttl
                    .and_then(|s| i64::try_from(s).ok())
                    .filter(|n| *n > 0)
                    .and_then(|n| n.checked_mul(1000))
                    .and_then(|n| now.checked_add(n))
                    .ok_or_else(|| anyhow!("invalid expires_in"))?;
                Ok((token, expiry))
            }
            "azure_entra" => {
                let credential: Arc<dyn TokenCredential> = match self.credential.as_deref() {
                    Some("client_secret") => ClientSecretCredential::new(
                        &required(&self.tenant_id)?,
                        required(&self.client_id)?,
                        Secret::new(required(&self.client_secret)?),
                        None,
                    )?,
                    Some("client_certificate") => {
                        let bytes = tokio::fs::read(required(&self.certificate_path)?).await?;
                        let options = ClientCertificateCredentialOptions {
                            password: self.certificate_password.clone().map(Secret::new),
                            ..Default::default()
                        };
                        ClientCertificateCredential::new(
                            required(&self.tenant_id)?,
                            required(&self.client_id)?,
                            SecretBytes::new(bytes),
                            Some(options),
                        )?
                    }
                    Some("managed_identity") => {
                        let options = ManagedIdentityCredentialOptions {
                            user_assigned_id: self.client_id.clone().map(UserAssignedId::ClientId),
                            ..Default::default()
                        };
                        ManagedIdentityCredential::new(Some(options))?
                    }
                    Some("workload_identity") => {
                        make_workload_credential(self, Default::default())?
                    }
                    Some("azure_cli") => AzureCliCredential::new(None)?,
                    _ => bail!("invalid Entra credential"),
                };
                let token = credential
                    .get_token(
                        &[self
                            .scope
                            .as_deref()
                            .unwrap_or("https://eventhubs.azure.net/.default")],
                        None,
                    )
                    .await.map_err(|_| anyhow!("Azure Entra token request failed; check workload identity configuration and role assignments"))?;
                Ok((
                    token.token.secret().to_owned(),
                    token.expires_on.unix_timestamp() * 1000,
                ))
            }
            _ => bail!("unknown token provider"),
        }
    }
}

pub(crate) fn make_workload_credential(
    provider: &TokenProvider,
    credential_options: ClientAssertionCredentialOptions,
) -> anyhow::Result<Arc<WorkloadIdentityCredential>> {
    for (value, name) in [
        (&provider.client_id, "AZURE_CLIENT_ID"),
        (&provider.tenant_id, "AZURE_TENANT_ID"),
        (&provider.token_file_path, "AZURE_FEDERATED_TOKEN_FILE"),
    ] {
        ensure!(
            value.as_ref().is_some_and(|s| !s.trim().is_empty())
                || std::env::var(name).is_ok_and(|v| !v.trim().is_empty()),
            "workload identity requires {name} or the matching profile field"
        );
    }
    let options = WorkloadIdentityCredentialOptions {
        client_id: provider.client_id.clone(),
        tenant_id: provider.tenant_id.clone(),
        token_file_path: provider.token_file_path.clone().map(Into::into),
        credential_options,
    };
    WorkloadIdentityCredential::new(Some(options))
        .map_err(|_| anyhow!("workload identity configuration or federated token file is invalid"))
}

/// Builds an Azure Entra `TokenCredential` from a resolved [`AuthProfile::AzureEntra`].
///
/// # Errors
/// Returns a redacted error when credential fields are missing or invalid.
pub async fn build_azure_entra_credential(
    auth: &AuthProfile,
) -> anyhow::Result<Arc<dyn TokenCredential>> {
    let AuthProfile::AzureEntra {
        credential,
        tenant_id,
        client_id,
        client_secret,
        certificate_path,
        certificate_password,
        token_file_path,
        ..
    } = auth
    else {
        bail!("expected azure_entra auth profile");
    };
    match credential.trim().to_ascii_lowercase().as_str() {
        "client_secret" => Ok(ClientSecretCredential::new(
            &required(tenant_id)?,
            required(client_id)?,
            Secret::new(required(client_secret)?),
            None,
        )
        .map_err(|_| anyhow!("invalid Azure Entra client_secret credential configuration"))?),
        "client_certificate" => {
            let bytes = tokio::fs::read(required(certificate_path)?).await?;
            let options = ClientCertificateCredentialOptions {
                password: certificate_password.clone().map(Secret::new),
                ..Default::default()
            };
            Ok(ClientCertificateCredential::new(
                required(tenant_id)?,
                required(client_id)?,
                SecretBytes::new(bytes),
                Some(options),
            )
            .map_err(|_| {
                anyhow!("invalid Azure Entra client_certificate credential configuration")
            })?)
        }
        "managed_identity" => {
            let options = ManagedIdentityCredentialOptions {
                user_assigned_id: client_id.clone().map(UserAssignedId::ClientId),
                ..Default::default()
            };
            Ok(ManagedIdentityCredential::new(Some(options))
                .map_err(|_| anyhow!("invalid Azure Entra managed_identity configuration"))?)
        }
        "workload_identity" => {
            let provider = TokenProvider {
                kind: "azure_entra".to_string(),
                credential: Some("workload_identity".to_string()),
                tenant_id: tenant_id.clone(),
                client_id: client_id.clone(),
                token_file_path: token_file_path.clone(),
                ..Default::default()
            };
            Ok(make_workload_credential(&provider, Default::default())?)
        }
        "azure_cli" => Ok(AzureCliCredential::new(None)
            .map_err(|_| anyhow!("Azure CLI credential initialization failed"))?),
        "developer_tools" => Ok(DeveloperToolsCredential::new(None)
            .map_err(|_| anyhow!("Azure developer tools credential initialization failed"))?),
        other => bail!("unsupported Azure Entra credential '{other}'"),
    }
}

/// Builds an Azure Entra `TokenCredential` for Azure Key Vault based on `auth_mode`.
///
/// Supported modes: `default`, `managed_identity`, `workload_identity`, `client_secret`,
/// `client_certificate`, `azure_cli`, and `developer_tools`.
///
/// # Errors
/// Returns a redacted error when required credential configuration is missing or invalid.
pub fn build_azure_keyvault_credential(
    auth_mode: &str,
) -> anyhow::Result<Arc<dyn TokenCredential>> {
    let mode = auth_mode.trim().to_ascii_lowercase();
    let env_opt = |k: &str| {
        std::env::var(k)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };

    match mode.as_str() {
        "" | "default" => {
            if let (Some(tenant), Some(client), Some(secret)) = (
                env_opt("AZURE_TENANT_ID"),
                env_opt("AZURE_CLIENT_ID"),
                env_opt("AZURE_CLIENT_SECRET"),
            ) {
                return Ok(
                    ClientSecretCredential::new(&tenant, client, Secret::new(secret), None)
                        .map_err(|_| {
                            anyhow!("invalid AZURE_CLIENT_SECRET credential configuration")
                        })?,
                );
            }
            if let (Some(tenant), Some(client), Some(cert_path)) = (
                env_opt("AZURE_TENANT_ID"),
                env_opt("AZURE_CLIENT_ID"),
                env_opt("AZURE_CLIENT_CERTIFICATE_PATH"),
            ) {
                let bytes = std::fs::read(&cert_path).map_err(|_| {
                    anyhow!("failed to read AZURE_CLIENT_CERTIFICATE_PATH '{cert_path}'")
                })?;
                let options = ClientCertificateCredentialOptions {
                    password: env_opt("AZURE_CLIENT_CERTIFICATE_PASSWORD").map(Secret::new),
                    ..Default::default()
                };
                return Ok(ClientCertificateCredential::new(
                    tenant,
                    client,
                    SecretBytes::new(bytes),
                    Some(options),
                )
                .map_err(|_| {
                    anyhow!("invalid AZURE_CLIENT_CERTIFICATE_PATH credential configuration")
                })?);
            }
            if env_opt("AZURE_FEDERATED_TOKEN_FILE").is_some() {
                let provider = TokenProvider {
                    kind: "azure_entra".to_string(),
                    credential: Some("workload_identity".to_string()),
                    tenant_id: env_opt("AZURE_TENANT_ID"),
                    client_id: env_opt("AZURE_CLIENT_ID"),
                    token_file_path: env_opt("AZURE_FEDERATED_TOKEN_FILE"),
                    ..Default::default()
                };
                return Ok(make_workload_credential(&provider, Default::default())?);
            }
            if env_opt("IDENTITY_ENDPOINT").is_some() && env_opt("IDENTITY_HEADER").is_some() {
                let options = ManagedIdentityCredentialOptions {
                    user_assigned_id: env_opt("AZURE_CLIENT_ID").map(UserAssignedId::ClientId),
                    ..Default::default()
                };
                return Ok(ManagedIdentityCredential::new(Some(options))
                    .map_err(|_| anyhow!("invalid Azure managed_identity configuration"))?);
            }
            Ok(DeveloperToolsCredential::new(None)
                .map_err(|_| anyhow!("Azure developer tools credential initialization failed"))?)
        }
        "managed_identity" => {
            let options = ManagedIdentityCredentialOptions {
                user_assigned_id: env_opt("AZURE_CLIENT_ID").map(UserAssignedId::ClientId),
                ..Default::default()
            };
            Ok(ManagedIdentityCredential::new(Some(options))
                .map_err(|_| anyhow!("invalid Azure managed_identity configuration"))?)
        }
        "workload_identity" => {
            let provider = TokenProvider {
                kind: "azure_entra".to_string(),
                credential: Some("workload_identity".to_string()),
                tenant_id: env_opt("AZURE_TENANT_ID"),
                client_id: env_opt("AZURE_CLIENT_ID"),
                token_file_path: env_opt("AZURE_FEDERATED_TOKEN_FILE"),
                ..Default::default()
            };
            Ok(make_workload_credential(&provider, Default::default())?)
        }
        "client_secret" => {
            let tenant = env_opt("AZURE_TENANT_ID")
                .ok_or_else(|| anyhow!("client_secret mode requires AZURE_TENANT_ID"))?;
            let client = env_opt("AZURE_CLIENT_ID")
                .ok_or_else(|| anyhow!("client_secret mode requires AZURE_CLIENT_ID"))?;
            let secret = env_opt("AZURE_CLIENT_SECRET")
                .ok_or_else(|| anyhow!("client_secret mode requires AZURE_CLIENT_SECRET"))?;
            Ok(
                ClientSecretCredential::new(&tenant, client, Secret::new(secret), None)
                    .map_err(|_| anyhow!("invalid Azure client_secret configuration"))?,
            )
        }
        "client_certificate" => {
            let tenant = env_opt("AZURE_TENANT_ID")
                .ok_or_else(|| anyhow!("client_certificate mode requires AZURE_TENANT_ID"))?;
            let client = env_opt("AZURE_CLIENT_ID")
                .ok_or_else(|| anyhow!("client_certificate mode requires AZURE_CLIENT_ID"))?;
            let cert_path = env_opt("AZURE_CLIENT_CERTIFICATE_PATH").ok_or_else(|| {
                anyhow!("client_certificate mode requires AZURE_CLIENT_CERTIFICATE_PATH")
            })?;
            let bytes = std::fs::read(&cert_path).map_err(|_| {
                anyhow!("failed to read AZURE_CLIENT_CERTIFICATE_PATH '{cert_path}'")
            })?;
            let options = ClientCertificateCredentialOptions {
                password: env_opt("AZURE_CLIENT_CERTIFICATE_PASSWORD").map(Secret::new),
                ..Default::default()
            };
            Ok(ClientCertificateCredential::new(
                tenant,
                client,
                SecretBytes::new(bytes),
                Some(options),
            )
            .map_err(|_| anyhow!("invalid Azure client_certificate configuration"))?)
        }
        "azure_cli" => Ok(AzureCliCredential::new(None)
            .map_err(|_| anyhow!("Azure CLI credential initialization failed"))?),
        "developer_tools" => Ok(DeveloperToolsCredential::new(None)
            .map_err(|_| anyhow!("Azure developer tools credential initialization failed"))?),
        other => bail!("unsupported ATLASURI_AZURE_KV_AUTH_MODE '{other}'"),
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
