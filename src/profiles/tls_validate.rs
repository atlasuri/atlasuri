use crate::profiles::models::{ProfileError, REDACTED_SENTINEL, TlsCertMetadata, TlsProfile};
use crate::profiles::secrets::CompositeSecretResolver;
use chrono::{DateTime, Utc};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::io::BufReader;
use x509_parser::prelude::*;

/// Resolved PEM byte buffers and connection flags derived from a [`TlsProfile`].
#[derive(Clone, Default, Hash, PartialEq, Eq)]
pub struct ResolvedTlsMaterial {
    pub ca_pem: Option<Vec<u8>>,
    pub client_cert_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
    pub domain_name: Option<String>,
    pub insecure_skip_verify: bool,
    pub starttls: bool,
}

impl std::fmt::Debug for ResolvedTlsMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedTlsMaterial")
            .field("ca_pem_bytes", &self.ca_pem.as_ref().map(Vec::len))
            .field(
                "client_cert_pem_bytes",
                &self.client_cert_pem.as_ref().map(Vec::len),
            )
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

fn non_empty(opt: Option<&str>) -> Option<&str> {
    opt.map(str::trim).filter(|s| !s.is_empty())
}

fn resolve_inline_env_sync(raw: &str) -> Result<String, ProfileError> {
    let trimmed = raw.trim();
    if let Some(var) = trimmed.strip_prefix("env://") {
        let key = var.trim();
        return std::env::var(key).map_err(|_| {
            ProfileError::SecretResolution(format!("environment variable '{key}' is not set"))
        });
    }
    if let Some(inner) = trimmed.strip_prefix("${").and_then(|s| s.strip_suffix('}'))
        && !inner.contains("${")
    {
        let key = inner.trim();
        return std::env::var(key).map_err(|_| {
            ProfileError::SecretResolution(format!("environment variable '{key}' is not set"))
        });
    }
    Ok(raw.to_string())
}

fn read_slot_sync(
    slot_name: &str,
    path_opt: Option<&str>,
    pem_opt: Option<&str>,
) -> Result<Option<Vec<u8>>, ProfileError> {
    match (non_empty(path_opt), non_empty(pem_opt)) {
        (Some(_), Some(_)) => Err(ProfileError::Validation(format!(
            "tls_profile cannot specify both '{slot_name}_path' and '{slot_name}_pem'"
        ))),
        (Some(path_raw), None) => {
            let path = resolve_inline_env_sync(path_raw)?;
            let bytes = std::fs::read(&path).map_err(|e| {
                ProfileError::Validation(format!("failed to read {slot_name}_path '{path}': {e}"))
            })?;
            Ok(Some(bytes))
        }
        (None, Some(pem_raw)) => {
            if pem_raw == REDACTED_SENTINEL {
                return Err(ProfileError::Validation(format!(
                    "{slot_name}_pem cannot be '{REDACTED_SENTINEL}'; provide a PEM key or keep the existing secret"
                )));
            }
            let pem = resolve_inline_env_sync(pem_raw)?;
            Ok(Some(pem.into_bytes()))
        }
        (None, None) => Ok(None),
    }
}

async fn read_slot_async(
    slot_name: &str,
    path_opt: Option<&str>,
    pem_opt: Option<&str>,
    resolver: &CompositeSecretResolver,
) -> Result<Option<Vec<u8>>, ProfileError> {
    match (non_empty(path_opt), non_empty(pem_opt)) {
        (Some(_), Some(_)) => Err(ProfileError::Validation(format!(
            "tls_profile cannot specify both '{slot_name}_path' and '{slot_name}_pem'"
        ))),
        (Some(path_raw), None) => {
            let path = resolver.resolve_str(path_raw).await?;
            let bytes = tokio::fs::read(&path).await.map_err(|e| {
                ProfileError::Validation(format!("failed to read {slot_name}_path '{path}': {e}"))
            })?;
            Ok(Some(bytes))
        }
        (None, Some(pem_raw)) => {
            if pem_raw == REDACTED_SENTINEL {
                return Err(ProfileError::Validation(format!(
                    "{slot_name}_pem is masked and cannot be used for TLS handshake"
                )));
            }
            let pem = resolver.resolve_str(pem_raw).await?;
            Ok(Some(pem.into_bytes()))
        }
        (None, None) => Ok(None),
    }
}

fn parse_certificates(
    label: &str,
    pem_bytes: &[u8],
) -> Result<Vec<CertificateDer<'static>>, ProfileError> {
    let mut reader = BufReader::new(pem_bytes);
    let mut certs = Vec::new();
    for item in rustls_pemfile::certs(&mut reader) {
        let cert = item.map_err(|e| {
            ProfileError::Validation(format!("invalid PEM certificate in {label}: {e}"))
        })?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(ProfileError::Validation(format!(
            "{label} did not contain any valid PEM CERTIFICATE blocks"
        )));
    }
    Ok(certs)
}

fn parse_private_key(
    label: &str,
    pem_bytes: &[u8],
) -> Result<PrivateKeyDer<'static>, ProfileError> {
    let mut reader = BufReader::new(pem_bytes);
    match rustls_pemfile::private_key(&mut reader) {
        Ok(Some(key)) => Ok(key),
        Ok(None) => Err(ProfileError::Validation(format!(
            "{label} did not contain a valid PKCS#8, PKCS#1, or SEC1 private key"
        ))),
        Err(e) => Err(ProfileError::Validation(format!(
            "invalid PEM private key in {label}: {e}"
        ))),
    }
}

struct ParsedX509Info {
    subject: String,
    issuer: String,
    not_after: String,
    expired: bool,
}

fn inspect_x509_der(label: &str, der: &[u8]) -> Result<ParsedX509Info, ProfileError> {
    let (_, cert) = parse_x509_certificate(der).map_err(|e| {
        ProfileError::Validation(format!("failed to parse X.509 certificate in {label}: {e}"))
    })?;
    let subject = cert.subject().to_string();
    let issuer = cert.issuer().to_string();
    let not_after_ts = cert.validity().not_after.timestamp();
    let not_after = DateTime::<Utc>::from_timestamp(not_after_ts, 0)
        .map_or_else(|| not_after_ts.to_string(), |dt| dt.to_rfc3339());
    let expired = not_after_ts <= Utc::now().timestamp();
    Ok(ParsedX509Info {
        subject,
        issuer,
        not_after,
        expired,
    })
}

impl TlsProfile {
    /// Validates slots, PEM parsing, cryptographic key-to-cert match, and extracts X.509 metadata.
    #[hotpath::measure]
    pub fn validate(&self) -> Result<TlsCertMetadata, ProfileError> {
        crate::telemetry::ensure_rustls_crypto_provider();

        let ca_bytes = read_slot_sync(
            "ca_cert",
            self.ca_cert_path.as_deref(),
            self.ca_cert_pem.as_deref(),
        )?;
        let client_cert_bytes = read_slot_sync(
            "client_cert",
            self.client_cert_path.as_deref(),
            self.client_cert_pem.as_deref(),
        )?;
        let client_key_bytes = read_slot_sync(
            "client_key",
            self.client_key_path.as_deref(),
            self.client_key_pem.as_deref(),
        )?;

        if client_cert_bytes.is_some() != client_key_bytes.is_some() {
            return Err(ProfileError::Validation(
                "mTLS requires both client_cert and client_key (partial mTLS configuration rejected)"
                    .to_string(),
            ));
        }

        let mut meta = TlsCertMetadata::default();
        let mut root_store = rustls::RootCertStore::empty();

        if let Some(ca_raw) = ca_bytes {
            let ca_certs = parse_certificates("ca_cert", &ca_raw)?;
            meta.cert_count = ca_certs.len();
            if let Some(first) = ca_certs.first() {
                let info = inspect_x509_der("ca_cert", first.as_ref())?;
                if info.expired {
                    meta.warnings.push(format!(
                        "CA certificate '{}' expired at {}",
                        info.subject, info.not_after
                    ));
                }
                meta.subject = Some(info.subject);
                meta.issuer = Some(info.issuer);
                meta.not_after = Some(info.not_after);
                meta.expired = info.expired;
            }
            for cert in ca_certs {
                root_store.add(cert).map_err(|e| {
                    ProfileError::Validation(format!(
                        "failed to load CA certificate into rustls root store: {e}"
                    ))
                })?;
            }
        }

        if let (Some(cert_raw), Some(key_raw)) = (client_cert_bytes, client_key_bytes) {
            let cert_chain = parse_certificates("client_cert", &cert_raw)?;
            let private_key = parse_private_key("client_key", &key_raw)?;

            if let Some(leaf) = cert_chain.first() {
                let info = inspect_x509_der("client_cert", leaf.as_ref())?;
                if info.expired {
                    meta.warnings.push(format!(
                        "client certificate '{}' expired at {}",
                        info.subject, info.not_after
                    ));
                }
                if meta.subject.is_none() {
                    meta.subject = Some(info.subject.clone());
                    meta.issuer = Some(info.issuer.clone());
                    meta.not_after = Some(info.not_after.clone());
                    meta.expired = info.expired;
                    meta.cert_count = cert_chain.len();
                }
                meta.client_subject = Some(info.subject);
                meta.client_not_after = Some(info.not_after);
                meta.client_expired = Some(info.expired);
            }

            // Build an actual rustls::ClientConfig to cryptographically verify key matches leaf cert.
            rustls::ClientConfig::builder()
                .with_root_certificates(root_store)
                .with_client_auth_cert(cert_chain, private_key)
                .map_err(|e| {
                    ProfileError::Validation(format!(
                        "client certificate and private key failed cryptographic verification: {e}"
                    ))
                })?;
        }

        if self.insecure_skip_verify.unwrap_or(false) {
            meta.warnings.push(
                "insecure_skip_verify is enabled; server TLS certificates will not be verified"
                    .to_string(),
            );
        }

        Ok(meta)
    }

    /// Resolves paths, inline PEMs, and secret URIs asynchronously for runtime protocol clients.
    pub async fn load_resolved_material(
        &self,
        resolver: &CompositeSecretResolver,
    ) -> Result<ResolvedTlsMaterial, ProfileError> {
        let ca_pem = read_slot_async(
            "ca_cert",
            self.ca_cert_path.as_deref(),
            self.ca_cert_pem.as_deref(),
            resolver,
        )
        .await?;
        let client_cert_pem = read_slot_async(
            "client_cert",
            self.client_cert_path.as_deref(),
            self.client_cert_pem.as_deref(),
            resolver,
        )
        .await?;
        let client_key_pem = read_slot_async(
            "client_key",
            self.client_key_path.as_deref(),
            self.client_key_pem.as_deref(),
            resolver,
        )
        .await?;

        if client_cert_pem.is_some() != client_key_pem.is_some() {
            return Err(ProfileError::Validation(
                "mTLS requires both client_cert and client_key".to_string(),
            ));
        }

        let domain_name = match non_empty(self.domain_name.as_deref()) {
            Some(raw) => Some(resolver.resolve_str(raw).await?),
            None => None,
        };

        Ok(ResolvedTlsMaterial {
            ca_pem,
            client_cert_pem,
            client_key_pem,
            domain_name,
            insecure_skip_verify: self.insecure_skip_verify.unwrap_or(false),
            starttls: self.starttls.unwrap_or(false),
        })
    }
}

/// Splits a PEM bundle into individual `-----BEGIN CERTIFICATE----- ... -----END CERTIFICATE-----` slices.
#[must_use]
pub fn split_pem_certificates(bundle: &[u8]) -> Vec<Vec<u8>> {
    let text = String::from_utf8_lossy(bundle);
    let mut certs = Vec::new();
    let mut current = String::new();
    let mut in_cert = false;

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed == "-----BEGIN CERTIFICATE-----" {
            in_cert = true;
            current.clear();
            current.push_str(line);
            current.push('\n');
        } else if in_cert {
            current.push_str(line);
            current.push('\n');
            if trimmed == "-----END CERTIFICATE-----" {
                in_cert = false;
                certs.push(current.as_bytes().to_vec());
                current.clear();
            }
        }
    }
    certs
}

/// Builds a `reqwest::Client` honoring optional custom CA/mTLS material, pool settings,
/// and env proxies while disabling OS auto-proxy lookup (preventing macOS `SCDynamicStore` panics).
pub fn build_reqwest_client_with_tls(
    cookie_jar: Option<std::sync::Arc<crate::engine::context::ResettableCookieJar>>,
    tls: Option<&ResolvedTlsMaterial>,
    max_idle_per_host: Option<usize>,
    timeout: Option<std::time::Duration>,
) -> Result<reqwest::Client, ProfileError> {
    build_reqwest_client_with_cookie_store(cookie_jar, tls, max_idle_per_host, timeout)
}

/// Builds a `reqwest::Client` with an arbitrary `CookieStore` provider, optional TLS material,
/// pool settings, and env proxies while disabling OS auto-proxy lookup.
#[hotpath::measure]
pub fn build_reqwest_client_with_cookie_store<C>(
    cookie_store: Option<std::sync::Arc<C>>,
    tls: Option<&ResolvedTlsMaterial>,
    max_idle_per_host: Option<usize>,
    timeout: Option<std::time::Duration>,
) -> Result<reqwest::Client, ProfileError>
where
    C: reqwest::cookie::CookieStore + 'static,
{
    http_client(cookie_store, tls, max_idle_per_host, timeout, true)
}

pub(crate) fn http_client<C: reqwest::cookie::CookieStore + 'static>(
    cookie_store: Option<std::sync::Arc<C>>,
    tls: Option<&ResolvedTlsMaterial>,
    max_idle_per_host: Option<usize>,
    timeout: Option<std::time::Duration>,
    redirects: bool,
) -> Result<reqwest::Client, ProfileError> {
    crate::telemetry::ensure_rustls_crypto_provider();
    let effective_timeout = timeout.unwrap_or_else(|| std::time::Duration::from_secs(30));
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(effective_timeout)
        .no_proxy();

    if !redirects {
        builder = builder.redirect(reqwest::redirect::Policy::none());
    }
    if let Some(store) = cookie_store {
        builder = builder.cookie_provider(store);
    }
    if let Some(max_idle) = max_idle_per_host {
        builder = builder.pool_max_idle_per_host(max_idle);
    }

    if let Some(material) = tls {
        if let Some(ca_bytes) = &material.ca_pem {
            let blocks = split_pem_certificates(ca_bytes);
            if blocks.is_empty() {
                return Err(ProfileError::Validation(
                    "TLS ca_cert contained no PEM certificates".to_string(),
                ));
            }
            for block in blocks {
                let cert = reqwest::Certificate::from_pem(&block).map_err(|e| {
                    ProfileError::Validation(format!("invalid CA certificate for HTTP client: {e}"))
                })?;
                builder = builder.add_root_certificate(cert);
            }
        }
        if let (Some(cert_bytes), Some(key_bytes)) =
            (&material.client_cert_pem, &material.client_key_pem)
        {
            let mut combined = Vec::with_capacity(cert_bytes.len() + key_bytes.len() + 2);
            combined.extend_from_slice(cert_bytes);
            if !combined.ends_with(b"\n") {
                combined.push(b'\n');
            }
            combined.extend_from_slice(key_bytes);
            let identity = reqwest::Identity::from_pem(&combined).map_err(|e| {
                ProfileError::Validation(format!(
                    "invalid mTLS client identity for HTTP client: {e}"
                ))
            })?;
            builder = builder.identity(identity);
        }
        if material.insecure_skip_verify {
            builder = builder.danger_accept_invalid_certs(true);
        }
    }

    let no_proxy = reqwest::NoProxy::from_env();
    type ProxyBuilderFn = fn(&str) -> reqwest::Result<reqwest::Proxy>;
    let proxy_specs: [(&str, &str, ProxyBuilderFn); 3] = [
        ("HTTP_PROXY", "http_proxy", |u| reqwest::Proxy::http(u)),
        ("HTTPS_PROXY", "https_proxy", |u| reqwest::Proxy::https(u)),
        ("ALL_PROXY", "all_proxy", |u| reqwest::Proxy::all(u)),
    ];
    for (upper, lower, make_proxy) in proxy_specs {
        if let Some(url) = std::env::var(upper)
            .ok()
            .or_else(|| std::env::var(lower).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            match make_proxy(&url) {
                Ok(proxy) => builder = builder.proxy(proxy.no_proxy(no_proxy.clone())),
                Err(e) => tracing::warn!("Ignoring invalid proxy in {} ({}): {}", upper, url, e),
            }
        }
    }

    builder
        .build()
        .map_err(|e| ProfileError::Validation(format!("failed to build TLS HTTP client: {e}")))
}
