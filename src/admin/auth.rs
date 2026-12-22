use crate::admin::server::AppState;
use crate::profiles::build_reqwest_client_with_tls;
use actix_web::{
    HttpResponse,
    body::{EitherBody, MessageBody},
    dev::{ServiceRequest, ServiceResponse},
    http::header,
    middleware::Next,
    web,
};
use anyhow::{Result, bail};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::Deserialize;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, RwLock};

const JWKS_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
struct CachedJwks {
    jwks: JwkSet,
    jwks_uri: String,
    fetched_at: Instant,
}

#[derive(Debug, Deserialize)]
struct OidcDiscoveryDoc {
    jwks_uri: String,
}

/// Opt-in authentication settings supporting static Bearer tokens and OIDC RS256/ES256 JWTs.
#[derive(Clone)]
pub struct ServerAuthConfig {
    static_tokens: Vec<String>,
    oidc_issuer: Option<String>,
    oidc_audience: Option<String>,
    jwks_cache: Arc<RwLock<Option<CachedJwks>>>,
    refresh_lock: Arc<Mutex<()>>,
    http_client: reqwest::Client,
}

impl fmt::Debug for ServerAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let masked: Vec<&str> = self.static_tokens.iter().map(|_| "[REDACTED]").collect();
        f.debug_struct("ServerAuthConfig")
            .field("enabled", &self.is_enabled())
            .field("static_tokens", &masked)
            .field("oidc_issuer", &self.oidc_issuer)
            .field("oidc_audience", &self.oidc_audience)
            .finish()
    }
}

impl Default for ServerAuthConfig {
    fn default() -> Self {
        Self::disabled()
    }
}

impl ServerAuthConfig {
    /// Creates a disabled authentication configuration (all routes unauthenticated).
    #[must_use]
    pub fn disabled() -> Self {
        let http_client =
            build_reqwest_client_with_tls(None, None, None, Some(Duration::from_secs(10)))
                .unwrap_or_else(|_| crate::engine::context::build_http_client(false));
        Self {
            static_tokens: Vec::new(),
            oidc_issuer: None,
            oidc_audience: None,
            jwks_cache: Arc::new(RwLock::new(None)),
            refresh_lock: Arc::new(Mutex::new(())),
            http_client,
        }
    }

    /// Loads auth settings from CLI overrides and `ATLASURI_*` environment variables.
    pub fn from_env_and_cli(
        cli_token: Option<String>,
        cli_issuer: Option<String>,
        cli_audience: Option<String>,
    ) -> Result<Self> {
        let raw_tokens = cli_token.or_else(|| std::env::var("ATLASURI_AUTH_TOKEN").ok());
        let raw_issuer = cli_issuer.or_else(|| std::env::var("ATLASURI_OIDC_ISSUER").ok());
        let raw_audience = cli_audience.or_else(|| std::env::var("ATLASURI_OIDC_AUDIENCE").ok());

        let static_tokens: Vec<String> = raw_tokens
            .map(|s| {
                s.split(',')
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let oidc_issuer = raw_issuer
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if let Some(ref iss) = oidc_issuer {
            let parsed = reqwest::Url::parse(iss)
                .map_err(|e| anyhow::anyhow!("invalid OIDC issuer URL '{}': {}", iss, e))?;
            if !matches!(parsed.scheme(), "http" | "https") {
                bail!(
                    "invalid OIDC issuer URL '{}': scheme must be http or https",
                    iss
                );
            }
        }

        let oidc_audience = raw_audience
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if oidc_audience.is_some() && oidc_issuer.is_none() {
            bail!(
                "--oidc-audience / ATLASURI_OIDC_AUDIENCE requires --oidc-issuer / ATLASURI_OIDC_ISSUER"
            );
        }

        let mut cfg = Self::disabled();
        cfg.static_tokens = static_tokens;
        cfg.oidc_issuer = oidc_issuer;
        cfg.oidc_audience = oidc_audience;
        Ok(cfg)
    }

    /// Returns `true` when either static Bearer tokens or OIDC JWT verification is configured.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !self.static_tokens.is_empty() || self.oidc_issuer.is_some()
    }

    /// Extracts an optional Bearer token from an `Authorization` header value.
    #[must_use]
    pub fn extract_bearer_token(header_val: Option<&str>) -> Option<&str> {
        let raw = header_val?.trim();
        let (scheme, token) = raw.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let tok = token.trim();
        if tok.is_empty() { None } else { Some(tok) }
    }

    /// Validates an `Authorization` header against static Bearer tokens and/or OIDC JWKS.
    pub async fn verify_bearer(
        &self,
        auth_header: Option<&str>,
    ) -> std::result::Result<(), String> {
        if !self.is_enabled() {
            return Ok(());
        }

        let token = Self::extract_bearer_token(auth_header).ok_or_else(|| {
            "missing or malformed Authorization: Bearer <token> header".to_string()
        })?;

        if !self.static_tokens.is_empty() && self.matches_static_token(token) {
            return Ok(());
        }

        if let Some(issuer) = &self.oidc_issuer {
            return self.verify_oidc_jwt(token, issuer).await;
        }

        Err("invalid bearer token".to_string())
    }

    fn matches_static_token(&self, candidate: &str) -> bool {
        let cand_bytes = candidate.as_bytes();
        let mut matched = false;
        for expected in &self.static_tokens {
            let exp_bytes = expected.as_bytes();
            if cand_bytes.len() == exp_bytes.len() && bool::from(cand_bytes.ct_eq(exp_bytes)) {
                matched = true;
            }
        }
        matched
    }

    async fn verify_oidc_jwt(&self, token: &str, issuer: &str) -> std::result::Result<(), String> {
        let header = decode_header(token).map_err(|e| format!("invalid JWT header: {e}"))?;

        if !matches!(header.alg, Algorithm::RS256 | Algorithm::ES256) {
            return Err(format!(
                "unsupported JWT signing algorithm '{:?}': expected RS256 or ES256",
                header.alg
            ));
        }

        let jwk = self
            .resolve_jwk(issuer, header.kid.as_deref())
            .await
            .map_err(|e| format!("OIDC key resolution failed: {e}"))?;

        let decoding_key =
            DecodingKey::from_jwk(&jwk).map_err(|e| format!("invalid JWK signing key: {e}"))?;

        let mut validation = Validation::new(header.alg);
        let trimmed_iss = issuer.trim_end_matches('/');
        let mut issuers = Vec::new();
        issuers.push(issuer.to_string());
        if trimmed_iss != issuer {
            issuers.push(trimmed_iss.to_string());
        } else {
            issuers.push(format!("{trimmed_iss}/"));
        }
        validation.set_issuer(&issuers);
        validation.leeway = 5;

        if let Some(aud) = &self.oidc_audience {
            validation.set_audience(&[aud.as_str()]);
        } else {
            validation.validate_aud = false;
        }

        let mut required = HashSet::new();
        required.insert("exp".to_string());
        required.insert("iss".to_string());
        validation.required_spec_claims = required;

        decode::<serde_json::Value>(token, &decoding_key, &validation)
            .map(|_| ())
            .map_err(|e| format!("JWT validation failed: {e}"))
    }

    async fn resolve_jwk(&self, issuer: &str, kid: Option<&str>) -> Result<jsonwebtoken::jwk::Jwk> {
        if let Some(cached) = self.jwks_cache.read().await.clone()
            && cached.fetched_at.elapsed() < JWKS_CACHE_TTL
            && let Some(jwk) = select_jwk(&cached.jwks, kid)
        {
            return Ok(jwk);
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        if let Some(cached) = self.jwks_cache.read().await.clone()
            && cached.fetched_at.elapsed() < JWKS_CACHE_TTL
            && let Some(jwk) = select_jwk(&cached.jwks, kid)
        {
            return Ok(jwk);
        }

        let jwks_uri = match self.jwks_cache.read().await.as_ref() {
            Some(c) if kid.is_some() => c.jwks_uri.clone(),
            _ => {
                let discovery_url = format!(
                    "{}/.well-known/openid-configuration",
                    issuer.trim_end_matches('/')
                );
                let resp = self
                    .http_client
                    .get(&discovery_url)
                    .send()
                    .await
                    .map_err(|e| anyhow::anyhow!("discovery request failed: {e}"))?;
                if !resp.status().is_success() {
                    bail!("OIDC discovery returned HTTP {}", resp.status());
                }
                let doc: OidcDiscoveryDoc = resp.json().await?;
                doc.jwks_uri
            }
        };

        let jwks_resp = self
            .http_client
            .get(&jwks_uri)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("JWKS fetch failed: {e}"))?;
        if !jwks_resp.status().is_success() {
            bail!("JWKS endpoint returned HTTP {}", jwks_resp.status());
        }
        let jwks: JwkSet = jwks_resp.json().await?;

        let selected = select_jwk(&jwks, kid).ok_or_else(|| match kid {
            Some(k) => anyhow::anyhow!("no matching JWK for kid '{k}'"),
            None => anyhow::anyhow!("JWKS endpoint returned no usable signing keys"),
        })?;

        *self.jwks_cache.write().await = Some(CachedJwks {
            jwks,
            jwks_uri,
            fetched_at: Instant::now(),
        });

        Ok(selected)
    }
}

fn select_jwk(jwks: &JwkSet, kid: Option<&str>) -> Option<jsonwebtoken::jwk::Jwk> {
    if let Some(target_kid) = kid {
        return jwks
            .keys
            .iter()
            .find(|k| k.common.key_id.as_deref() == Some(target_kid))
            .cloned();
    }
    if jwks.keys.len() == 1 {
        return jwks.keys.first().cloned();
    }
    None
}

/// Returns `true` when the path bypasses server auth (`/health`, `/metrics`, and UI static assets).
///
/// `/api/*` and `/debug/*` always enforce `ServerAuthConfig` when authentication is enabled.
#[must_use]
pub fn is_public_http_path(path: &str) -> bool {
    if matches!(path, "/health" | "/metrics") {
        return true;
    }
    let is_api = path == "/api" || path.starts_with("/api/");
    let is_debug = path == "/debug" || path.starts_with("/debug/");
    !is_api && !is_debug
}

/// Builds an HTTP client configured with no OS auto-proxy lookup and optional default Bearer auth.
pub fn build_http_client_with_bearer(token: Option<&str>) -> Result<reqwest::Client> {
    crate::telemetry::ensure_rustls_crypto_provider();
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .no_proxy();

    if let Some(raw_tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        let mut headers = reqwest::header::HeaderMap::new();
        let val = reqwest::header::HeaderValue::from_str(&format!("Bearer {raw_tok}"))
            .map_err(|e| anyhow::anyhow!("invalid Bearer token header value: {e}"))?;
        headers.insert(reqwest::header::AUTHORIZATION, val);
        builder = builder.default_headers(headers);
    }

    Ok(builder.build()?)
}

/// Actix-web middleware enforcing opt-in Bearer / OIDC JWT authentication on REST API routes.
pub async fn server_auth_middleware(
    req: ServiceRequest,
    next: Next<impl MessageBody + 'static>,
) -> Result<ServiceResponse<EitherBody<impl MessageBody>>, actix_web::Error> {
    let path = req.path().to_string();
    if is_public_http_path(&path) {
        let res = next.call(req).await?;
        return Ok(res.map_into_left_body());
    }

    let auth_opt = req
        .app_data::<web::Data<AppState>>()
        .map(|s| Arc::clone(&s.auth));

    if let Some(auth) = auth_opt
        && auth.is_enabled()
    {
        let auth_header = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        if let Err(reason) = auth.verify_bearer(auth_header.as_deref()).await {
            let resp = HttpResponse::Unauthorized()
                .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
                .json(serde_json::json!({
                    "error": reason,
                    "code": "unauthorized"
                }));
            return Ok(req.into_response(resp).map_into_right_body());
        }
    }

    let res = next.call(req).await?;
    Ok(res.map_into_left_body())
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{App, HttpResponse, HttpServer, get, web};
    use base64::Engine as _;
    use chrono::Utc;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use rand_core::OsRng;
    use rsa::RsaPrivateKey;
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::traits::PublicKeyParts;
    use std::net::TcpListener;

    fn jwk_from_rsa_pub(kid: &str, key: &RsaPrivateKey) -> serde_json::Value {
        let pub_key = key.to_public_key();
        let n_b64 =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_key.n().to_bytes_be());
        let e_b64 =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_key.e().to_bytes_be());
        serde_json::json!({
            "kty": "RSA",
            "kid": kid,
            "use": "sig",
            "alg": "RS256",
            "n": n_b64,
            "e": e_b64
        })
    }

    fn sign_rs256(
        kid: &str,
        key: &RsaPrivateKey,
        iss: &str,
        aud: &str,
        exp_offset_secs: i64,
    ) -> String {
        let pem = key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap();
        let enc = EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap();
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(kid.to_string());
        let claims = serde_json::json!({
            "sub": "svc-runner",
            "iss": iss,
            "aud": aud,
            "exp": Utc::now().timestamp() + exp_offset_secs
        });
        encode(&header, &claims, &enc).unwrap()
    }

    #[tokio::test]
    async fn test_disabled_static_bearer_rotation_and_redacted_debug() {
        let disabled = ServerAuthConfig::disabled();
        assert!(!disabled.is_enabled());
        assert!(disabled.verify_bearer(None).await.is_ok());

        let auth = ServerAuthConfig::from_env_and_cli(
            Some("tok-primary, tok-secondary".to_string()),
            None,
            None,
        )
        .unwrap();
        assert!(auth.is_enabled());
        let debug_str = format!("{auth:?}");
        assert!(!debug_str.contains("tok-primary"));
        assert!(!debug_str.contains("tok-secondary"));
        assert!(debug_str.contains("[REDACTED]"));

        // Pass cases (static + rotated token, case-insensitive bearer scheme)
        assert!(auth.verify_bearer(Some("Bearer tok-primary")).await.is_ok());
        assert!(
            auth.verify_bearer(Some("bearer tok-secondary"))
                .await
                .is_ok()
        );

        // Fail cases
        assert!(auth.verify_bearer(None).await.is_err());
        assert!(
            auth.verify_bearer(Some("Basic dXNlcjpwYXNz"))
                .await
                .is_err()
        );
        assert!(auth.verify_bearer(Some("Bearer ")).await.is_err());
        assert!(auth.verify_bearer(Some("Bearer wrong-tok")).await.is_err());

        // Public route classification checks
        assert!(is_public_http_path("/health"));
        assert!(is_public_http_path("/metrics"));
        assert!(is_public_http_path("/"));
        assert!(is_public_http_path("/assets/index.js"));
        assert!(!is_public_http_path("/api/status"));
        assert!(!is_public_http_path("/api/v1/tests/runs"));
        assert!(!is_public_http_path("/debug"));
        assert!(!is_public_http_path("/debug/pprof/profile"));
        assert!(!is_public_http_path("/debug/pprof/heap"));
    }

    #[tokio::test]
    async fn test_oidc_rs256_verification_failures_and_key_rotation() {
        let key1 = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let key2 = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let jwks_state = Arc::new(std::sync::RwLock::new(serde_json::json!({
            "keys": [jwk_from_rsa_pub("kid-1", &key1)]
        })));
        let jwks_srv = Arc::clone(&jwks_state);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let issuer = format!("http://127.0.0.1:{port}");
        let jwks_uri = format!("{issuer}/jwks.json");

        #[get("/.well-known/openid-configuration")]
        async fn discovery(uri: web::Data<String>) -> HttpResponse {
            HttpResponse::Ok().json(serde_json::json!({ "jwks_uri": uri.get_ref() }))
        }

        let server = HttpServer::new(move || {
            let state = Arc::clone(&jwks_srv);
            App::new()
                .app_data(web::Data::new(jwks_uri.clone()))
                .service(discovery)
                .route(
                    "/jwks.json",
                    web::get().to(move || {
                        let s = Arc::clone(&state);
                        async move {
                            let val = s.read().unwrap().clone();
                            HttpResponse::Ok().json(val)
                        }
                    }),
                )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        tokio::spawn(server);

        let auth = ServerAuthConfig::from_env_and_cli(
            None,
            Some(issuer.clone()),
            Some("atlasuri-api".to_string()),
        )
        .unwrap();

        // Pass: valid RS256 token
        let valid_jwt = sign_rs256("kid-1", &key1, &issuer, "atlasuri-api", 300);
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {valid_jwt}")))
                .await
                .is_ok()
        );

        // Fail: expired token
        let expired_jwt = sign_rs256("kid-1", &key1, &issuer, "atlasuri-api", -60);
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {expired_jwt}")))
                .await
                .is_err()
        );

        // Fail: wrong audience
        let wrong_aud_jwt = sign_rs256("kid-1", &key1, &issuer, "other-api", 300);
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {wrong_aud_jwt}")))
                .await
                .is_err()
        );

        // Fail: wrong issuer
        let wrong_iss_jwt = sign_rs256("kid-1", &key1, "https://evil.example", "atlasuri-api", 300);
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {wrong_iss_jwt}")))
                .await
                .is_err()
        );

        // Fail: disallowed symmetric HS256 algorithm
        let hs_jwt = encode(
            &Header::new(Algorithm::HS256),
            &serde_json::json!({ "sub": "x", "iss": issuer, "aud": "atlasuri-api", "exp": Utc::now().timestamp() + 300 }),
            &EncodingKey::from_secret(b"symmetric-secret"),
        )
        .unwrap();
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {hs_jwt}")))
                .await
                .is_err()
        );

        // Key rotation: server switches JWKS to kid-2 -> auth auto-refreshes cache on unknown kid
        *jwks_state.write().unwrap() = serde_json::json!({
            "keys": [jwk_from_rsa_pub("kid-2", &key2)]
        });
        let rotated_jwt = sign_rs256("kid-2", &key2, &issuer, "atlasuri-api", 300);
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {rotated_jwt}")))
                .await
                .is_ok()
        );

        // Fail: unknown kid after refresh
        let unknown_kid_jwt = sign_rs256("kid-999", &key2, &issuer, "atlasuri-api", 300);
        assert!(
            auth.verify_bearer(Some(&format!("Bearer {unknown_kid_jwt}")))
                .await
                .is_err()
        );

        handle.stop(true).await;
    }
}
